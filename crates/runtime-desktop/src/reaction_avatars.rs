//! Inline reaction avatars for the Linux desktop renderer.

use std::{
   collections::HashMap,
   fmt::Write as _,
   sync::{
      Arc,
      LazyLock,
      Mutex,
      OnceLock,
      PoisonError,
      atomic::{
         AtomicBool,
         Ordering,
      },
      mpsc::{
         self,
         SyncSender,
      },
   },
   thread,
   time::{
      Duration,
      Instant,
   },
};

use serde::Deserialize;

use crate::{
   cache::BoundedCache,
   gpui::{
      self,
      RawAnyElement,
      zoomed,
   },
};

const MAX_USERS: usize = 5;
const MAX_REACTIONS: usize = 8;
const REQUEST_GAP: Duration = Duration::from_millis(250);
const RETRY_DELAY: Duration = Duration::from_secs(5);
const REFRESH_AFTER: Duration = Duration::from_secs(60);
const AVATAR_SIZE: f32 = 18.0;

static ENABLED: AtomicBool = AtomicBool::new(false);
static CACHE: LazyLock<Mutex<BoundedCache<Message>>> =
   LazyLock::new(|| Mutex::new(BoundedCache::new(512)));
static WORKER: OnceLock<Option<SyncSender<Job>>> = OnceLock::new();

struct Message {
   source: Arc<str>,
   pills:  HashMap<String, State>,
}

enum State {
   InFlight(Option<Arc<Avatars>>),
   Ready(Instant, Option<Arc<Avatars>>),
}

impl State {
   fn avatars(&self) -> Option<Arc<Avatars>> {
      match self {
         Self::InFlight(avatars) | Self::Ready(_, avatars) => avatars.clone(),
      }
   }
}

struct Job {
   message:  u64,
   revision: u64,
   pill:     String,
   source:   Arc<str>,
}

pub struct Avatars {
   urls: Vec<String>,
   more: usize,
}

pub fn active() -> bool {
   ENABLED.load(Ordering::Acquire)
}

pub fn enable(enabled: bool) {
   let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
   if ENABLED.swap(enabled, Ordering::AcqRel) == enabled {
      return;
   }
   cache.clear();
   drop(cache);
   crate::mana_theme::request_apply();
   crate::accessories::redraw();
}

pub fn for_element(id: &str) -> Option<Arc<Avatars>> {
   let (message, pill) = id.strip_prefix("reaction-")?.split_once('-')?;
   let message = message.parse().ok()?;
   let source = crate::rows::json(message)?;
   let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
   if !active() {
      return None;
   }
   if !cache
      .get(message)
      .is_some_and(|entry| Arc::ptr_eq(&entry.source, &source))
   {
      cache.insert(message, Message {
         source: source.clone(),
         pills:  HashMap::new(),
      });
   }
   let entry = cache.get(message)?;
   let state = entry.pills.get(pill);
   let avatars = state.and_then(State::avatars);
   match state {
      Some(State::InFlight(_)) => return avatars,
      Some(State::Ready(until, _)) if *until > Instant::now() => return avatars,
      _ => {},
   }

   let worker = WORKER.get_or_init(start_worker).as_ref()?;
   let revision = cache.revision(message)?;
   if worker
      .try_send(Job {
         message,
         revision,
         pill: pill.to_owned(),
         source,
      })
      .is_ok()
   {
      // The worker takes the same lock when it publishes the result.
      cache
         .get_mut_at(message, revision)?
         .pills
         .insert(pill.to_owned(), State::InFlight(avatars.clone()));
   }
   avatars
}

fn start_worker() -> Option<SyncSender<Job>> {
   let (tx, rx) = mpsc::sync_channel::<Job>(64);
   thread::Builder::new()
      .name("sunbird-reaction-avatars".to_owned())
      .spawn(move || {
         let mut next_request = Instant::now();
         while let Ok(job) = rx.recv() {
            if CACHE
               .lock()
               .unwrap_or_else(PoisonError::into_inner)
               .revision(job.message)
               != Some(job.revision)
            {
               continue;
            }
            let result = request(&job, &mut next_request);
            let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(entry) = cache.get_mut_at(job.message, job.revision) else {
               continue;
            };
            let (delay, avatars) = match result {
               Ok(avatars) => (REFRESH_AFTER, avatars.map(Arc::new)),
               Err(()) => {
                  (
                     RETRY_DELAY,
                     entry.pills.get(&job.pill).and_then(State::avatars),
                  )
               },
            };
            let changed = avatars.is_some()
               || entry
                  .pills
                  .get(&job.pill)
                  .and_then(State::avatars)
                  .is_some();
            entry
               .pills
               .insert(job.pill, State::Ready(Instant::now() + delay, avatars));
            drop(cache);
            if changed {
               crate::accessories::redraw();
            }
         }
      })
      .ok()?;
   Some(tx)
}

#[derive(Deserialize)]
struct MessageData {
   channel_id: String,
   #[serde(default)]
   reactions:  Vec<Reaction>,
}

#[derive(Deserialize)]
struct Reaction {
   emoji:         Emoji,
   count:         usize,
   count_details: Option<Counts>,
}

#[derive(Deserialize)]
struct Emoji {
   id:   Option<String>,
   name: Option<String>,
}

#[derive(Deserialize)]
struct Counts {
   normal: usize,
   burst:  usize,
}

impl MessageData {
   fn request_path(&self, message: u64, pill: &str) -> Option<(String, usize)> {
      if self.reactions.len() > MAX_REACTIONS || self.channel_id.parse::<u64>().is_err() {
         return None;
      }
      // Phoenix gives ordinary reactions a -n suffix and uses the bare emoji
      // key for super reactions. A custom emoji's layout key is its snowflake.
      let (key, burst) = pill
         .strip_suffix("-n")
         .map_or((pill, true), |key| (key, false));
      let reaction = self.reactions.iter().find(|reaction| {
         reaction
            .emoji
            .id
            .as_deref()
            .or(reaction.emoji.name.as_deref())
            == Some(key)
      })?;
      let count = reaction
         .count_details
         .as_ref()
         .map_or(if burst { 0 } else { reaction.count }, |count| {
            if burst { count.burst } else { count.normal }
         });
      if count == 0 {
         return None;
      }
      let name = reaction.emoji.name.as_deref().unwrap_or("_");
      let emoji = reaction
         .emoji
         .id
         .as_ref()
         .map_or_else(|| name.to_owned(), |id| format!("{name}:{id}"));
      let emoji = encode_segment(&emoji);
      let kind = u8::from(burst);
      let channel = &self.channel_id;
      Some((
         format!(
            "/channels/{channel}/messages/{message}/reactions/{emoji}?limit={MAX_USERS}&\
             type={kind}"
         ),
         count,
      ))
   }
}

fn encode_segment(segment: &str) -> String {
   let mut encoded = String::new();
   for byte in segment.bytes() {
      if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
         encoded.push(char::from(byte));
      } else {
         let _ = write!(encoded, "%{byte:02X}");
      }
   }
   encoded
}

fn request(job: &Job, next_request: &mut Instant) -> Result<Option<Avatars>, ()> {
   let message = serde_json::from_str::<MessageData>(&job.source).map_err(|_| ())?;
   let Some((path, count)) = message.request_path(job.message, &job.pill) else {
      return Ok(None);
   };
   thread::sleep(next_request.saturating_duration_since(Instant::now()));
   if CACHE
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .revision(job.message)
      != Some(job.revision)
   {
      return Ok(None);
   }
   *next_request = Instant::now() + REQUEST_GAP;
   let response =
      phoenix_runtime::discord::send("GET", &path, Vec::new(), Vec::new()).map_err(|_| ())?;
   if response.status == 429 {
      let delay = serde_json::from_slice::<RateLimit>(&response.body)
         .ok()
         .and_then(|rate| Duration::try_from_secs_f64(rate.retry_after).ok())
         .unwrap_or(RETRY_DELAY)
         .clamp(REQUEST_GAP, Duration::from_secs(60));
      *next_request = Instant::now() + delay;
   }
   if !(200..300).contains(&response.status) {
      return Err(());
   }
   let users = serde_json::from_slice::<Vec<User>>(&response.body).map_err(|_| ())?;
   let urls = users
      .into_iter()
      .take(MAX_USERS)
      .map(User::avatar)
      .collect::<Vec<_>>();
   Ok((!urls.is_empty()).then(|| {
      Avatars {
         more: count.saturating_sub(urls.len()),
         urls,
      }
   }))
}

#[derive(Deserialize)]
struct RateLimit {
   retry_after: f64,
}

#[derive(Deserialize)]
struct User {
   id:            String,
   avatar:        Option<String>,
   discriminator: Option<String>,
}

impl User {
   fn avatar(self) -> String {
      if let Some(hash) = self.avatar.as_ref().filter(|hash| {
         let raw = hash.strip_prefix("a_").unwrap_or(hash);
         raw.len() == 32 && raw.bytes().all(|byte| byte.is_ascii_hexdigit())
      }) && self.id.parse::<u64>().is_ok()
      {
         return format!(
            "https://cdn.discordapp.com/avatars/{}/{hash}.png?size=64",
            self.id
         );
      }
      let index = self
         .discriminator
         .and_then(|value| value.parse::<u64>().ok())
         .filter(|&value| value > 0)
         .map_or_else(
            || (self.id.parse::<u64>().unwrap_or_default() >> 22) % 6,
            |value| value % 5,
         );
      format!("https://cdn.discordapp.com/embed/avatars/{index}.png")
   }
}

impl Avatars {
   pub fn draw(&self) -> Option<RawAnyElement> {
      let mut row = gpui::h_row(0.0, false)?;
      gpui::style_div(&mut row, |style| {
         style.length(style.at.margin[3], zoomed(7.2));
         style.float(style.at.flex_shrink, 0.0);
      });
      let mut drawn = false;
      for url in &self.urls {
         let Some(mut image) = gpui::image_any(url, AVATAR_SIZE, AVATAR_SIZE, AVATAR_SIZE / 2.0)
         else {
            continue;
         };
         let mut avatar = gpui::h_row(0.0, false)?;
         if drawn {
            gpui::style_div(&mut avatar, |style| {
               style.length(style.at.margin[3], gpui::gpui_px(-AVATAR_SIZE / 4.0));
            });
         }
         gpui::push_any(&mut avatar, &mut image);
         row = gpui::push_div(row, avatar);
         drawn = true;
      }
      if !drawn {
         return None;
      }
      if self.more > 0
         && let Some(mut count) = gpui::str_to_any(&format!("+{}", self.more))
      {
         let mut badge = gpui::h_row(0.0, false)?;
         gpui::style_div(&mut badge, |style| {
            style.length(style.at.margin[3], zoomed(3.2));
            style.length(style.at.font_size, zoomed(10.0));
         });
         gpui::push_any(&mut badge, &mut count);
         row = gpui::push_div(row, badge);
      }
      gpui::div_any(row)
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn reactor_routes_use_the_pills_emoji_and_type() {
      let message: MessageData = serde_json::from_str(r#"{
         "channel_id":"20", "reactions":[
            {"emoji":{"name":"❤\uFE0F"},"count":3},
            {"emoji":{"id":"30","name":"party-cat"},"count":8,"count_details":{"normal":2,"burst":6}}
         ]
      }"#).unwrap();
      let route = |pill| message.request_path(10, pill);
      assert_eq!(
         route("❤\u{fe0f}-n"),
         Some((
            "/channels/20/messages/10/reactions/%E2%9D%A4%EF%B8%8F?limit=5&type=0".into(),
            3
         ))
      );
      assert_eq!(
         route("30-n"),
         Some((
            "/channels/20/messages/10/reactions/party-cat%3A30?limit=5&type=0".into(),
            2
         ))
      );
      assert_eq!(
         route("30"),
         Some((
            "/channels/20/messages/10/reactions/party-cat%3A30?limit=5&type=1".into(),
            6
         ))
      );
      assert!(route("99-n").is_none());
   }

   #[test]
   fn builds_static_cdn_avatars_and_both_default_avatar_variants() {
      let avatar = |json| serde_json::from_str::<User>(json).unwrap().avatar();
      assert_eq!(avatar(r#"{"id":"8388608","avatar":"a_0123456789abcdef0123456789abcdef"}"#),
         "https://cdn.discordapp.com/avatars/8388608/a_0123456789abcdef0123456789abcdef.png?size=64");
      assert_eq!(
         avatar(r#"{"id":"8388608","discriminator":"1234"}"#),
         "https://cdn.discordapp.com/embed/avatars/4.png"
      );
      assert_eq!(
         avatar(r#"{"id":"8388608","discriminator":"0"}"#),
         "https://cdn.discordapp.com/embed/avatars/2.png"
      );
   }
}
