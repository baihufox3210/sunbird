use std::cell::RefCell;

use sunbird::plugin::tweaks::{
   Held,
   take,
};
use sunbird_sdk::Tweak;

thread_local! {
   static HELD: RefCell<Option<Held>> = const { RefCell::new(None) };
}

struct InlineReactionAvatars;

#[sunbird_sdk::plugin(
   platform: "linux-x86_64",
   grants: [],
   description: "Shows the avatars of reacting users next to each reaction count",
   version: "1.0.0",
   author: "baihu",
)]
impl Plugin for InlineReactionAvatars {
   async fn init() -> Result<(), String> {
      let held =
         take(Tweak::InlineReactionAvatars.name()).map_err(|error| error.name().to_owned())?;
      HELD.set(Some(held));
      Ok(())
   }
}
