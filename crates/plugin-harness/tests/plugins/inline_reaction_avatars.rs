use phoenix_runtime::Tweak;
use plugin_harness::scenario;

scenario!(holds_the_inline_reaction_renderer, |app| {
   assert_eq!(app.tweaks(), [Tweak::InlineReactionAvatars]);
});
