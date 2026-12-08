//! One connection per chat surface, and the address that survives it.
//!
//! A message arrives from a platform, is given an address (`discord:#12345`, `slack:C…`,
//! `telegram:1234`), becomes an event, and wakes the loop; a reply goes back the same way.
//!
//! Two problems this module owns once it is written, and neither is a parsing problem:
//!
//! * **one bot, many surfaces, one conversation.** A run's state is keyed by a conversation,
//!   not by a socket, so the key is the person and the place together — a reply on the web
//!   page continues what was said on Discord only if the key was chosen to allow it, and
//!   that choice belongs here rather than in the store.
//! * **a platform's limits are the platform's.** A message has a length, a file has a size,
//!   a card has a schema. Each channel type says what fits and how buttons, forms and tables
//!   travel on it; nothing above this module should know that Discord calls it a component.
//!
//! A stub: the trait below is the shape, and no platform is implemented.
