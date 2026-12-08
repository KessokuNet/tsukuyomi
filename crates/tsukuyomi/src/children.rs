//! The same agent, started with a brief, working while this one talks.
//!
//! A child is not a thread: it has its own conversation, its own run and its own tools, and
//! it ends by answering. What it needs from this module:
//!
//! * **a cap** on how many run at once, shared by all of them, so a child that starts
//!   children cannot exhaust the machine;
//! * **a brief** — the first message, and the one that says who asked and where, because a
//!   child has no conversation to read;
//! * **a result** — its final answer, delivered as a wake to whoever started it, and, when
//!   nobody is running, to the bot itself, because a result that arrives nowhere is lost;
//! * **a stop** that ends it and everything it started.
//!
//! Each child is a conversation in the same store, so the machinery below is the one the
//! parent uses — which is why a child is cheap and why its work survives a restart.
//!
//! A stub: no children.
