//! What to do next, in order, once.
//!
//! A wake is a reason to run a turn — a message that mentions the bot, a timer that came
//! due, a child that finished, a bus message — and the queue is the order they happen in.
//! The rules that make it a queue rather than a pile:
//!
//! * **one turn at a time per conversation**, and a wake that arrives during a turn waits
//!   rather than starting a second one: two runs of one conversation would checkpoint over
//!   each other.
//! * **a turn that finds a run in flight resumes it.** That is the whole point of the
//!   checkpoint, and it is this module's job to notice, not the loop's.
//! * **a wake that found nothing to do is not a message.** Being told something is not
//!   being asked anything; whether to speak is the agent's decision, and it is made here.
//!
//! A stub: no queue, no bus, no timers.
