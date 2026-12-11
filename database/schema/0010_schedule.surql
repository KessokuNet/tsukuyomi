-- 0010_schedule — a routine needs to know where it wakes, and a wake needs a state machine it
-- can be replayed from.
--
-- `routine` (0003) says when to fire and what to say, but not where: a note without a place
-- is a wake nobody can run in. `place` is the address the wake goes to, exactly the string a
-- conversation is keyed by (`discord:#123`), so the scheduler needs no table of its own to
-- turn one into the other.
--
-- `wake` already carries `state`; the scheduler moves a row pending -> running -> done (or
-- skipped), so a wake that was delivered but not finished survives a restart.

DEFINE FIELD IF NOT EXISTS place ON routine TYPE option<string>
  COMMENT 'Where the routine wakes: the conversation key (an address such as discord:#123).';
