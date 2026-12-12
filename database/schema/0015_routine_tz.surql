-- 0015_routine_tz — a cron routine names the zone its wall clock runs in.
--
-- `cron` (0003) is an expression, but an expression alone does not say nine
-- o'clock *where*: in this machine's zone, or in the place the routine wakes?
-- With no zone named, the computer's zone is used, read each time so a clock change
-- shows at the next start. Here the routine may name its own IANA zone
-- (`Asia/Tokyo`); NONE means this machine's zone, resolved at compute time
-- (`crates/tsukuyomi/src/cron.rs`), never stored, so moving the machine
-- does not silently move the routine by an hour.

DEFINE FIELD IF NOT EXISTS tz ON routine TYPE option<string>
  COMMENT "The IANA zone a cron routine fires by wall clock in; NONE is this machine zone.";
