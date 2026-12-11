SET LOCAL lock_timeout = '30s';

-- The previous binary has no `proving` state. It treats a `prepared` attempt
-- as possibly sent: it proves the recorded transaction again and submits it,
-- which is safe for one that never left.
UPDATE settlement_attempts SET status = 'prepared' WHERE status = 'proving';
ALTER TABLE settlement_attempts DROP CONSTRAINT settlement_attempts_status_check;
ALTER TABLE settlement_attempts ADD CONSTRAINT settlement_attempts_status_check
    CHECK (status IN ('prepared', 'uncertain', 'rejected'));

-- `maker_events` keeps `settlement_submitted`: the feed never deletes an
-- event, and the previous binary streams one with an empty body.
