-- Fail fast instead of waiting behind a long lock holder. Diesel runs each
-- migration in one transaction, so this ends with it.
SET LOCAL lock_timeout = '30s';

-- A settlement now reserves its inputs before its proof: `proving` until the
-- proof is done and the transaction is about to reach the node, `prepared`
-- from then on. A `proving` attempt never reached the node.
ALTER TABLE settlement_attempts DROP CONSTRAINT settlement_attempts_status_check;
ALTER TABLE settlement_attempts ADD CONSTRAINT settlement_attempts_status_check
    CHECK (status IN ('proving', 'prepared', 'uncertain', 'rejected'));
