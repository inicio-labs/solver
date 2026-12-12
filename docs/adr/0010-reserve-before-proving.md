# 10. Reserve a settlement before proving it

- **Status:** Accepted, implemented.
- **Date:** 2026-12-13
- **Deciders:** Vaibhav Jindal. Reported by Philipp (Miden) and Jordy (Pragma), 2026-12-09.
- **Scope:** the executor's settlement path. Users' orders take the same path and gain the same guarantee; the maker event feed keeps its three events.
- **Related:** [ADR 0003](0003-market-maker-v1-gateway.md) (reserve-and-prepare, the event feed), [ADR 0008](0008-maker-orders-live-at-accept.md) (release rules), [market maker guide](../market-maker-guide.md#8-events-what-you-receive-and-when).

## Context

The executor executed a settlement, proved it (about 2 seconds, at most `rpc.prover_timeout_ms`, 45 s by default), and only then reserved its inputs in one commit with `SettlementPending`. During the proof the matched orders were still live in the database. A maker that cancelled, or re-quoted with a crossing order (ADR 0009), stopped its order. The reservation then failed, the proof was wasted and the user's swap lost its counterpart. Meanwhile the cancel's reply said `settling = 0`, which was true but surprising: the maker's order had already been picked.

Pragma asked for two things: the reservation must last only as long as the proof, and a failed proof or submission must be reported at once with `SettlementResolved committed = false`. The proof is not capped below the prover timeout: 45 s stays.

## Decision

> Reserve right after execution, before the proof. Makers see one phase, settling: `SettlementPending`, then `SettlementResolved`. A failed proof voids the reservation at once.

```
 execute ─► reserve ─► prove ─► mark sent ─► submit ─► commit/expiry
            proving    │        prepared                resolved
            Pending    │        (no event)              Resolved
                       └─ fails ─► void at once: Resolved committed = false
```

1. **Reserve after execution.** The transaction ID is known once it is executed. `prepare_settlement_tx` runs then, writing the attempt with the new status `proving`, the inputs, the orders' `settling` status and `SettlementPending`, all in one commit, as before. If it fails (an input was cancelled or spent since the matcher chose it), the batch is given back and no proof is made.
2. **Prove.** A cancel meanwhile counts the order in its reply's `settling`, and the settlement goes through.
3. **A failed proof is voided at once.** `finish_discarded_settlement_tx` with `NodeAnswer::NotSent` releases the inputs (a maker's pending order goes back to the book, not to waiting: the node never saw it), deletes the attempt and writes `SettlementResolved committed = false` in one commit. The executor then returns the batch as before (give back, or hold a failing group). It does not publish: it still holds the orders, and the give-back carries them to the matcher. The failure counts once, in `solver_executor_failed_before_submit_total{step="prove"}`, as before. If the void cannot be written, reconciliation releases the settlement.
4. **Mark sent, then submit.** `mark_settlement_sent_tx` moves the attempt from `proving` to `prepared`, a one-row update with no event, committed before the first send. From here everything is as before: an unclear send waits for commit or expiry (20 blocks from execution).
5. **Restart.** An attempt still `proving` was never sent, because the mark commits before the first send. Reconciliation releases it at once, without asking the chain or waiting for expiry, with `SettlementResolved committed = false`, counted as `solver_settlements_released_total{cause="not_sent"}`. A graceful stop waits for the proof and the send, so this needs a crash or a kill.

`CancelOrder` and `CancelAll` keep one `settling` count, whether the settlement is being proved or has been sent.

### Why no event between proving and sending

A maker does the same in both phases: keep following the order to its `SettlementResolved`. Every settlement resolves within its validity window, 20 blocks from execution, so one timeout counted from `SettlementPending` (the guide says about 90 seconds) covers both. A fourth event kind would also be the only part of this change an existing maker client could trip on.

## Consequences

- A cancel or a crossing re-quote during the proof no longer loses the user's swap. The order is held for the proof's length (a few seconds), as the maker sees from `SettlementPending`.
- A failed proof holds the orders for at most the prover timeout and releases them in the same moment as the void. Makers now see it, as `SettlementPending` then `SettlementResolved committed = false`; before, a failed proof sent them nothing. A group that keeps failing repeats this pair on each retry, with the failing-group backoff (up to 5 minutes).
- Proofs are no longer made for settlements whose reservation fails.
- One more commit per settlement (`mark_settlement_sent_tx`, one row).
- The attempt check constraint gains `proving` (migration `2026-12-12-000001_settlement_proving`). Its revert turns `proving` attempts into `prepared`, which the previous binary proves and submits again. The previous binary refuses to start until the revert has run.
- No protocol change: the event feed, its kinds and its payloads are as before.

## Alternatives not taken

- **Cap the proof at about 10 seconds** so a held reservation stays short. Rejected: a slow but healthy prover would fail settlements that would have landed. 45 s stays.
- **A `SettlementSubmitted` event between the proof and the send.** Makers can't act on it (above), and it is a new kind every maker client must skip.
- **Reserve in the matcher, at match time.** The matcher has no database access; the executor's reservation commit is where inputs are locked today.

## Tests

- PostgreSQL: a cancel while proving counts `settling = 1`; marking the attempt sent writes no event, a second call is a no-op and a resolved attempt is refused; a void from `proving` is a plain void. The migration's revert turns `proving` into `prepared`.
- Executor: an attempt still `proving` at startup is released at once (`not_sent`), its order active again and handed to the matcher.
- Maker gateway, on the mock chain with a test prover that can hold or fail a proof: a cancel while proving says `settling = 1` and the fill stands (`Resolved FULLY_FILLED`); a proof that fails after a cancel gives `Resolved committed = false`, `CANCELLED maker_cancel`, the user's order back in the book, one `failed_before_submit{step="prove"}` and no release counted.
