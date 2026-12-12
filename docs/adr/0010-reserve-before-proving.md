# 10. Reserve a settlement before proving it

- **Status:** Accepted, implemented.
- **Date:** 2026-12-12
- **Deciders:** Vaibhav Jindal. Reported by Philipp (Miden) and Jordy (Pragma), 2026-12-09.
- **Scope:** the executor's settlement path and the maker event feed (ADR 0003). Users' orders take the same path and gain the same guarantee; only makers receive events.
- **Related:** [ADR 0003](0003-market-maker-v1-gateway.md) (reserve-and-prepare, the event feed), [ADR 0008](0008-maker-orders-live-at-accept.md) (release rules), [market maker guide](../market-maker-guide.md#8-events-what-you-receive-and-when).

## Context

The executor executed a settlement, proved it (about 2 seconds, at most `rpc.prover_timeout_ms`, 45 s by default), and only then reserved its inputs in one commit with `SettlementPending`. During the proof the matched orders were still live in the database. A maker that cancelled, or re-quoted with a crossing order (ADR 0009), stopped its order. The reservation then failed, the proof was wasted and the user's swap lost its counterpart. Meanwhile the cancel's reply said `settling = 0`, which was true but surprising: the maker's order had already been picked.

Pragma asked for two things: the reservation must last only as long as the proof, and a failed proof or submission must be reported at once with `SettlementResolved committed = false`. The proof is not capped below the prover timeout: 45 s stays.

## Decision

> Reserve right after execution, before the proof. Report three phases: proving (`SettlementPending`), sent (`SettlementSubmitted`), resolved (`SettlementResolved`). A failed proof voids the reservation at once.

```
 execute ─► reserve ─► prove ─► mark sent ─► submit ─► commit/expiry
            proving    │        prepared                resolved
            Pending    │        Submitted               Resolved
                       └─ fails ─► void at once: Resolved committed = false
```

1. **Reserve after execution.** The transaction ID is known once it is executed. `prepare_settlement_tx` runs then, writing the attempt with the new status `proving`, the inputs, the orders' `settling` status and `SettlementPending`, all in one commit, as before. If it fails (an input was cancelled or spent since the matcher chose it), the batch is given back and no proof is made.
2. **Prove.** A cancel meanwhile counts the order in its reply's `settling`, and the settlement goes through.
3. **A failed proof is voided at once.** `finish_discarded_settlement_tx` with `NodeAnswer::NotSent` releases the inputs (a maker's pending order goes back to the book, not to waiting: the node never saw it), deletes the attempt and writes `SettlementResolved committed = false` in one commit. The executor then returns the batch as before (give back, or hold a failing group). It does not publish: it still holds the orders, and the give-back carries them to the matcher. The release counts `solver_settlements_released_total{cause="not_sent"}`. If that write fails, the settlement is handed to reconciliation, which releases it the same way.
4. **Mark sent, then submit.** `mark_settlement_sent_tx` moves the attempt from `proving` to `prepared` and writes `SettlementSubmitted` for each maker input, in one commit before the first send. From here everything is as before: an unclear send waits for commit or expiry (20 blocks from execution).
5. **Restart.** An attempt still `proving` was never sent, because the mark commits before the first send. Reconciliation releases it at once (`NeverCommits(NotSent)`), with `SettlementResolved committed = false`. It does not wait for expiry.

`CancelOrder` and `CancelAll` keep one `settling` count: proving and sent orders both count.

### Events

- `SettlementPending`: unchanged fields; it is now sent before the proof.
- `SettlementSubmitted` (new, `EventBody` field 4): `tx_id` and `note_id`, once per maker input, after `Pending`, never after a failed proof.
- `SettlementResolved`: unchanged. A failed proof gives `committed = false`, no fill, and the order's `result` as for any void: `LIVE` back in the book, `CANCELLED` (with its reason) if the maker cancelled meanwhile, or `SPENT_ELSEWHERE`.

Every settlement resolves within its validity window, about a minute from the reservation. The guide tells makers to wait about 90 seconds before timing one out.

## Consequences

- A cancel or a crossing re-quote during the proof no longer loses the user's swap. The order is held for the proof's length (a few seconds), as the maker sees from `SettlementPending`.
- A failed proof holds the orders for at most the prover timeout and releases them in the same moment as the void. Before, it held nothing but wasted the match.
- Proofs are no longer made for settlements whose reservation fails.
- One more commit per settlement (`mark_settlement_sent_tx`): an update of one row and one event per maker input. Its lock order (attempt row, then makers) is the discard path's, so no new lock cycle.
- The attempt check constraint gains `proving`; `maker_events.kind` gains `settlement_submitted` (migration `2026-12-12-000001_settlement_proving`). Its revert turns `proving` attempts into `prepared`, which the previous binary proves and submits again; it keeps the widened kind check, because events are never deleted. The previous binary streams such an event with an empty body.
- Makers on an older client see `SettlementSubmitted` as an event with no known kind; the guide tells them to skip it and keep the cursor moving. The maker kit's example prints it.

## Alternatives not taken

- **Cap the proof at about 10 seconds** so a held reservation stays short. Rejected: a slow but healthy prover would fail settlements that would have landed. 45 s stays.
- **Reserve in the matcher, at match time.** The matcher has no database access; the executor's reservation commit is where inputs are locked today.
- **Keep two counts in the cancel reply** (proving vs sent). Makers act on both the same way: keep following the order to its result.

## Tests

- PostgreSQL: a proven settlement reports `SettlementSubmitted` once per maker input (a second call is a no-op, a resolved attempt is refused); a cancel while proving counts `settling = 1`; a void from `proving` reports no submission. The migration's revert turns `proving` into `prepared`.
- Maker gateway, on the mock chain with a test prover that can hold or fail a proof: a cancel while proving says `settling = 1` and the fill stands (`Pending`, `Submitted`, `Resolved FULLY_FILLED`); a proof that fails after a cancel gives `Resolved committed = false`, `CANCELLED maker_cancel`, with no `Submitted`, the user's order back in the book and one `not_sent` release. The existing scenarios expect `Submitted` between `Pending` and `Resolved`.
