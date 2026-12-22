# 8. Maker orders live at accept

- **Status:** Accepted, implemented behind `engine.maker_live_at_accept` (off by default).
- **Date:** 2026-11-14
- **Deciders:** Vaibhav Jindal.
- **Scope:** private-note maker orders submitted through the maker gateway (ADR 0003).
- **Related:** [ADR 0003](0003-market-maker-v1-gateway.md) (the gateway and its watcher), [ADR 0009](0009-self-trade-prevention-at-submit.md) (self-trade prevention at submit), [market maker guide](../market-maker-guide.md#13-orders-live-at-accept), [runbook](../postgres-runbook.md#maker-orders-live-at-accept), issues [#67](https://github.com/inicio-labs/solver/issues/67) (strikes, last look, node trouble, expiry-based cap, switching off without a restart), [#68](https://github.com/inicio-labs/solver/issues/68) (caps on unconfirmed orders), [#69](https://github.com/inicio-labs/solver/issues/69) (a note spent by a waiting transaction).

## Context

A maker order trades only after its note is in a block, the maker-note watcher has seen it, and the next matcher round has run: about 3 to 4 seconds after `SubmitOrder`. A maker re-quoting in a moving market loses most of that time.

The Miden node accepts a transaction that spends a note created by another transaction still waiting in its mempool; both then land in one block. This is byte-identical from node 0.17.0 to 0.18.2. The maker kit and Pragma send `SubmitOrder` only after the node accepted their transaction, so in the normal case the note our settlement spends is already known to the node.

## Decision

A private maker order goes live when the gateway accepts `SubmitOrder`, before its note is in a block. If the note never arrives, the node's refusal and the watcher's cap take the order back out.

### Words

- **Root row:** the order row of the note the maker submitted (`orders.note_id = maker_lineages.note_id`). Every rule below applies to root rows only: remainders exist only after our settlement committed, which also activates the lineage. One exception: the watcher's spend list tells a remainder by `depth > 0` instead (#79 item 7).
- **Flagged:** `maker_lineages.accept_block` is set: the order went live at accept. It is null for every other lineage.
- **Unconfirmed:** flagged, and the lineage is still `pending`: its note is not seen yet.
- **Eligible:** passes the maker's stops and cutoffs. The `eligible_orders` view is `live_orders` without its status filter.
- **`waiting`:** a new order status. An unconfirmed order out of the book until its note lands. The maker still sees it as live.

### D1–D11

| # | Decision |
|---|---|
| D1 | Every maker is trusted. One switch, `engine.maker_live_at_accept`, off by default; changing it needs a restart. |
| D2 | Only private notes go live at accept. Since 2026-11-22 the gateway accepts private notes only (ADR 0003), so every submit can. |
| D3 | When a settlement with unconfirmed parents never commits, what the node said decides where they go (table below). |
| D4 | A `waiting` order comes back only when its note is in a block. |
| D5 | The maker sees a `waiting` order as LIVE: in `ListActiveMakerOrders`, and as `LIVE` in a voided `SettlementResolved`. No proto change. A `waiting` order the maker cancels leaves the listing at once; its row stays `waiting`, with no event, until its note lands (it is then stored `stopped`) or the cap closes it silently. A parent the maker cancelled while a settlement held it is stored `stopped` at the release and reported `CANCELLED`. |
| D6 | **The cap.** The watcher cancels an unconfirmed order only when all hold: (a) `maker_unconfirmed_cancel_after_secs` (default 60) since accept, by the database clock; (b) the watcher's last block read is at least `accept_block + maker_unconfirmed_cancel_after_blocks` (default 20); (c) this round's exact lookup by note ID did not find the note. Since #139 every round is that exact lookup (see "The watcher" below), so the cap needs no call of its own: a note the round finds is activated, a note the round can't read gets no decision, and a round the node did not answer cancels nothing. |
| D7 | **Freshness.** `accept_block` is the watcher's latest block read, written once at accept. An order goes live at accept only if that block was read from the chain less than 10 s ago. Intake reads it inside its transaction, after it share-locks the owner epoch. |
| D8 | Settlement isolation (keeping a doubtful maker input out of other settlements) comes later, if the counters show it is needed. |
| D9 | Accepted risks, below. |
| D10 | Startup recovery keeps today's behaviour: a refused retry waits for the transaction's expiry. |
| D11 | Two PRs: metrics and a mock-chain harness first, then this feature. Checked against a local node 0.18.0 (`tests/local_node_018.rs`, manual): a note created by a transaction still in the mempool can be spent, and both land in one block with the note erased; a spend of a note nobody created is refused naming it (`[NoteId(Word([…]))]`), and the text is pinned in `tests/fixtures/node-0.18-refusals.json`; a node restart loses a waiting transaction, the next spend of its note is refused as unknown, and the maker's client learns it only on expiry; a second spend of a note a waiting transaction already spends is refused by nullifier (hex) before the notes are checked (#69); a USDCx transfer expires 20 blocks after its reference block. Not covered: a note with a withheld attachment. |

### Accept

With the switch on, a newly claimed submit of a private note, in intake's transaction:
1. `SELECT owner_epoch … FOR SHARE`, once per round: a new owner's claim waits for this commit, and a round after a takeover fails (and stops the solver) instead of putting a ghost order in a book nobody reads.
2. Read the watcher's block (D7). Not fresh: the confirmed path.
3. Insert the root row. The claim already refused a submit whose lineage or note has a row, so the insert always adds one.
4. Run `live_book_update_tx` on it: the cancel rule every book write applies, which also adds the order's maker tag. Not kept (the maker cancelled it first, or a cutoff covers it): delete the row and take the confirmed path, so nothing differs from today.
5. Only if kept: set `accept_block` to the block read in step 2, append LIVE.
6. Publish `BookUpdate { active, maker_updates }` in the round's one update, under the publication guard.
7. After commit, wake the event streams.

The confirmed path is today's: no row until the watcher sees the note. Accept fallbacks are counted per maker (`watcher_stale`).

### Order life

| Event | What happens |
|---|---|
| The watcher sees the note | Lineage `activated`. A `waiting` root returns to the book through `live_book_update_tx`, with no event. An `active` root needs nothing; existing rows are never sent to the matcher again (this applies with the switch off too). No second LIVE. |
| Our settlement lands | `confirm_settlement_tx` activates the parents' pending flagged lineages. When the settlement lands in the block that creates the note, the note is erased and the watcher never sees it; this is the only way the lineage learns it was real. |
| Release of a failed settlement | D3. |
| Cap | A `settling` root: skipped until its settlement resolves. Otherwise the lineage is `rejected`, whatever the root's status: an `active` or `waiting` root gets a stop row, is `stopped`, leaves the book, and the maker hears `CANCELLED` `note_not_received` if it saw the order live; a `stopped` or `onchain_nullified` root is closed silently. |
| Spent elsewhere | By the root's current status: `settling` waits; any other status becomes `onchain_nullified`, the lineage `rejected`, with one `UNAVAILABLE` "note spent outside this solver" if the maker saw it live. A root our own settlement spent is never here: its confirmation activates the lineage in the transaction that writes `executed`. |
| One bad note in a round | A note whose lookup answer does not decode gets no observation this round; the others carry on. A batch whose answer does not decode is retried note by note, and the note that failed is asked alone from the next round on, so it costs one extra call a round. It is closed like a capped note (stop row, `CANCELLED` `note_not_received` if the maker saw it live) once it has failed on every round for the cap's window (60 s and 20 blocks, counted from its first failure), while other notes read and no settlement holds it. A call the node did not answer (it is down, or refuses the call) fails the round, which changes nothing and is repeated whole. `solver_maker_watcher_unobserved_notes` counts the notes a round left unread; `solver_maker_unreadable_cancels_total` counts the orders closed this way. |
| A note found under our ID | It is ours: a note ID commits to the whole note, metadata included, so a node answer whose metadata looks different (a withheld attachment) is the same note. A note that really differs has another ID and is never found; the cap ends its order with `note_not_received`. The tracker therefore has no "different note" observation, and REJECTED is never sent. |
| Lineage rejected | Its root is no longer watched (its note may never have landed). A remainder is still watched: our committed settlement created it, for example after the escape hatch closed a lineage whose root a settlement held. |
| Maker cancels | Existing `CancelOrder` / `CancelAll`. A `waiting` root whose note lands later goes through `live_book_update_tx`, so it is stored `stopped`. |
| Switch off | No new order goes live at accept; existing flagged lineages keep their rules. |
| Gateway off at startup while unconfirmed orders exist | The solver refuses to start and names the escape hatch. It counts what `solver_maker_unconfirmed_orders` shows: orders the maker cancelled are not counted, since without the watcher they can neither trade nor come back. |

### D3: where unconfirmed parents go

The executor keeps only the node's answer, in memory, until the release commits. The release decides inside its transaction, against the orders as they are then, so a note the watcher found meanwhile is already back to normal.

| What the node said | Unconfirmed parents |
|---|---|
| Code 2 "unknown notes", naming at least one of the settlement's parents | Only the named unconfirmed parents wait; the rest go back to the book. The node names every unknown note in one refusal, so an unnamed one was known. |
| Code 2 "unknown notes", naming nothing we recognise (the text changed?) | All wait. |
| Code 2 "account commitment does not match" | Back to the book: the node checks the notes first. |
| Code 2 mempool nullifiers or duplicate outputs; code 8; code 1; code 3; any other code; no details; unreadable text | All wait: the node stopped before the notes check, or we can't tell. |
| Accepted, but it never landed; outcome unknown, then expired; a refused attempt reloaded after a restart | All wait. |
| Our own failure before the node; reservation refused; a build or proving failure | Today's behaviour: back to the book. |

Always: a parent the maker cancelled is `stopped` and reported `CANCELLED`; a flagged root whose lineage is `rejected` is `stopped`; a parent spent on chain is `onchain_nullified` and reported `SPENT_ELSEWHERE`; users always go back to the book; waiting parents go into `removed`.

The node prints a state conflict as text. The executor matches `unauthenticated input notes are unknown`, `does not match the current commitment`, `nullifiers already exist` and `output notes already exist` (node 0.17.0–0.18.2, `block-producer/src/errors.rs`), and finds each parent's `NoteId` by its `Debug` form. Re-check these on every node upgrade: a change makes every unconfirmed order wait (safe) and shows as `unreadable` or `unknown_notes_unmatched`.

## Accepted risks

1. **Chaining.** Our settlements build on each other through the solver account; a dropped maker transaction drops our later settlements for about 60 s. This already happens on node restarts.
2. **Empty blocks during a prover backlog** can satisfy the cap's block part early and cancel a healthy order. Mitigation: generous defaults (60 s and 20 blocks), tuned from PR A's counters.
3. **One careless or hostile maker can slow settlement for everyone** (a model put user fills at 30.6% on one pair). Mitigation: the switch, which needs a restart. Future: a per-maker fuse (#67).
4. **Last look through the depth API** (a model put it at +1.12 bps per fill for users). Future: the fuse.
5. Last look through `SettlementPending` (#67 item 2); depth not backed by a note, and caps (#68); a spend waiting in the mempool (#69).
6. Spoofing when `band_bps > 0`: an unconfirmed order can move the bounded price.
7. Same-side re-quote overlap: a new quote sent before the old one's cancel lands. The guide explains it.
8. A `waiting` order keeps its queue number.
9. The block part of the cap can start up to about 4 blocks early (D7 allows a 10 s old block); the seconds part still holds.
10. A slow maker transaction can land just after its cap; the maker reclaims the note.
11. A note erased by the maker's own reclaim in the same block ends as `note_not_received`.
12. A crash before a refusal is recorded makes recovery retry until expiry (about 60 s, one or two proofs).
13. An order released into `waiting` after its cap time has passed can be cancelled in the next round, even if a re-sent maker transaction is about to land.
14. **A note erased in the same block, plus a wrong local "discarded" record.** If the executor's client ever recorded a settlement that landed as discarded, the release would normally still see its parents spent on chain and retire them. A maker note created and spent in one block leaves no nullifier, so that check can't catch it: the order would go to `waiting` and the maker would be told it was never filled. miden-client 0.17.5 can't produce such a record: each sync marks our included transactions committed before any discard rule runs, and the node reports a transaction whatever happened to its notes. No guard is built; revisit if the client's sync changes. Checked again for miden-client 0.19.1: its sync changed (validator sets), but `TransactionUpdateTracker` (`sync/state_sync_update.rs`) is identical to 0.17.5, so this still holds.

### The watcher

Changed by [#139](https://github.com/inicio-labs/solver/issues/139). The watcher first ran a full miden-client sync every round against its own SQLite store. That store only grew (every submitted note imported, nothing removed, and since the spend watch no note ever marked consumed, so the client's own pruning never ran), and the client rebuilds its partial MMR over every tracked block each round. On mainnet a round took ~25 s after 4.5 days, D7 failed for a third of submits, and makers' orders went live ~14 s late.

The watcher never builds a transaction, so it needs no client store. Each round (`DirectTracker`) asks the node about exactly the pending notes, in this order:
1. **The chain tip** (`GetBlockHeaderByNumber`). Read first, so the block published for intake (D7) and the cap is never newer than the note answers.
2. **The notes by ID** (`GetNotesById`), one call per `note_ids_limit` notes (usually 100), one by one only for a batch whose answer does not decode, and alone for a note that did not decode last round. Not found: pending. Private notes come back without details; the inclusion proof is all this needs.
3. **The spends of the notes found** (`get_nullifier_commit_heights`), read from the first block one of them landed in. Only notes found this round, which this round decides, so usually none or a handful. It runs after the lookup: run at the same time, a note committed and spent between the two answers would go LIVE although spent.

Nothing is kept between rounds but the last block read and the notes that did not decode. A round costs about two or three calls whatever the uptime; it grows only with the pending notes. Pending notes have no expiry: a confirmed-path submission whose note never lands is asked about every round, one call per 100 such notes (lineages watched forever: [#71](https://github.com/inicio-labs/solver/issues/71)).

**Why a note can fail to decode.** The node builds the answer from a note it already checked when the maker's transaction went in, and our client is not older than the node, so a correct note always decodes. A note fails only when the node's record is wrong (a node bug, a corrupt record) or an answer is cut short on the way (a replica or proxy). A node newer than our client fails every note at once; the window's "other notes read" condition keeps that from closing anything.

**One node assumed.** The order of the three calls holds for one node, which only moves forward. Behind a load balancer a replica can lag the tip read first: a lagging lookup only delays an activation, a lagging spend check leaves a spent order to the spend watch, and the cap's block margin keeps a lagging replica from capping a note that landed. `solver_maker_watcher_round_seconds` shows it. The old file, `<ingest_store_path>.maker.sqlite3`, is no longer opened (README, "The maker watcher keeps no client store").

## Operations

- **Metrics** (all in memory, no database read on scrape): `solver_executor_settlement_conflicts_total{kind}`, `solver_executor_settlements_dropped_total{unconfirmed_maker_input}`, per maker `solver_maker_live_at_accept_total`, `solver_maker_accept_fallbacks_total{reason}`, `solver_maker_unknown_notes_named_total`, `solver_maker_sent_to_waiting_total`, `solver_maker_waiting_returned_total`, `solver_maker_cap_cancels_total`, `solver_maker_unreadable_cancels_total`, `solver_maker_unconfirmed_activations_total{via}` (`watcher`, `settlement`), and the gauges `solver_maker_unconfirmed_orders`, `solver_maker_waiting_orders`, `solver_maker_oldest_unconfirmed_order_age_seconds`, `solver_maker_watcher_unobserved_notes`, `solver_maker_watcher_round_seconds`. `solver_maker_watcher_block_read_age_seconds` approximates the D7 age by the wall clock; D7 itself measures it with a monotonic clock, so a clock step can't make an old block look fresh.
- **Escape hatch:** `solver-bin cancel-unconfirmed`, with the solver stopped, under the ownership lock: first claims a new owner epoch (so an intake session left over from the stopped solver can't put another order live), then closes every unconfirmed lineage and stops its root and every `waiting` row, sending `CANCELLED` `note_not_received` to makers that saw them live. A root a settlement still holds stays with it: if that settlement fails, the order stays out of the book; if it commits, its remainder is reported `CANCELLED`.
- **Rollback:** the migration's down refuses while `waiting` rows or unconfirmed lineages exist; run the hatch first.

## Consequences

- Makers' orders trade about 3 to 4 seconds sooner.
- A maker can see `UNAVAILABLE` or `CANCELLED` `note_not_received` after `LIVE`.
- Activation no longer re-sends rows that already exist, with the switch on or off.
- The watcher no longer fails a whole round for one unreadable or mismatched note.
