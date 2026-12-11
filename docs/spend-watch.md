# Spend watch

One thread watches the notes of every open order and retires the order when
its note is spent on chain: a maker or user reclaims it, or someone else fills
it. Source: `crates/solver/src/spend_watch.rs`.

## How it works

```
book writes (write_book) ─┐
maker intake round ───────┼─► Watch{note, nullifier} ─► spend watch ◄─► node
boot: every open order ───┘     (unbounded channel)        │
                                                           ▼
                                        write_book: mark spent + maker UNAVAILABLE
                                                           │
                                                           ▼
                                                  matcher (order removed)
```

- **One door.** Every order the solver writes passes one of three places, and
  each sends the order's note ID and nullifier to the watcher: `write_book`
  (ingest, the maker watcher's activations, the executor, wallet orders), the maker intake
  round (orders that go live at accept), and boot (every open order: active,
  stopped, waiting or in a settlement). Orders that are not live are watched
  too: a stopped remainder can still be reclaimed.
- **No database reads.** The watcher keeps the watched notes in memory. The
  channel is unbounded: a writer sends while it holds the publication lock, so
  a bounded channel would stop every book write behind a slow watcher.
  `solver_spend_watch_inbox` shows its depth.
- **One round** every `engine.spend_watch_interval_ms` (default 1 s): read the
  chain tip once; if there is a new block, ask the node (`SyncNullifiers`, by
  16-bit prefix) for spends of watched notes from the block after the last one
  checked, and of up to 1,000 new notes from the block they landed in, both
  up to that tip. Only an exact nullifier match counts. A tip behind the last
  block checked skips the round.
- **Where a new note starts.** A note cannot be spent before it lands, so its
  first check starts at the block it landed in. The watcher asks the node
  (`GetNotesById`, one call per batch; private notes come back with their
  inclusion block too). A note the node does not know is not in a block yet:
  it starts 100 blocks before the tip, for a replica behind. No start is later
  than that. A batch is read in one scan from its earliest start, so the
  first check reads as far back as the batch's oldest note, never the whole
  chain. After that first check the note joins the others.
- **Overlap.** The client's pager stops at the node's own tip without saying
  so, so a replica behind the tip it reported would cut a scan short. Each
  scan of watched notes re-reads 100 blocks before the last one checked, and
  every 300th scan re-reads 1,000: a slow safety net for a replica further
  behind or a wrong page.
- **The write** goes through `write_book`, like every other spend path: the
  maker hears UNAVAILABLE for an order it saw live, and the order row becomes
  `onchain_nullified` only if it is active, stopped or waiting. An order in a
  settlement belongs to the executor, which confirms it by our transaction or
  releases it after checking its note. Only rows this write changed leave the
  matcher's book.
- **No "unwatch".** A note stops being watched once its spend is seen: a
  closed order is always a spent note (filled by us, or spent elsewhere). An
  order that is never spent stays watched until it is.

## Failures

- **Node error:** counted (`solver_spend_watch_node_errors_total`) and logged
  at `warn`; the next round repeats the same checks. Nothing is lost. The two
  scans are committed on their own: new notes that keep failing (their
  lookup, or a scan over too many pages) never stop the checks of watched
  ones. A round whose new notes failed does not count for `/readyz`: while
  they keep failing, it turns 503 after `readiness_freshness_secs`, and one
  round that checks them makes it ready again.
- **Short database error:** the spends found are kept and written first next
  round, before any new check.
- **The database refuses the write** (a constraint, a trigger, a missing
  grant, a lock or statement timeout): retried every round with the same
  spends, and no new check runs until it goes through. The solver stays up,
  `/readyz` turns 503 once the last round is older than
  `readiness_freshness_secs`, and the log names the error.
- **Fatal database error, or the thread ends:** the solver stops, like for any
  other writer. If the cause comes back with the same spends, every restart
  re-watches them, finds them spent and stops again: a crash loop. That needs
  a stored row the write cannot read (a maker order whose depth does not fit
  a `u32`), a panic in the write, or a write slower than the 30-second write
  deadline every time. The log names the error; fix the row by hand.
- **Stale:** `/readyz` returns 503 once the last round that counts (every
  check in it worked) is older than `readiness_freshness_secs`.

## Limits

- A note created and spent in the same block is erased: the block keeps no
  nullifier for it, so no scan finds that spend. Our own remainders are
  checked once when their settlement is confirmed, before they enter the
  book; a maker order whose note never lands is closed by the cap.
- Other spend checks stay where they decide something the watcher cannot:
  ingest drops a public order spent in the same sync that found it, the
  startup check closes orders spent while the solver was down before the book
  is loaded, and the executor checks inputs before confirming or releasing a
  settlement. The first one to write closes the row; the rest change nothing.
  `solver_orders_spent_total{source}` shows which path wrote first.
- Pending maker notes (no order row yet) are the maker watcher's until they
  land; from then on their spends are the watcher's.
