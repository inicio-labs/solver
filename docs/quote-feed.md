# Quote feed

The solver sends its book, Binance prices, remembered makers' prices and settlement times **one way**
to quote hosts, which answer the public price API (`docs/price-api.md`) from them. A quote host can
fail in any way without the solver noticing more than a closed socket: the solver never reads from it.

Wire format: [`crates/solver/proto/quote/v1/feed.proto`](../crates/solver/proto/quote/v1/feed.proto).
Code: `crates/solver/src/quote_feed/` (`wire.rs` both ways, `source.rs` the solver's thread,
`copy.rs` the receiving copy).

## Rules

1. **Latest state, never a change.** Every message holds the current state of what it names: an
   order live with its fields or gone, a symbol's quote, a pair's remembered price or its settlement
   times. Applying a state twice changes nothing.
2. **The book order by order.** What clearing reads from each live order: its pair, its own amounts
   (`rate_requested` / `rate_offered`), its priority (place in the queue) and its minimum fill step.
   No note IDs (an order is a number that lives for one session), no maker identity, no expiry
   (expired orders leave the book and arrive as gone).
3. **Checked.** Every frame that changes orders carries a digest for each pair it changes: the
   wrapping sum (mod 2^128) of a blake3 hash of every live order's fields. The receiver works out
   itself which pairs it changed and requires a matching digest for each. The hash leaves out the
   order's number (so every copy agrees whatever it names orders by); two orders swapped between
   numbers are caught at the next change of either. When the solver's own copy differs from the
   matcher's book (a bug), it sends the matcher's digest for that pair, so quote hosts fail their check
   and answer `not_ready` rather than from a wrong book.
4. **One repair path.** On any doubt (a gap, a digest that differs, a frame it cannot read) the
   quote host closes the connection. The solver reconnects and sends a full snapshot.

## A connection

```
Hello ─▶ SnapshotBegin ─▶ SnapshotPair × n ─▶ SnapshotEnd ─▶ (Batch | Heartbeat)*
```

| Frame | Contents |
|---|---|
| `Hello` | protocol (1), network name, session (`owner_epoch`, random nonce), build, and what the solver loaded at startup: registered tokens, each token's Binance asset, the clearing pairs and their rules, the valuation asset, the answer terms (fee, tolerance, swap timings, currency, precision) |
| `SnapshotBegin` | `seq`, everything but the orders (markets, every quote, every remembered price, every pair's settlement times, whether the executor takes batches), and how many `SnapshotPair` frames follow |
| `SnapshotPair` | live orders of one directed pair, at most 50,000 per frame (a large pair in several; a slow link keeps moving bytes) |
| `SnapshotEnd` | `seq` again and the digest of every pair holding orders |
| `Batch` | `from_seq..=to_seq`: the latest state of every order, quote, remembered price and settlement time changed in those rounds, and the digest of every pair whose orders changed |
| `Heartbeat` | the connection's current `seq`, after a quiet second |

Each frame is a 4-byte big-endian length, then the protobuf `Frame`. Frames over 64 MiB are refused.

`seq` counts the solver's rounds that changed something. A round runs as soon as a book batch from
the matcher, a new price or a settlement time arrives; book changes are applied at most every 250 ms
(at once when the last book round is older), rounds with only prices or settlement times at most
every 100 ms. When a connection's write is
still in progress, the rounds after it merge into its next batch (`from_seq..=to_seq` spans them).

`sent_ms` is milliseconds since the solver process's feed started. Ages on the wire (a quote's age,
how long a pair's book has had nothing crossing) are taken when the frame is built.

## The solver's side

- One thread (`quote-feed`), its own single-thread runtime, lower OS priority, not joined at
  shutdown. It is the only reader of the matcher's book batches and keeps the copy the in-process
  price API quotes from, whether or not sending is on.
- Per endpoint: resolve the name on every attempt (a replaced machine keeps its name), connect within
  3 s, send `Hello` and a snapshot, then a frame per round or a heartbeat each quiet second.
- A write that makes no progress for 5 s drops the connection; `TCP_USER_TIMEOUT` is 10 s on Linux;
  the receive buffer is 4 KiB and never read.
- Reconnect after 1 s, doubling to 30 s with up to 25 % less at random; a connection that lasted 30 s
  resets it.
- A connection with more than 250,000 order states pending (it cannot keep up with the book) is
  dropped and comes back with a snapshot, so a slow-but-moving quote host cannot grow the solver's
  memory.
- A writer that panics is restarted after 1 s. If the round loop itself stops,
  `solver_quote_feed_up` goes to 0 and quote hosts go stale (they answer `not_ready`).

```toml
[quote_feed]
enabled = true                              # kill switch; off by default
endpoints = ["quote-feed.internal:7070"]    # one or two
network = "testnet"
```

Metrics: `solver_quote_feed_*` (README, Metrics).

## The receiving side's obligations

A quote host that follows this contract never answers from a book the solver did not have:

- **Answer only from a checked copy.** A copy is checked when a snapshot ended with every pair's
  digest matching, and after each batch that applied with matching digests.
- **A gap or a frame it cannot apply ends the connection.** A digest that differs drops the copy at
  once; after a gap or a closed connection the copy is kept (it is a real, older state) but ages out.
- **The copy's age is reset only by frames that confirm it:** an applied batch, an accepted snapshot,
  or a heartbeat whose `seq` is the copy's. A `Hello` or a frame on a connection still in its
  snapshot does not.
- **One session at a time.** A `Hello` with a lower `owner_epoch` than the current session's is an
  older solver process: refuse it while the current session is connected or its copy is recent
  (once it is gone, accept it: the database's epoch can go back after a restore). An equal or
  higher one replaces the current connection. The new session's tokens, pairs and terms take effect
  with its first accepted snapshot, never beside the older session's copy.
- **Only connections that said Hello count.** Frames already queued from a connection that was
  closed are ignored, a Hello among them too; a connection that sends no Hello within the silence
  limit is closed.
- **Lag**: the lowest `arrival − sent_ms` of the session's last 5 minutes is the baseline; each
  frame's lag is its own `arrival − sent_ms` minus it. The baseline resets with every new session (a
  new process has a new clock base); a one-off step between the clocks is forgiven once it is older
  than the window.
- **Silence** is measured in bytes, not frames: a large snapshot on a slow link is still progress.
