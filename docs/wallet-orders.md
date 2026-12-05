# Wallet orders

A wallet sends its PSWAP order to us directly, as a public or a private note,
once the note is in a block. We never relay a transaction: the wallet submits
its own. There is no cancel call: a user cancels by reclaiming the note on
chain, and the solver sees the spend.

## Flow

1. The wallet submits its PSWAP-create transaction to the Miden node.
2. Once the note is in a block, the wallet posts the note to a quote host:
   `POST /v1/orders`.
3. The quote host checks the note (no state, no network: `wallet_order::check`)
   and asks its own node whether the note is in a block.
4. It forwards the note over the **order link**, a connection the SOLVER opens
   to the quote host (like the book feed), and waits up to 5 s for the answer.
5. The solver's link thread checks the note again and hands it to ingest's
   door. Between two syncs (at most 8 orders per gap; the sync rhythm never
   moves), ingest looks the note up with its proof, adds it to its client store
   (which checks for a spend from the note's block), saves it without moving
   its sync cursor and puts it in the book.
6. Later spends are seen by one owner each:
   - ingest's sync: public orders (found by tag) and wallet orders;
   - the executor's own sync: the private remainders our settlements create
     (added to its store at confirmation), when someone else spends them;
   - the maker watcher: maker notes.

Named loop-back: an order goes in on the order link and comes back to the
quote host as a book change on the feed.

## Contract

`POST /v1/orders`, `Content-Type: application/octet-stream`, body: the note,
serialized (`Note::to_bytes()`), at most 4096 bytes. Posting the same note
again is the status check.

| Answer | When | The wallet |
|---|---|---|
| 200 `{"noteId", "state"}`, state `live`, `settling` or `done` | we hold the order (`done`: filled, spent on chain, or already spent when it arrived) | stops |
| 409 `{"noteId", "error": "not_in_block"}`, `Retry-After: 2` | the note is not in a block yet | retries; gives up after about 30 s |
| 400 `{"noteId"?, "error": "invalid", "reason"}` | the note can never be taken: `too_large`, `not_a_note`, `not_standard_pswap`, `same_token`, `zero_amount`, `unfillable`, `own_order` | stops |
| 413 / 415 | body too large / not `application/octet-stream` | fixes the request |
| 429 `{"error": "busy"}`, `Retry-After` | too many requests in flight | retries later |
| 503 `{"noteId"?, "error": "unavailable", "reason"}`, `Retry-After` | anything retryable: `no_solver`, `wrong_network`, `node_unavailable`, `solver_slow`, `behind`, `pair_not_traded`, `unavailable` | retries later |
| 403, 408, 502, 504 | from CloudFront, the WAF or the load balancer | retries later |

`GET /v1/orders` answers `{"open": true|false}`: whether a solver is linked
and the quote host's node is on its network. A wallet checks it before it
signs: funds are locked in the note from then on.

Answers are not cached (`Cache-Control: no-store`). CORS allows any origin,
`GET` and `POST`, the `Content-Type` header, and exposes `Retry-After`.

The wallet tracks its own payback and remainder notes (miden-client's PSWAP
tracking); the door sends nothing about them.

## Configuration

Solver (`solver.toml`), needs the feed on:

```toml
[quote_feed]
enabled = true
endpoints = ["quote-feed.internal:7070", "quote-feed.internal:7071"]
network = "testnet"
orders = true
orders_endpoints = ["quote-feed.internal:7072", "quote-feed.internal:7073"]
```

Quote host (each slot's toml):

```toml
[orders]
enabled = true
listen = "0.0.0.0:7072"   # 7073 on green

[node]
endpoint = "https://rpc.testnet.miden.io"
timeout_ms = 2000
```

## Operations

- Ports 7072-7073 on `quote-sg` from `solver-sg`; the quote host reaches the
  node through a NAT with its own egress IP (docs/quote-host.md, Network).
- The load balancer accepts only our CloudFront distribution's secret origin
  header; the WAF's rate rule covers `POST /v1/orders`, and its block answer
  carries CORS headers. CloudFront forwards the body and caches nothing here.
- Alerts: `quote_order_link_linked` 0 for a minute on the serving slot;
  `solver_executor_unmatched_spends` above 0 for 30 minutes; the request
  counters of `/v1/orders` by status.
- Switch off: `quote_feed.orders = false` on the solver, `[orders] enabled =
  false` on the quote host. Orders already taken stay in the book and are
  watched. Never run a solver older than the change that stops routing private
  notes to outside DEXes once private orders exist.

## Accepted risks

- The order link is protected by the security group only (no shared secret):
  anything that can reach the port could pose as the solver.
- After a lost store file, ingest re-imports private orders at startup, so some
  private remainders have two watchers until they are done.
- A maker's own claimed order posted through this door would become a maker
  order (inicio-labs/solver#116); makers use their gateway.
- A private remainder of another solver's fill of a wallet order is unknown to
  us until the wallet posts it.
