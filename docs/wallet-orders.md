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
| 400 `{"noteId"?, "error": "invalid", "reason"}` | the note can never be taken: `not_a_note`, `not_standard_pswap`, `same_token`, `zero_amount`, `unfillable`, `own_order` | stops |
| 422 `{"noteId", "error": "pair_not_traded"}` | the solver does not clear this pair (the same answer for a minute) | stops; the user reclaims |
| 413 `{"error": "too_large"}` | the body is over 4096 bytes | stops |
| 415 `{"error": "content_type"}` | not `application/octet-stream` | fixes the request |
| 429 `{"error": "busy"}`, `Retry-After` | too many requests in flight | retries later |
| 503 `{"noteId"?, "error": "unavailable", "reason"}`, `Retry-After` | anything retryable: `no_solver`, `wrong_network`, `node_unavailable`, `not_ready`, `solver_slow`, `behind`, `unavailable`, `timeout` | retries after `Retry-After` |
| 403, 408, 502, 504 | from CloudFront, the WAF or the load balancer | retries later |

Retrying has a bound: a wallet that has had no 200 for 5 minutes stops,
tells the user the order was not taken, and offers to reclaim the note (the
funds are in it). Posting it again later is safe.

`GET /v1/orders` answers `{"open": true}` or `{"open": false, "reason"}` with
a reason from the 503 list: whether a solver is linked and named its account,
and whether the quote host's node is up and on its network (read again every
minute, at once after a failed node call). A wallet checks it before it
signs: funds are locked in the note from then on.

Answers are not cached (`Cache-Control: no-store`, on every answer of this
route). CORS allows any origin, `GET` and `POST`, the `Content-Type` header,
and exposes `Retry-After`.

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
timeout_ms = 2000         # each node call; 100 to 2000
```

The slot files in `deploy/quote-host/` carry no `[orders]` block while wallet
orders are off. Before rolling either side back past the release that added
these keys, take them out (`[orders]` and `[node]` on the quote host,
`orders` and `orders_endpoints` in `solver.toml`): older binaries refuse
unknown keys and would not start.

## Switching on

Prerequisites, all before `[orders] enabled = true` anywhere:

1. Security groups: 7072-7073 on `quote-sg` from `solver-sg` only.
2. The quote host's egress to the node: a NAT with its own egress IP, and a
   DNS Firewall allow-list for the node's host name (or a VPC-internal proxy),
   so the host that parses public bodies reaches only the node
   (docs/quote-host.md, Network).
3. The load balancer accepts only requests carrying our CloudFront
   distribution's secret origin header.
4. The WAF's rate rule covers `POST /v1/orders` per client IP, and its block
   answer carries CORS headers.
5. CloudFront behaviour for `/v1/orders`: `GET`, `POST` and `OPTIONS` allowed,
   caching disabled, `Origin` and the preflight headers
   (`Access-Control-Request-Method`, `Access-Control-Request-Headers`)
   forwarded to the origin.
6. The alerts below are loaded.

Then, in order:

1. The solver: `quote_feed.orders = true` and `orders_endpoints`, then a
   restart (read at start). Until a slot serves the link it retries and logs
   `order link down; reconnecting` once a minute; nothing else changes.
2. Each slot's TOML gets the `[orders]` and `[node]` blocks; they take
   effect at the next `deploy.sh` of that slot (deploy both). On a slot that
   serves the link, `deploy.sh` moves traffic only once
   `quote_order_link_linked` is 1, so this step comes after the solver's:
   in the other order the deploy stops after 120 s, says why, and the old
   slot keeps serving.
3. `GET /v1/orders` through CloudFront answers `{"open": true}`.


## Operations

- Ports 7072-7073 on `quote-sg` from `solver-sg`; the quote host reaches the
  node through a NAT with its own egress IP (docs/quote-host.md, Network).
- The edge rules in "Switching on" stay in place while the door is on:
  without the secret origin header anyone can put their own CloudFront in
  front of the load balancer and skip our WAF; without the rate rule one
  client can hold all 64 request slots, drive the node lookups, and fill
  ingest's door.
- Alerts (`deploy/quote-host/alerts.yml`): `QuoteHostOrderLinkDown`
  (`quote_order_link_linked` 0 for a minute on the serving slot) and
  `SolverUnmatchedSpendsDropped` (a spend the executor's store saw was given
  up after 30 minutes without its order row). The request counters of
  `/v1/orders` by status are on the dashboard, not alerted.
- Switch off: `[orders] enabled = false` on the quote host's slots (deploy
  both), then `quote_feed.orders = false` on the solver (the reverse order
  would leave the next `deploy.sh` waiting for a link that never comes). Orders already taken stay in the book and are
  watched. Never run a solver older than the change that stops routing private
  notes to outside DEXes once private orders exist.

## Accepted risks

- The order link is protected by the security group only (no shared secret,
  no TLS). Anything that can reach ports 7072-7073 can send a hello with the
  largest owner epoch and then: lock the real solver out for as long as it
  holds the link; read every wallet order sent to the door, private notes'
  full contents included (enough to fill them at the user's price); answer
  `live` so wallets stop retrying; and keep `quote_order_link_linked` at 1 so
  no alert fires. The host logs each accepted link's peer address. A
  pre-shared key over the hello (or mTLS) closes this, and is the next step
  if the link ever leaves one VPC.
- After a lost store file, ingest re-imports private orders at startup, so some
  private remainders have two watchers until they are done.
- A maker's own claimed order posted through this door would become a maker
  order (inicio-labs/solver#116); makers use their gateway.
- A private remainder of another solver's fill of a wallet order is unknown to
  us until the wallet posts it.
