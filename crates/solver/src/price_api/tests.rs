//! Price-API tests, in memory: the API reads no database.

use std::future::IntoFuture;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use axum_test::TestServer;
use miden_protocol::account::AccountId;
use miden_protocol::crypto::utils::Serializable;
use miden_protocol::testing::account_id::{
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
};
use serde_json::{json, Value};
use tokio::sync::watch;

use super::{build_app, AnswerTerms, PriceApiConfig, PriceApiState, QuoteInputs};
use crate::book_feed::{BookEntry, BookFeed, OrderState};
use crate::book_feed::{BookLevel, QueuedOrder, QuoteBook, SwapBookSnapshot};
use crate::clearing::RateKey;
use crate::db::postgres_models::RegisteredTokenRow;
use crate::price::test_support::{asset, btc, eth, market, usdt};
use crate::price::{MarketPlan, PairRules, PriceSnapshot};
use crate::swap_eta::{RememberedPrices, SettlementStats};
use rust_decimal::Decimal;

/// Long enough that a slow test cannot make a fresh quote stale.
const TTL: Duration = Duration::from_secs(3_600);

fn faucet_a() -> AccountId {
    AccountId::try_from(ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET).unwrap()
}
fn faucet_b() -> AccountId {
    AccountId::try_from(ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1).unwrap()
}
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}
/// Receipt time of a quote that is still fresh, or already stale.
fn received(fresh: bool) -> Instant {
    if fresh {
        Instant::now()
    } else {
        Instant::now().checked_sub(2 * TTL).unwrap()
    }
}

struct Harness {
    server: TestServer,
}

fn cfg() -> PriceApiConfig {
    PriceApiConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        max_batch: 3,
        timeout_ms: 2000,
        workers: 2,
        max_connections: 1024,
        header_timeout_ms: 75_000,
        swap_eta_wait_ms: 5000,
    }
}

fn terms() -> AnswerTerms {
    AnswerTerms {
        vs_currency: "usdt".into(),
        precision: "full".into(),
        swap_matching_trigger_ms: 1000,
        swap_sync_ms: 5000,
        swap_proving_ms: 2000,
        swap_block_ms: 6000,
        swap_offmarket_tolerance_bps: 50,
        clearing_fee_ppm: 1_000,
    }
}

/// The configured clearing pairs: ETH-USDT (faucets A and B) and BTC-USDT.
fn markets() -> MarketPlan {
    MarketPlan::new(
        [
            (eth(), asset("ETH")),
            (usdt(), asset("USDT")),
            (btc(), asset("BTC")),
        ],
        vec![
            market("ETH-USDT", eth(), usdt(), "ETHUSDT"),
            market("BTC-USDT", btc(), usdt(), "BTCUSDT"),
        ],
        asset("USDT"),
    )
    .unwrap()
}

/// The API's router with `registered` = (faucet, decimals, ticker) and
/// `snapshot`, `book` and `stats` as its inputs.
fn app(
    registered: &[(AccountId, Option<u8>, Option<&str>)],
    snapshot: PriceSnapshot,
    book: SwapBookSnapshot,
    stats: SettlementStats,
) -> axum::Router {
    let tokens = registered
        .iter()
        .map(|(id, decimals, ticker)| RegisteredTokenRow {
            token_id: id.to_bytes(),
            decimals: decimals.map(i32::from),
            ticker: ticker.map(str::to_owned),
        })
        .collect();
    // The receivers keep the values after their senders drop.
    let (_tx, prices) = watch::channel(Arc::new(snapshot));
    let (_book_tx, book_rx) = watch::channel(Arc::new(quote_book(book)));
    let (_remembered_tx, remembered_rx) = watch::channel(Arc::new(RememberedPrices::new()));
    let (_stats_tx, stats_rx) = watch::channel(Arc::new(stats));
    let state = PriceApiState::new(
        &cfg(),
        &terms(),
        QuoteInputs {
            prices,
            book: book_rx,
            remembered: remembered_rx,
            stats: stats_rx,
        },
        tokens,
        &markets(),
    );
    build_app(state, &cfg())
}

/// The quote book of `levels`: each level one order offering its volume at
/// the level's rate (the requested amount rounded up when the rate does not
/// divide it), with no minimum fill.
fn quote_book(levels: SwapBookSnapshot) -> QuoteBook {
    let queues = levels
        .iter()
        .map(|(&pair, levels)| {
            let orders = levels
                .iter()
                .map(|level| QueuedOrder {
                    offered: level.volume,
                    requested: u64::try_from(
                        (u128::from(level.volume) * u128::from(level.rate.requested))
                            .div_ceil(u128::from(level.rate.offered)),
                    )
                    .unwrap(),
                    min_fill_step: 0,
                })
                .collect();
            (pair, orders)
        })
        .collect();
    QuoteBook { levels, queues }
}

/// Register `registered` = (faucet, decimals, ticker) and serve `snapshot`.
async fn serve(
    registered: &[(AccountId, Option<u8>, Option<&str>)],
    snapshot: PriceSnapshot,
    book: SwapBookSnapshot,
    stats: SettlementStats,
) -> Harness {
    Harness {
        server: TestServer::new(app(registered, snapshot, book, stats)),
    }
}

/// A harness for the price endpoints: `prices` values tokens (whole USDT per
/// whole token; `None` = the token is USDT itself), received fresh or stale.
async fn harness(
    registered: &[(AccountId, Option<u8>, Option<&str>)],
    prices: &[(AccountId, Option<&str>)],
    fresh: bool,
) -> Harness {
    let received_at = received(fresh);
    let valuations: Vec<_> = prices
        .iter()
        .map(|(id, raw)| (*id, raw.map(|raw| (raw, received_at))))
        .collect();
    let snapshot = PriceSnapshot::for_tests(&[], &valuations, TTL);
    serve(
        registered,
        snapshot,
        SwapBookSnapshot::default(),
        SettlementStats::new(),
    )
    .await
}

/// A harness for `/v1/swap-eta`: `market` is the A/B clearing pair's price in
/// whole B per whole A (`None` = no market), received fresh or stale.
async fn swap_server_at(
    fresh: bool,
    registered: &[(AccountId, Option<u8>)],
    market: Option<&str>,
    book: SwapBookSnapshot,
    stats: SettlementStats,
) -> Harness {
    let registered: Vec<_> = registered
        .iter()
        .map(|(id, dec)| (*id, *dec, None))
        .collect();
    let pairs: Vec<_> = market
        .map(|raw| (faucet_a(), faucet_b(), raw, received(fresh)))
        .into_iter()
        .collect();
    let snapshot = PriceSnapshot::for_tests(&pairs, &[], TTL);
    serve(&registered, snapshot, book, stats).await
}

async fn swap_server(
    registered: &[(AccountId, Option<u8>)],
    market: Option<&str>,
    book: SwapBookSnapshot,
    stats: SettlementStats,
) -> Harness {
    swap_server_at(true, registered, market, book, stats).await
}

/// A book with one level on directed pair `(offered, requested)`.
fn book(
    offered_tok: AccountId,
    requested_tok: AccountId,
    requested: u64,
    offered: u64,
    volume: u64,
) -> SwapBookSnapshot {
    let level = BookLevel {
        rate: RateKey::new(requested, offered),
        volume,
    };
    [((offered_tok, requested_tok), vec![level])].into()
}

/// Stats from an executor that is taking batches.
fn running() -> SettlementStats {
    let mut stats = SettlementStats::new();
    stats.executor_accepting = true;
    stats
}

/// Buyers of A paying 2.14 B per A, eligible at the market of 2 B per A.
fn buyers(volume: u64) -> SwapBookSnapshot {
    book(faucet_b(), faucet_a(), 1_400_000, 3_000_000, volume)
}

fn url(faucet: AccountId, q: &str) -> String {
    format!("/v1/price/{}{}", faucet.to_hex(), q)
}

#[tokio::test]
async fn unknown_faucet_is_404() {
    let h = harness(&[], &[], true).await;
    let r = h.server.get(&url(faucet_a(), "")).await;
    assert_eq!(r.status_code(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn registered_but_unpriced_is_503() {
    let h = harness(&[(faucet_a(), Some(6), Some("USDC"))], &[], true).await;
    let r = h.server.get(&url(faucet_a(), "")).await;
    assert_eq!(r.status_code(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn happy_path_returns_price_decimals_ticker() {
    let h = harness(
        &[(faucet_a(), Some(6), Some("USDC"))],
        &[(faucet_a(), Some("0.99987"))],
        true,
    )
    .await;
    let r = h.server.get(&url(faucet_a(), "?precision=full")).await;
    assert_eq!(r.status_code(), StatusCode::OK);
    let v: Value = r.json();
    assert_eq!(v["price"].as_str().unwrap(), "0.99987");
    assert_eq!(v["decimals"].as_u64().unwrap(), 6);
    assert_eq!(v["ticker"].as_str().unwrap(), "USDC");
    assert_eq!(v["vs_currency"].as_str().unwrap(), "usdt");
    assert_eq!(v["source"].as_str().unwrap(), "binance");
    assert!(!v["stale"].as_bool().unwrap());
}

#[tokio::test]
async fn precision_formatting_and_subcent_preserved() {
    let h = harness(
        &[(faucet_a(), Some(6), None)],
        &[(faucet_a(), Some("0.0034"))],
        true,
    )
    .await;
    // Fixed precision rounds for display...
    let r2: Value = h.server.get(&url(faucet_a(), "?precision=2")).await.json();
    assert_eq!(r2["price"].as_str().unwrap(), "0.00");
    // ...but `full` preserves the sub-cent value (not $0.00).
    let rf: Value = h
        .server
        .get(&url(faucet_a(), "?precision=full"))
        .await
        .json();
    assert_eq!(rf["price"].as_str().unwrap(), "0.0034");
    // Garbage precision → 400.
    let rb = h.server.get(&url(faucet_a(), "?precision=abc")).await;
    assert_eq!(rb.status_code(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn decimals_null_until_fetched() {
    let h = harness(
        &[(faucet_a(), None, None)],
        &[(faucet_a(), Some("1"))],
        true,
    )
    .await;
    let v: Value = h.server.get(&url(faucet_a(), "")).await.json();
    assert!(v["decimals"].is_null());
    assert!(v.get("ticker").map(|t| t.is_null()).unwrap_or(true));
}

#[tokio::test]
async fn stale_fails_closed_unless_allowed() {
    let h = harness(
        &[(faucet_a(), Some(6), None)],
        &[(faucet_a(), Some("1"))],
        false,
    )
    .await;
    let r = h.server.get(&url(faucet_a(), "")).await;
    assert_eq!(r.status_code(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r.json::<Value>()["error"].as_str().unwrap(), "stale");
    let r2 = h.server.get(&url(faucet_a(), "?allow_stale=true")).await;
    assert_eq!(r2.status_code(), StatusCode::OK);
    let v: Value = r2.json();
    assert!(v["stale"].as_bool().unwrap());
    // `as_of` is the receipt time: two TTLs ago.
    let expected = now() - 2 * TTL.as_secs() as i64;
    assert!((v["as_of"].as_i64().unwrap() - expected).abs() <= 5, "{v}");
}

/// A token without any Binance market gets a distinct, non-retryable code.
#[tokio::test]
async fn unpriced_token_distinguishes_no_market_from_no_quote() {
    let h = harness(&[(faucet_a(), Some(6), Some("USDC"))], &[], true).await;
    let r = h.server.get(&url(faucet_a(), "")).await;
    assert_eq!(r.status_code(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r.json::<Value>()["error"].as_str().unwrap(), "no_market");
}

#[tokio::test]
async fn batch_returns_map_and_caps_size() {
    let h = harness(
        &[
            (faucet_a(), Some(6), Some("USDC")),
            (faucet_b(), Some(8), Some("ETH")),
        ],
        &[(faucet_a(), Some("1")), (faucet_b(), Some("3000"))],
        true,
    )
    .await;
    let ids = format!("{},{}", faucet_a().to_hex(), faucet_b().to_hex());
    let r = h.server.get(&format!("/v1/prices?ids={ids}")).await;
    assert_eq!(r.status_code(), StatusCode::OK);
    assert_eq!(r.json::<Value>().as_object().unwrap().len(), 2);
    // max_batch = 3 → 4 ids is rejected.
    let a = faucet_a().to_hex();
    let many = format!("{a},{a},{a},{a}");
    let rc = h.server.get(&format!("/v1/prices?ids={many}")).await;
    assert_eq!(rc.status_code(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn precision_boundaries_and_config_default() {
    let h = harness(
        &[(faucet_a(), Some(6), None)],
        &[(faucet_a(), Some("0.99987"))],
        true,
    )
    .await;
    // precision=0 → integer string (rounds 0.99987 → "1").
    let r0: Value = h.server.get(&url(faucet_a(), "?precision=0")).await.json();
    assert_eq!(r0["price"].as_str().unwrap(), "1");
    assert_eq!(r0["precision"].as_str().unwrap(), "0");
    // precision=18 is in range (max).
    let r18 = h.server.get(&url(faucet_a(), "?precision=18")).await;
    assert_eq!(r18.status_code(), StatusCode::OK);
    assert_eq!(r18.json::<Value>()["precision"].as_str().unwrap(), "18");
    // precision=19 is out of range → 400.
    let r19 = h.server.get(&url(faucet_a(), "?precision=19")).await;
    assert_eq!(r19.status_code(), StatusCode::BAD_REQUEST);
    // Negative → 400.
    let rneg = h.server.get(&url(faucet_a(), "?precision=-1")).await;
    assert_eq!(rneg.status_code(), StatusCode::BAD_REQUEST);
    // No param → the configured default (full) → unrounded value.
    let rd: Value = h.server.get(&url(faucet_a(), "")).await.json();
    assert_eq!(rd["price"].as_str().unwrap(), "0.99987");
    assert_eq!(rd["precision"].as_str().unwrap(), "full");
}

#[tokio::test]
async fn malformed_faucet_id_is_400() {
    let h = harness(
        &[(faucet_a(), Some(6), None)],
        &[(faucet_a(), Some("1"))],
        true,
    )
    .await;
    // Not 404: a syntactically invalid id is a client error, distinct from an
    // unknown (but well-formed) faucet.
    let r = h.server.get("/v1/price/not-a-hex-id").await;
    assert_eq!(r.status_code(), StatusCode::BAD_REQUEST);
    let v: Value = r.json();
    assert!(v.get("error").is_some(), "error body present: {v}");
}

#[tokio::test]
async fn batch_omits_unknown_and_unpriced_and_empty_is_empty_map() {
    // faucet_a: registered + priced; faucet_b: registered but UNPRICED.
    let h = harness(
        &[
            (faucet_a(), Some(6), Some("USDC")),
            (faucet_b(), Some(8), Some("ETH")),
        ],
        &[(faucet_a(), Some("1"))],
        true,
    )
    .await;
    // ids = priced + unpriced → only the priced one appears.
    let ids = format!("{},{}", faucet_a().to_hex(), faucet_b().to_hex());
    let v: Value = h.server.get(&format!("/v1/prices?ids={ids}")).await.json();
    let obj = v.as_object().unwrap();
    assert_eq!(obj.len(), 1);
    assert!(obj.contains_key(&faucet_a().to_hex()));
    assert!(!obj.contains_key(&faucet_b().to_hex()));
    // No ids → 200 with an empty map (not an error).
    let re = h.server.get("/v1/prices").await;
    assert_eq!(re.status_code(), StatusCode::OK);
    assert_eq!(re.json::<Value>().as_object().unwrap().len(), 0);
}

#[tokio::test]
async fn valuation_quote_asset_is_worth_exactly_one() {
    let h = harness(
        &[(faucet_a(), Some(6), Some("USDT"))],
        &[(faucet_a(), None)],
        true,
    )
    .await;
    let v: Value = h.server.get(&url(faucet_a(), "")).await.json();
    assert_eq!(v["price"].as_str().unwrap(), "1");
    assert!(!v["stale"].as_bool().unwrap());
    assert!((v["as_of"].as_i64().unwrap() - now()).abs() <= 5);
}

#[tokio::test]
async fn batch_omits_stale_unless_allowed() {
    let h = harness(
        &[(faucet_a(), Some(6), None)],
        &[(faucet_a(), Some("1"))],
        false,
    )
    .await;
    let ids = format!("/v1/prices?ids={}", faucet_a().to_hex());
    let v: Value = h.server.get(&ids).await.json();
    assert!(v.as_object().unwrap().is_empty());
    let v: Value = h
        .server
        .get(&format!("{ids}&allow_stale=true"))
        .await
        .json();
    assert!(v[faucet_a().to_hex()]["stale"].as_bool().unwrap());
}

#[tokio::test]
async fn routing_is_v1_scoped_and_get_only() {
    let h = harness(
        &[(faucet_a(), Some(6), None)],
        &[(faucet_a(), Some("1"))],
        true,
    )
    .await;
    // Unknown route under /v1 → 404.
    let r1 = h.server.get("/v1/bogus").await;
    assert_eq!(r1.status_code(), StatusCode::NOT_FOUND);
    // The same handler without the /v1 prefix is not mounted → 404.
    let r2 = h
        .server
        .get(&format!("/price/{}", faucet_a().to_hex()))
        .await;
    assert_eq!(r2.status_code(), StatusCode::NOT_FOUND);
    // Wrong method on a real route → 405.
    let r3 = h
        .server
        .post(&format!("/v1/price/{}", faucet_a().to_hex()))
        .await;
    assert_eq!(r3.status_code(), StatusCode::METHOD_NOT_ALLOWED);
    // The swap model lives under /v2 only, prices under /v1 only.
    let r4 = h.server.get("/v1/pair-price").await;
    assert_eq!(r4.status_code(), StatusCode::NOT_FOUND);
    let r5 = h
        .server
        .get(&format!("/v2/price/{}", faucet_a().to_hex()))
        .await;
    assert_eq!(r5.status_code(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn cors_header_present_for_browser_clients() {
    // A browser wallet / extension fetches cross-origin → the response must
    // carry Access-Control-Allow-Origin, else the browser blocks it.
    let h = harness(
        &[(faucet_a(), Some(6), Some("USDC"))],
        &[(faucet_a(), Some("1"))],
        true,
    )
    .await;
    let r = h.server.get(&url(faucet_a(), "")).await;
    assert_eq!(r.status_code(), StatusCode::OK);
    let acao = r
        .maybe_header("access-control-allow-origin")
        .expect("CORS allow-origin header present");
    assert_eq!(acao.to_str().unwrap(), "*");
}

// ── v2 swap-eta ───────────────────────────────────────────────────────────
// The A/B market is 2 B per A (both tokens 0 decimals in the market plan);
// fee 0.1%, tolerance 0.5% (see `serve`).

fn registered() -> [(AccountId, Option<u8>); 2] {
    [(faucet_a(), Some(8)), (faucet_b(), Some(8))]
}

async fn swap_status(h: &Harness, query: &str) -> StatusCode {
    h.server
        .get(&format!("/v2/swap-eta?{query}"))
        .await
        .status_code()
}

async fn swap_get(h: &Harness, query: &str) -> Value {
    let r = h.server.get(&format!("/v2/swap-eta?{query}")).await;
    assert_eq!(r.status_code(), StatusCode::OK, "{}", r.text());
    r.json()
}

/// `offered_faucet=A&requested_faucet=B` plus `rest`.
fn a_for_b(rest: &str) -> String {
    format!(
        "offered_faucet={}&requested_faucet={}&{rest}",
        faucet_a().to_hex(),
        faucet_b().to_hex()
    )
}

#[tokio::test]
async fn swap_eta_quotes_a_full_fill_at_market() {
    let h = swap_server(&registered(), Some("2"), buyers(3_000_000), running()).await;
    let v = swap_get(
        &h,
        &a_for_b("offered_amount=1000000&requested_amount=1990000"),
    )
    .await;
    assert_eq!(v["priceBand"], "at_market");
    assert_eq!(v["fillStatus"], "full");
    assert!(v["reason"].is_null());
    assert_eq!(v["fillableOfferedAmount"], "1000000");
    assert_eq!(v["fillableRequestedAmount"], "1990000");
    assert_eq!(v["expectedRequestedAmount"], "1998000");
    assert_eq!(v["feePpm"], 1_000);
    assert_eq!(v["feeAmount"], "2000");
    assert_eq!(v["marketPrice"], "2");
    assert_eq!(v["fillPrice"], "1.998");
    // The book takes 3_000_000 B: 1_500_000 A, more than this order.
    assert_eq!(v["maxOfferedAmount"], "1500000");
    assert_eq!(v["settlementsRunning"], true);
    assert!(v.get("canFill").is_none() && v.get("offMarket").is_none());
    assert_eq!(v["estimatedSeconds"], 14);
    assert!(v["median24hSeconds"].is_null());
}

#[tokio::test]
async fn swap_eta_quotes_a_partial_fill_and_respects_the_min_fill_step() {
    let h = swap_server(&registered(), Some("2"), buyers(1_000_000), running()).await;
    let v = swap_get(
        &h,
        &a_for_b("offered_amount=1000000&requested_amount=1990000"),
    )
    .await;
    assert_eq!(v["fillStatus"], "partial");
    assert_eq!(v["fillableOfferedAmount"], "500000");
    assert_eq!(v["fillableRequestedAmount"], "995000");
    assert_eq!(v["maxOfferedAmount"], "500000");
    assert_eq!(v["estimatedSeconds"], 14);
    let v = swap_get(
        &h,
        &a_for_b("offered_amount=1000000&requested_amount=1990000&min_fill_step=1000000"),
    )
    .await;
    assert_eq!(v["fillStatus"], "none");
    assert_eq!(v["reason"], "liquidity");
}

#[tokio::test]
async fn swap_eta_has_no_eta_while_the_solver_cannot_settle() {
    // The executor has not started, or is in verification mode: the book
    // still fills the order, but not now.
    let paused = SettlementStats::new();
    let h = swap_server(&registered(), Some("2"), buyers(3_000_000), paused).await;
    let v = swap_get(
        &h,
        &a_for_b("offered_amount=1000000&requested_amount=1990000"),
    )
    .await;
    assert_eq!(v["fillStatus"], "full");
    assert_eq!(v["settlementsRunning"], false);
    assert!(v["estimatedSeconds"].is_null());
}

#[tokio::test]
async fn swap_eta_tolerates_a_small_gap_and_flags_a_large_one() {
    let mut stats = running();
    for d in [10u64, 30, 20] {
        stats.record((faucet_a(), faucet_b()), now() as u64, d);
    }
    let h = swap_server(&registered(), Some("2"), buyers(3_000_000), stats).await;
    // 2.005 B per A: above the 1.998 fill price, inside the tolerance.
    let v = swap_get(
        &h,
        &a_for_b("offered_amount=1000000&requested_amount=2005000"),
    )
    .await;
    assert_eq!(v["priceBand"], "tolerated");
    assert_eq!(v["fillStatus"], "full");
    assert!(v["estimatedSeconds"].is_null());
    // 2.1 B per A: past it.
    let v = swap_get(
        &h,
        &a_for_b("offered_amount=1000000&requested_amount=2100000"),
    )
    .await;
    assert_eq!(v["priceBand"], "off_market");
    assert_eq!(v["fillStatus"], "none");
    assert_eq!(v["reason"], "price");
    assert_eq!(v["fillableOfferedAmount"], "0");
    assert!(v["maxOfferedAmount"].is_null());
    assert_eq!(v["median24hSeconds"], 20); // median of 10, 20, 30
}

#[tokio::test]
async fn swap_eta_without_a_price_fills_nothing() {
    // No market for the pair at all.
    let h = swap_server(
        &registered(),
        None,
        buyers(3_000_000),
        SettlementStats::new(),
    )
    .await;
    let v = swap_get(
        &h,
        &a_for_b("offered_amount=1000000&requested_amount=1990000"),
    )
    .await;
    assert!(v["priceBand"].is_null());
    assert_eq!(v["fillStatus"], "none");
    assert_eq!(v["reason"], "no_market");
    assert!(v["marketPrice"].is_null());
    assert!(v["maxOfferedAmount"].is_null());

    // A market whose quote is at least the TTL old fails closed.
    let h = swap_server_at(
        false,
        &registered(),
        Some("2"),
        buyers(3_000_000),
        SettlementStats::new(),
    )
    .await;
    let v = swap_get(
        &h,
        &a_for_b("offered_amount=1000000&requested_amount=1990000"),
    )
    .await;
    assert_eq!(v["reason"], "no_price");
    assert!(v["marketPrice"].is_null());
}

#[tokio::test]
async fn v2_answers_carry_every_documented_key() {
    // A missing key also reads as null, so compare the key sets themselves.
    fn keys(v: &Value) -> Vec<&str> {
        let mut keys: Vec<_> = v.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort_unstable();
        keys
    }
    let mut swap_keys = vec![
        "offeredFaucet",
        "requestedFaucet",
        "offeredAmount",
        "requestedAmount",
        "priceBand",
        "fillStatus",
        "reason",
        "fillableOfferedAmount",
        "fillableRequestedAmount",
        "maxOfferedAmount",
        "expectedRequestedAmount",
        "feePpm",
        "feeAmount",
        "marketPrice",
        "expectedPrice",
        "fillPrice",
        "settlementsRunning",
        "estimatedSeconds",
        "median24hSeconds",
    ];
    swap_keys.sort_unstable();
    // `min_fill_step=0` is PSWAP's "no step", not a bad amount.
    let order = a_for_b("offered_amount=1000000&requested_amount=1990000&min_fill_step=0");
    for market in [Some("2"), None] {
        let h = swap_server(&registered(), market, buyers(3_000_000), running()).await;
        let v = swap_get(&h, &order).await;
        assert_eq!(keys(&v), swap_keys, "{v}");
        if market.is_none() {
            for key in [
                "expectedRequestedAmount",
                "feeAmount",
                "expectedPrice",
                "fillPrice",
            ] {
                assert!(v[key].is_null(), "{key}: {v}");
            }
        }
    }

    let h = swap_server(
        &registered(),
        Some("2"),
        SwapBookSnapshot::default(),
        running(),
    )
    .await;
    let v: Value = h.server.get(&pair_url(faucet_a(), faucet_b())).await.json();
    let mut pair_keys = vec![
        "offeredFaucet",
        "requestedFaucet",
        "marketPrice",
        "expectedPrice",
        "fillPrice",
        "feePpm",
        "offeredDecimals",
        "requestedDecimals",
        "asOf",
    ];
    pair_keys.sort_unstable();
    assert_eq!(keys(&v), pair_keys, "{v}");
}

#[tokio::test]
async fn swap_eta_reads_the_pair_in_either_direction() {
    // The pair is configured as A/B at 2 B per A; an order offering B for A
    // sees the reciprocal and takes the buyer's side. Sellers of A asking
    // 1.9 B per A fill it.
    let sellers = book(faucet_a(), faucet_b(), 1_900_000, 1_000_000, 1_000_000);
    let h = swap_server(&registered(), Some("2"), sellers, SettlementStats::new()).await;
    let query = format!(
        "offered_faucet={}&requested_faucet={}&offered_amount=2000000&requested_amount=999000",
        faucet_b().to_hex(),
        faucet_a().to_hex()
    );
    let v = swap_get(&h, &query).await;
    assert_eq!(v["marketPrice"], "0.5");
    assert_eq!(v["priceBand"], "at_market");
    assert_eq!(v["fillStatus"], "full");
}

#[tokio::test]
async fn swap_eta_responses_are_not_cached() {
    // Both versions must override the router-level `max-age` cache layer with
    // `no-store`, since their fields come from independently-updated snapshots.
    let h = swap_server(
        &registered(),
        Some("2"),
        SwapBookSnapshot::default(),
        SettlementStats::new(),
    )
    .await;
    for version in ["v1", "v2"] {
        let url = format!(
            "/{version}/swap-eta?{}",
            a_for_b("offered_amount=100&requested_amount=200")
        );
        let r = h.server.get(&url).await;
        let cache = r.headers().get("cache-control").cloned();
        assert_eq!(
            cache
                .expect("cache-control header present")
                .to_str()
                .unwrap(),
            "no-store",
            "{version} swap-eta must not inherit the router's max-age",
        );
    }
}

#[tokio::test]
async fn swap_eta_bad_input() {
    let h = swap_server(
        &registered(),
        Some("2"),
        SwapBookSnapshot::default(),
        SettlementStats::new(),
    )
    .await;
    // a zero or missing amount, or a malformed min fill step → 400
    for query in [
        "offered_amount=0&requested_amount=200",
        "offered_amount=100&requested_amount=200&min_fill_step=x",
        "offered_amount=100",
        "requested_amount=200",
        "min_fill_step=5",
    ] {
        assert_eq!(
            swap_status(&h, &a_for_b(query)).await,
            StatusCode::BAD_REQUEST,
            "{query}"
        );
    }
    // same faucet → 400
    let same = format!(
        "offered_faucet={0}&requested_faucet={0}&offered_amount=1&requested_amount=1",
        faucet_a().to_hex()
    );
    assert_eq!(swap_status(&h, &same).await, StatusCode::BAD_REQUEST);
    // bad hex → 400
    let bad = "offered_faucet=nothex&offered_amount=1&requested_faucet=nothex2&requested_amount=1";
    assert_eq!(swap_status(&h, bad).await, StatusCode::BAD_REQUEST);
    // unknown (well-formed) faucet → 404
    let unknown = format!(
        "offered_faucet={}&requested_faucet={}&offered_amount=100&requested_amount=200",
        faucet_unregistered().to_hex(),
        faucet_b().to_hex()
    );
    assert_eq!(swap_status(&h, &unknown).await, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_reversed_binance_listing_prices_and_quotes_the_same() {
    // Binance lists the pair the other way round (its base is B): the
    // stream carries 0.5, and both endpoints still see 2 B per A.
    let pairs = [(faucet_a(), faucet_b(), "2", received(true))];
    let decimals = [(faucet_a(), 0), (faucet_b(), 0)];
    let snapshot = PriceSnapshot::for_tests_reversed(&pairs, &decimals, TTL);
    let registered: Vec<_> = registered()
        .iter()
        .map(|(id, dec)| (*id, *dec, None))
        .collect();
    let h = serve(&registered, snapshot, buyers(3_000_000), running()).await;
    let v: Value = h.server.get(&pair_url(faucet_a(), faucet_b())).await.json();
    assert_eq!(v["marketPrice"], "2");
    assert_eq!(v["fillPrice"], "1.998");
    let v = swap_get(
        &h,
        &a_for_b("offered_amount=1000000&requested_amount=1990000"),
    )
    .await;
    assert_eq!(v["priceBand"], "at_market");
    assert_eq!(v["fillStatus"], "full");
    assert_eq!(v["maxOfferedAmount"], "1500000");
}

// ── pair-price ────────────────────────────────────────────────────────────

/// `/v2/pair-price` for an order offering `offered` for `requested`.
fn pair_url(offered: AccountId, requested: AccountId) -> String {
    format!(
        "/v2/pair-price?offered_faucet={}&requested_faucet={}",
        offered.to_hex(),
        requested.to_hex()
    )
}

#[tokio::test]
async fn pairs_wait_for_the_binance_market_check() {
    // Before the feed confirms the markets the snapshot has none: the list is
    // not yet true, so it is neither served nor cached.
    let h = harness(&[(eth(), Some(18), Some("ETH"))], &[], true).await;
    let r = h.server.get("/v2/pairs").await;
    assert_eq!(r.status_code(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r.json::<Value>()["error"], "not_ready");
}

#[tokio::test]
async fn livez_always_answers_and_is_never_cached() {
    let h = harness(&[(eth(), Some(18), Some("ETH"))], &[], true).await;
    let r = h.server.get("/livez").await;
    assert_eq!(r.status_code(), StatusCode::OK);
    assert_eq!(r.text(), "ok");
    assert_eq!(r.headers().get("cache-control").unwrap(), "no-store");
}

#[tokio::test]
async fn readyz_waits_for_the_binance_market_check() {
    // Same rule as /v2/pairs: not ready until the feed confirms the markets.
    let h = harness(&[(eth(), Some(18), Some("ETH"))], &[], true).await;
    let r = h.server.get("/readyz").await;
    assert_eq!(r.status_code(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r.json::<Value>()["error"], "not_ready");
    assert_eq!(r.headers().get("cache-control").unwrap(), "no-store");
    assert_eq!(r.headers().get("retry-after").unwrap(), "1");

    let confirmed = PriceSnapshot::for_tests(&[(eth(), usdt(), "2", received(true))], &[], TTL);
    let h = serve(
        &[(eth(), Some(18), Some("ETH"))],
        confirmed,
        SwapBookSnapshot::default(),
        SettlementStats::new(),
    )
    .await;
    let r = h.server.get("/readyz").await;
    assert_eq!(r.status_code(), StatusCode::OK);
    assert_eq!(r.text(), "ready");
}

#[tokio::test]
async fn pairs_list_each_token_once_and_every_clearing_pair() {
    // USDT is in both pairs but listed once. BTC without on-chain metadata
    // (which startup would refuse) pins null over a missing key.
    let confirmed = PriceSnapshot::for_tests(&[(eth(), usdt(), "2", received(true))], &[], TTL);
    let h = serve(
        &[
            (eth(), Some(18), Some("ETH")),
            (usdt(), Some(6), Some("USDT")),
            (btc(), None, None),
        ],
        confirmed,
        SwapBookSnapshot::default(),
        SettlementStats::new(),
    )
    .await;
    let r = h.server.get("/v2/pairs").await;
    assert_eq!(r.status_code(), StatusCode::OK);
    assert_eq!(
        r.headers().get("cache-control").unwrap(),
        "public, max-age=300",
        "the list only changes with a restart"
    );
    let token = |id: AccountId, ticker: Value, decimals: Value, binance: &str| {
        json!({
            "faucetId": id.to_hex(),
            "ticker": ticker,
            "decimals": decimals,
            "binanceAsset": binance,
        })
    };
    assert_eq!(
        r.json::<Value>(),
        json!({
            "tokens": [
                token(eth(), json!("ETH"), json!(18), "ETH"),
                token(usdt(), json!("USDT"), json!(6), "USDT"),
                token(btc(), Value::Null, Value::Null, "BTC"),
            ],
            "pairs": [
                {
                    "name": "ETH-USDT",
                    "binanceSymbol": "ETHUSDT",
                    "faucetIds": [eth().to_hex(), usdt().to_hex()],
                },
                {
                    "name": "BTC-USDT",
                    "binanceSymbol": "BTCUSDT",
                    "faucetIds": [btc().to_hex(), usdt().to_hex()],
                },
            ],
        })
    );
}

#[tokio::test]
async fn pair_price_gives_each_side_its_fill_price() {
    let h = swap_server(
        &registered(),
        Some("2"),
        SwapBookSnapshot::default(),
        SettlementStats::new(),
    )
    .await;
    // Selling A: 2 B per A less the 0.1% fee.
    let v: Value = h.server.get(&pair_url(faucet_a(), faucet_b())).await.json();
    assert_eq!(v["marketPrice"], "2");
    assert_eq!(v["fillPrice"], "1.998");
    assert_eq!(v["feePpm"], 1_000);
    // The market's own decimals (0 in these fixtures), not the registered tokens'.
    assert_eq!(v["offeredDecimals"], 0);
    assert_eq!(v["requestedDecimals"], 0);
    assert!((v["asOf"].as_i64().unwrap() - now()).abs() <= 5, "{v}");
    // Buying A with B: 0.5 A per B divided by 1.001.
    let v: Value = h.server.get(&pair_url(faucet_b(), faucet_a())).await.json();
    assert_eq!(v["marketPrice"], "0.5");
    assert!(
        v["fillPrice"].as_str().unwrap().starts_with("0.4995004995"),
        "{v}"
    );
}

#[tokio::test]
async fn pair_price_fails_closed_without_a_fresh_price() {
    async fn error(h: &Harness, url: String) -> (StatusCode, Value) {
        let r = h.server.get(&url).await;
        (r.status_code(), r.json::<Value>()["error"].clone())
    }
    let h = swap_server(
        &registered(),
        None,
        SwapBookSnapshot::default(),
        SettlementStats::new(),
    )
    .await;
    assert_eq!(
        error(&h, pair_url(faucet_a(), faucet_b())).await,
        (StatusCode::SERVICE_UNAVAILABLE, Value::from("no_market"))
    );
    assert_eq!(
        error(&h, pair_url(faucet_unregistered(), faucet_b()))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        error(&h, pair_url(faucet_a(), faucet_a())).await.0,
        StatusCode::BAD_REQUEST
    );
    let h = swap_server_at(
        false,
        &registered(),
        Some("2"),
        SwapBookSnapshot::default(),
        SettlementStats::new(),
    )
    .await;
    assert_eq!(
        error(&h, pair_url(faucet_a(), faucet_b())).await,
        (StatusCode::SERVICE_UNAVAILABLE, Value::from("no_price"))
    );
}

fn faucet_unregistered() -> AccountId {
    use miden_protocol::testing::account_id::ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_2;
    AccountId::try_from(ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_2).unwrap()
}

// ── v1 swap-eta (frozen) ──────────────────────────────────────────────────
// The frozen endpoint must keep answering as it always has.

/// Query string for the v1 swap-eta endpoint.
fn v1_url(off: AccountId, off_amt: u64, req: AccountId, req_amt: u64) -> String {
    format!(
        "/v1/swap-eta?offered_faucet={}&offered_amount={}&requested_faucet={}&requested_amount={}",
        off.to_hex(),
        off_amt,
        req.to_hex(),
        req_amt,
    )
}

#[tokio::test]
async fn v1_swap_eta_has_liquidity_crosses_with_eta() {
    // Opposite book (offer B, request A) top level: 300 B for 100 A, depth 300.
    let snap = book(faucet_b(), faucet_a(), 100, 300, 300);
    // User: offer 100 A, want 200 B at a market of 2 B per A → not off-market.
    let h = swap_server(&registered(), Some("2"), snap, SettlementStats::new()).await;
    let v: Value = h
        .server
        .get(&v1_url(faucet_a(), 100, faucet_b(), 200))
        .await
        .json();
    assert!(v["canFill"].as_bool().unwrap());
    assert_eq!(v["estimatedSeconds"].as_u64().unwrap(), 14);
    assert_eq!(v["offMarket"].as_bool().unwrap(), false);
    assert_eq!(v["marketPrice"].as_str().unwrap(), "2");
    assert!(v["median24hSeconds"].is_null());
}

#[tokio::test]
async fn v1_swap_eta_no_cross_not_fillable() {
    // Opposite top gives only 150 B per 100 A → user wanting 200 B doesn't cross.
    let snap = book(faucet_b(), faucet_a(), 100, 150, 1000);
    let h = swap_server(&registered(), None, snap, SettlementStats::new()).await;
    let v: Value = h
        .server
        .get(&v1_url(faucet_a(), 100, faucet_b(), 200))
        .await
        .json();
    assert_eq!(v["canFill"].as_bool().unwrap(), false);
    assert!(v["estimatedSeconds"].is_null());
}

#[tokio::test]
async fn v1_swap_eta_crosses_but_thin_volume() {
    // Crosses on rate but only 50 B available < 200 requested → not fillable,
    // and no threshold (price is fine, depth is the blocker).
    let snap = book(faucet_b(), faucet_a(), 100, 300, 50);
    let h = swap_server(&registered(), None, snap, SettlementStats::new()).await;
    let v: Value = h
        .server
        .get(&v1_url(faucet_a(), 100, faucet_b(), 200))
        .await
        .json();
    assert_eq!(v["canFill"].as_bool().unwrap(), false);
}

#[tokio::test]
async fn v1_swap_eta_empty_book_not_fillable() {
    let h = swap_server(
        &registered(),
        None,
        SwapBookSnapshot::default(),
        SettlementStats::new(),
    )
    .await;
    let v: Value = h
        .server
        .get(&v1_url(faucet_a(), 100, faucet_b(), 200))
        .await
        .json();
    assert_eq!(v["canFill"].as_bool().unwrap(), false);
    assert!(v["median24hSeconds"].is_null());
}

#[tokio::test]
async fn v1_swap_eta_median_present_and_off_market_true() {
    let mut stats = SettlementStats::new();
    for d in [10u64, 30, 20] {
        stats.record((faucet_a(), faucet_b()), now() as u64, d);
    }
    // Greedy order: offer 100 A, request 500 B at 2 B per A → off-market.
    let h = swap_server(&registered(), Some("2"), SwapBookSnapshot::default(), stats).await;
    let v: Value = h
        .server
        .get(&v1_url(faucet_a(), 100, faucet_b(), 500))
        .await
        .json();
    assert_eq!(v["median24hSeconds"].as_u64().unwrap(), 20); // median of 10,20,30
    assert_eq!(v["offMarket"].as_bool().unwrap(), true);
}

#[tokio::test]
async fn v1_swap_eta_stale_market_fails_closed_to_null() {
    // Same greedy order as the off-market test, but the pair's quote is at
    // least the TTL old: the verdict must fail closed to null rather than
    // flag off-market from a dead feed.
    let h = swap_server_at(
        false,
        &registered(),
        Some("2"),
        SwapBookSnapshot::default(),
        SettlementStats::new(),
    )
    .await;
    let v: Value = h
        .server
        .get(&v1_url(faucet_a(), 100, faucet_b(), 500))
        .await
        .json();
    assert!(
        v["offMarket"].is_null(),
        "stale market → offMarket null, not a stale verdict"
    );
    assert!(
        v["marketPrice"].is_null(),
        "stale market → marketPrice null"
    );
}

#[tokio::test]
async fn v1_swap_eta_reads_the_pair_in_either_direction() {
    // The pair is configured as A/B at 2 B per A; an order offering B for A
    // sees the reciprocal, 0.5 A per B.
    let h = swap_server(
        &registered(),
        Some("2"),
        SwapBookSnapshot::default(),
        SettlementStats::new(),
    )
    .await;
    let v: Value = h
        .server
        .get(&v1_url(faucet_b(), 200, faucet_a(), 100))
        .await
        .json();
    assert_eq!(v["marketPrice"].as_str().unwrap(), "0.5");
    assert!(!v["offMarket"].as_bool().unwrap());
}

#[tokio::test]
async fn v1_swap_eta_bad_input() {
    let h = swap_server(
        &registered(),
        None,
        SwapBookSnapshot::default(),
        SettlementStats::new(),
    )
    .await;
    // zero amount → 400
    let r0 = h.server.get(&v1_url(faucet_a(), 0, faucet_b(), 200)).await;
    assert_eq!(r0.status_code(), StatusCode::BAD_REQUEST);
    // same faucet → 400
    let rs = h
        .server
        .get(&v1_url(faucet_a(), 100, faucet_a(), 200))
        .await;
    assert_eq!(rs.status_code(), StatusCode::BAD_REQUEST);
    // bad hex → 400
    let rb = h
        .server
        .get("/v1/swap-eta?offered_faucet=nothex&offered_amount=1&requested_faucet=nothex2&requested_amount=1")
        .await;
    assert_eq!(rb.status_code(), StatusCode::BAD_REQUEST);
    // unknown (well-formed) faucet → 404
    let ru = h
        .server
        .get(&v1_url(faucet_unregistered(), 100, faucet_b(), 200))
        .await;
    assert_eq!(ru.status_code(), StatusCode::NOT_FOUND);
}

// ── Bounded clearing price (ADR 0007) ───────────────────────────────────────

/// The v2 endpoints on the A/B pair at 2 B per A with a band of `band_bps`
/// and a reference size of 10 B (the test tokens have 0 decimals).
async fn banded_server(band_bps: u16, book: SwapBookSnapshot) -> Harness {
    let pairs = [(faucet_a(), faucet_b(), "2", received(true))];
    let rules = PairRules {
        band_bps,
        quote_ttl: None,
        reference_amount: Some(Decimal::from(10)),
    };
    let snapshot =
        PriceSnapshot::for_tests(&pairs, &[], TTL).with_pair_rules(faucet_a(), faucet_b(), rules);
    let registered: Vec<_> = registered()
        .iter()
        .map(|(id, dec)| (*id, *dec, None))
        .collect();
    serve(&registered, snapshot, book, running()).await
}

/// A maker's ask for A at 2.0013 B (+6.5 bps; +16.5 after the 0.1% fee):
/// above the mid, inside a 30 bps band.
fn ask_level() -> BookLevel {
    BookLevel {
        rate: RateKey::new(2_001_300, 1_000_000),
        volume: 1_000_000_000,
    }
}

fn makers_ask() -> SwapBookSnapshot {
    [((faucet_a(), faucet_b()), vec![ask_level()])].into()
}

/// `offered_faucet=B&requested_faucet=A` plus `rest`: an order buying A.
fn b_for_a(rest: &str) -> String {
    format!(
        "offered_faucet={}&requested_faucet={}&{rest}",
        faucet_b().to_hex(),
        faucet_a().to_hex()
    )
}

#[tokio::test]
async fn pair_price_with_a_band_quotes_the_makers_ask() {
    // Buying A (offering B): the reference buy takes the maker's ask, so A
    // costs 2.0033 B after the fee is folded in, 0.4992 A per B.
    let h = banded_server(30, makers_ask()).await;
    let v: Value = h.server.get(&pair_url(faucet_b(), faucet_a())).await.json();
    assert_eq!(v["marketPrice"], "0.5");
    assert_eq!(v["expectedPrice"], "0.499175535901663918");
    assert_eq!(v["fillPrice"], "0.498676859042621296");

    // Selling A, nothing crosses inside the band: the mid, as today.
    let v: Value = h.server.get(&pair_url(faucet_a(), faucet_b())).await.json();
    assert_eq!(v["expectedPrice"], "2");
    assert_eq!(v["fillPrice"], "1.998");
}

#[tokio::test]
async fn pair_price_without_a_band_is_todays_answer() {
    let h = banded_server(0, makers_ask()).await;
    let v: Value = h.server.get(&pair_url(faucet_b(), faucet_a())).await.json();
    assert_eq!(v["marketPrice"], "0.5");
    assert_eq!(v["expectedPrice"], "0.5");
    assert_eq!(v["fillPrice"], "0.4995004995004995");
}

#[tokio::test]
async fn a_dust_level_does_not_move_pair_price() {
    // One unit of A for 2 B sits ahead of the maker's ask; the reference buy
    // of 10 B reaches past it, so the price is still the maker's ask.
    let dust = BookLevel {
        rate: RateKey::new(2, 1),
        volume: 1,
    };
    let book = [((faucet_a(), faucet_b()), vec![dust, ask_level()])].into();
    let h = banded_server(30, book).await;
    let v: Value = h.server.get(&pair_url(faucet_b(), faucet_a())).await.json();
    assert_eq!(v["expectedPrice"], "0.499175535901663918");
}

#[tokio::test]
async fn swap_eta_with_a_band_fills_a_buyer_at_the_makers_ask() {
    // 1,000,000 B for at least 495,000 A: at the mid the maker's ask is out
    // of reach, so nothing fills; with a band the batch clears at the ask.
    let order = b_for_a("offered_amount=1000000&requested_amount=495000");
    let h = banded_server(0, makers_ask()).await;
    let v = swap_get(&h, &order).await;
    assert_eq!(v["priceBand"], "at_market");
    assert_eq!(v["fillStatus"], "none");
    assert_eq!(v["reason"], "liquidity");
    assert_eq!(v["expectedPrice"], "0.5");

    let h = banded_server(30, makers_ask()).await;
    let v = swap_get(&h, &order).await;
    assert_eq!(v["priceBand"], "at_market");
    assert_eq!(v["fillStatus"], "full");
    assert_eq!(v["marketPrice"], "0.5");
    assert_eq!(v["expectedPrice"], "0.499175535901663918");
    assert_eq!(v["fillPrice"], "0.498676859042621296");
    // 1,000,000 B buys 499,175 A at the ask; the fee is 499 of them.
    assert_eq!(v["expectedRequestedAmount"], "498676");
    assert_eq!(v["feeAmount"], "499");
    assert_eq!(v["estimatedSeconds"], 14);
}

#[tokio::test]
async fn swap_eta_judges_the_band_against_the_expected_price() {
    // Sellers outnumber buyers: another seller at -20 bps (after the fee)
    // takes the only bid, at -16.5 bps, which sets the batch price below the
    // mid. A seller at -5 bps is eligible at the mid but not at that price.
    let other_seller = BookLevel {
        rate: RateKey::new(1_994_000, 1_000_000),
        volume: 3_000_000,
    };
    let makers_bid = BookLevel {
        rate: RateKey::new(1_000_000, 1_998_700),
        volume: 2_000_000,
    };
    let book: SwapBookSnapshot = [
        ((faucet_a(), faucet_b()), vec![other_seller]),
        ((faucet_b(), faucet_a()), vec![makers_bid]),
    ]
    .into();
    let order = a_for_b("offered_amount=1000000&requested_amount=1997000");

    // At the mid: at market, but no buyer is eligible there.
    let h = banded_server(0, book.clone()).await;
    let v = swap_get(&h, &order).await;
    assert_eq!(v["priceBand"], "at_market");
    assert_eq!(v["reason"], "liquidity");

    // With a band: judged at the bid's price, the order needs the price to
    // move, so the wallet fetches a fresh price, which is the bid's.
    let h = banded_server(30, book).await;
    let v = swap_get(&h, &order).await;
    assert_eq!(v["priceBand"], "tolerated");
    assert_eq!(v["expectedPrice"], "1.996703296703296703");
    let v: Value = h.server.get(&pair_url(faucet_a(), faucet_b())).await.json();
    assert_eq!(v["expectedPrice"], "1.996703296703296703");
    assert_eq!(v["fillPrice"], "1.994706593406593406");
}

/// The docs' ETH/USDT example: 18 and 6 decimals, Binance listing the pair
/// either way round. The expected price is exact, and an ask built from
/// `fillPrice` with no slippage fills in full at it.
#[tokio::test]
async fn the_expected_price_uses_the_tokens_decimals() {
    let pairs = [(faucet_a(), faucet_b(), "2500", received(true))];
    let decimals = [(faucet_a(), 18), (faucet_b(), 6)];
    let rules = PairRules {
        band_bps: 30,
        quote_ttl: None,
        reference_amount: Some(Decimal::from(10)),
    };
    // A maker sells 5 ETH at 2,501.63 USDT each (+6.5 bps).
    let ask = BookLevel {
        rate: RateKey::new(2_501_630_000, 1_000_000_000_000_000_000),
        volume: 5_000_000_000_000_000_000,
    };
    let book: SwapBookSnapshot = [((faucet_a(), faucet_b()), vec![ask])].into();
    let registered: Vec<_> = registered()
        .iter()
        .map(|(id, dec)| (*id, *dec, None))
        .collect();
    for snapshot in [
        PriceSnapshot::for_tests_with_decimals(&pairs, &decimals, TTL),
        PriceSnapshot::for_tests_reversed(&pairs, &decimals, TTL),
    ] {
        let snapshot = snapshot.with_pair_rules(faucet_a(), faucet_b(), rules);
        let h = serve(&registered, snapshot, book.clone(), running()).await;
        // Buying ETH: 2,504.13 USDT each after the fee, 0.00039934 ETH per USDT.
        let v: Value = h.server.get(&pair_url(faucet_b(), faucet_a())).await.json();
        assert_eq!(v["marketPrice"], "0.0004");
        assert_eq!(v["expectedPrice"], "0.000399339630560874");
        let fill: Decimal = v["fillPrice"].as_str().unwrap().parse().unwrap();
        // 1,000 USDT asking exactly `fill` ETH per USDT.
        let requested = (fill * Decimal::from(1_000_000_000_000_000_000_000u128)).floor();
        let order = b_for_a(&format!(
            "offered_amount=1000000000&requested_amount={requested}"
        ));
        let v = swap_get(&h, &order).await;
        assert_eq!(v["priceBand"], "at_market");
        assert_eq!(v["fillStatus"], "full");
        assert_eq!(v["expectedPrice"], "0.000399339630560874");
        // Selling ETH: no buyer inside the band, so the mid.
        let v: Value = h.server.get(&pair_url(faucet_a(), faucet_b())).await.json();
        assert_eq!(v["expectedPrice"], "2500");
        assert_eq!(v["fillPrice"], "2497.5");
    }
}

/// A walk that fails (here a band of 100%, which config never allows)
/// quotes the mid, as the matcher clears at the mid; it never takes the
/// endpoints down or blames the order.
#[tokio::test]
async fn a_failed_walk_quotes_the_mid() {
    let h = banded_server(10_000, makers_ask()).await;
    let v: Value = h.server.get(&pair_url(faucet_b(), faucet_a())).await.json();
    assert_eq!(v["expectedPrice"], "0.5");
    let v = swap_get(
        &h,
        &b_for_a("offered_amount=1000000&requested_amount=495000"),
    )
    .await;
    assert_eq!(v["expectedPrice"], "0.5");
    assert_eq!(v["reason"], "liquidity");
}

// ── Remembered price + swap-eta long polling ─────────────────────────────────

/// The v2 endpoints on the banded A/B pair, fed by the real book copy:
/// tests send the matcher's changes and move the Binance price.
struct Live {
    server: TestServer,
    /// The matcher's side of the feed, as the matcher uses it.
    matcher: std::sync::Mutex<BookFeed>,
    prices: watch::Sender<Arc<PriceSnapshot>>,
    waiters: Arc<tokio::sync::Semaphore>,
}

fn banded_snapshot(mid: &str) -> PriceSnapshot {
    let rules = PairRules {
        band_bps: 30,
        quote_ttl: None,
        reference_amount: Some(Decimal::from(10)),
    };
    PriceSnapshot::for_tests(&[(faucet_a(), faucet_b(), mid, received(true))], &[], TTL)
        .with_pair_rules(faucet_a(), faucet_b(), rules)
}

async fn live_server(wait_ms: u64, stats: SettlementStats) -> Live {
    let tokens = registered()
        .iter()
        .map(|(id, decimals)| RegisteredTokenRow {
            token_id: id.to_bytes(),
            decimals: decimals.map(i32::from),
            ticker: None,
        })
        .collect();
    let mut config = cfg();
    config.swap_eta_wait_ms = wait_ms;
    let (prices_tx, prices) = watch::channel(Arc::new(banded_snapshot("2")));
    let (book_tx, book_rx) = watch::channel(Arc::new(QuoteBook::default()));
    let (remembered_tx, remembered_rx) = watch::channel(Arc::new(RememberedPrices::new()));
    let (_stats_tx, stats_rx) = watch::channel(Arc::new(stats));
    let (depth, depth_rx) = tokio::sync::mpsc::unbounded_channel();
    // The quote feed thread's round loop, with nothing to send to.
    let feed = crate::quote_feed::source::FeedState::new(
        prices.borrow().clone(),
        stats_rx.borrow().clone(),
    );
    tokio::spawn(crate::quote_feed::source::run_rounds(
        crate::quote_feed::source::Inputs {
            batches: depth_rx,
            prices: prices.clone(),
            stats: stats_rx.clone(),
            fee_ppm: terms().clearing_fee_ppm,
        },
        Arc::new(std::sync::Mutex::new(feed)),
        crate::quote_feed::source::Outputs {
            book: book_tx,
            remembered: remembered_tx,
        },
        watch::channel(0).0,
        tokio_util::sync::CancellationToken::new(),
    ));
    let state = PriceApiState::new(
        &config,
        &terms(),
        QuoteInputs {
            prices,
            book: book_rx,
            remembered: remembered_rx,
            stats: stats_rx,
        },
        tokens,
        &markets(),
    );
    let waiters = Arc::clone(&state.waiters);
    Live {
        server: TestServer::new(build_app(state, &config)),
        matcher: std::sync::Mutex::new(BookFeed::new(depth)),
        prices: prices_tx,
        waiters,
    }
}

/// A resting order on the A/B pair at `rate` (a ratio) offering `volume`,
/// as the matcher's feed carries it: its own amounts in that ratio.
fn entry(seed: u64, rate: RateKey, volume: u64) -> BookEntry {
    BookEntry {
        id: miden_protocol::note::NoteId::try_from_hex(&format!("0x{seed:064x}")).unwrap(),
        pair: (faucet_a(), faucet_b()),
        rate: RateKey::new(rate.requested * volume / rate.offered, volume),
        priority: seed,
        min_fill_step: 0,
    }
}

fn ask_entry() -> BookEntry {
    let level = ask_level();
    entry(1, level.rate, level.volume)
}

fn ask_added() -> OrderState {
    OrderState::Live(ask_entry())
}

fn ask_removed() -> OrderState {
    OrderState::Gone(ask_entry().id)
}

impl Live {
    /// Send what the matcher would for `state`, without waiting.
    fn send(&self, state: OrderState) {
        let mut feed = self.matcher.lock().unwrap();
        match state {
            OrderState::Live(entry) => feed.live_entry(entry),
            OrderState::Gone(id) => feed.gone(id),
        }
        feed.flush();
    }

    /// Send a matcher change and let the mirror publish it (it republishes
    /// at most every 250 ms).
    async fn change(&self, state: OrderState) {
        self.send(state);
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    /// The maker's ask was in the book and has just left it.
    async fn gap(&self) {
        self.change(ask_added()).await;
        self.change(ask_removed()).await;
    }

    async fn buyer_price(&self) -> Value {
        let v: Value = self
            .server
            .get(&pair_url(faucet_b(), faucet_a()))
            .await
            .json();
        v["expectedPrice"].clone()
    }
}

/// The maker's ask price as pair-price shows it (see
/// `pair_price_with_a_band_quotes_the_makers_ask`).
const ASK_PRICE: &str = "0.499175535901663918";

/// 1,000,000 B for at least 495,000 A: fills in full at the maker's ask.
fn buy_order(wait: &str) -> String {
    format!(
        "/v2/swap-eta?{}{wait}",
        b_for_a("offered_amount=1000000&requested_amount=495000")
    )
}

#[tokio::test(start_paused = true)]
async fn pair_price_remembers_the_makers_price_while_the_book_is_empty() {
    let h = live_server(5000, running()).await;
    // No liquidity has been seen yet: the mid, as today.
    assert_eq!(h.buyer_price().await, "0.5");
    h.change(ask_added()).await;
    assert_eq!(h.buyer_price().await, ASK_PRICE);
    h.change(ask_removed()).await;
    // The book is empty: the remembered ask, not the mid.
    assert_eq!(h.buyer_price().await, ASK_PRICE);
    tokio::time::sleep(Duration::from_millis(9_500)).await;
    assert_eq!(h.buyer_price().await, ASK_PRICE);
    // 10 s after the book went empty it is forgotten.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(h.buyer_price().await, "0.5");
    // Selling A: nothing crossed either way, so there was nothing to remember.
    let v: Value = h.server.get(&pair_url(faucet_a(), faucet_b())).await.json();
    assert_eq!(v["expectedPrice"], "2");
}

#[tokio::test(start_paused = true)]
async fn the_remembered_price_follows_the_clearing_when_binance_moves() {
    let h = live_server(5000, running()).await;
    h.gap().await;
    // The mid rises above the ask: the clearing would take the mid.
    h.prices.send_replace(Arc::new(banded_snapshot("2.01")));
    assert_eq!(h.buyer_price().await, "0.497512437810945274");
    // The mid falls so far that the ask is above the band: the mid.
    h.prices.send_replace(Arc::new(banded_snapshot("1.99")));
    assert_eq!(h.buyer_price().await, "0.502512562814070352");
    // Back inside: the ask again.
    h.prices.send_replace(Arc::new(banded_snapshot("2")));
    assert_eq!(h.buyer_price().await, ASK_PRICE);
}

#[tokio::test(start_paused = true)]
async fn a_new_order_replaces_the_remembered_price() {
    let h = live_server(5000, running()).await;
    h.gap().await;
    // A dearer ask arrives: the live book is priced, not the memory.
    let dearer = entry(2, RateKey::new(2_002_000, 1_000_000), 1_000_000_000);
    h.change(OrderState::Live(dearer)).await;
    let live = h.buyer_price().await;
    assert_ne!(live, ASK_PRICE);
    assert_ne!(live, "0.5");
}

#[tokio::test(start_paused = true)]
async fn swap_eta_waits_for_the_book_and_answers_full_on_its_change() {
    let h = live_server(5000, running()).await;
    h.gap().await;
    let request = h.server.get(&buy_order("")).into_future();
    tokio::pin!(request);
    tokio::select! {
        biased;
        _ = &mut request => panic!("liquidity was just in the book: it must wait"),
        _ = tokio::time::sleep(Duration::from_millis(1_300)) => {}
    }
    let start = tokio::time::Instant::now();
    h.send(ask_added());
    let v: Value = request.await.json();
    assert_eq!(v["fillStatus"], "full");
    assert_eq!(v["expectedPrice"], ASK_PRICE);
    // On the book change itself, not on a timer.
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn swap_eta_answers_the_latest_verdict_at_its_deadline() {
    let h = live_server(5000, running()).await;
    h.gap().await;
    let start = tokio::time::Instant::now();
    let response = h.server.get(&buy_order("")).await;
    response.assert_status_ok();
    let v: Value = response.json();
    assert_eq!(start.elapsed(), Duration::from_secs(5));
    assert_eq!(v["priceBand"], "at_market");
    assert_eq!(v["fillStatus"], "none");
    assert_eq!(v["reason"], "liquidity");
    // Judged on the live book only: the mid while it is empty (pair-price
    // alone uses the remembered price).
    assert_eq!(v["expectedPrice"], "0.5");
    assert_eq!(h.buyer_price().await, ASK_PRICE);
}

#[tokio::test(start_paused = true)]
async fn swap_eta_wait_ms_chooses_the_wait_up_to_the_configured_one() {
    let h = live_server(5000, running()).await;
    h.gap().await;
    let start = tokio::time::Instant::now();
    h.server
        .get(&buy_order("&wait_ms=0"))
        .await
        .assert_status_ok();
    assert_eq!(start.elapsed(), Duration::ZERO);
    let start = tokio::time::Instant::now();
    h.server
        .get(&buy_order("&wait_ms=1200"))
        .await
        .assert_status_ok();
    assert_eq!(start.elapsed(), Duration::from_millis(1_200));
    // Longer than the solver allows: its own wait.
    h.gap().await;
    let start = tokio::time::Instant::now();
    h.server
        .get(&buy_order("&wait_ms=60000"))
        .await
        .assert_status_ok();
    assert_eq!(start.elapsed(), Duration::from_secs(5));
    let response = h.server.get(&buy_order("&wait_ms=soon")).await;
    response.assert_status(StatusCode::BAD_REQUEST);
}

/// No memory needed: an at-market shortfall waits for any maker, even on a
/// pair whose book has been empty all along; anything else answers at once.
#[tokio::test(start_paused = true)]
async fn swap_eta_waits_only_for_a_liquidity_shortfall() {
    // Nothing was ever in the book: it still waits, for any maker.
    let h = live_server(5000, running()).await;
    let start = tokio::time::Instant::now();
    let v: Value = h.server.get(&buy_order("")).await.json();
    assert_eq!(v["fillStatus"], "none");
    assert_eq!(start.elapsed(), Duration::from_secs(5));

    // Fills in full already.
    let h = live_server(5000, running()).await;
    h.change(ask_added()).await;
    let start = tokio::time::Instant::now();
    let v: Value = h.server.get(&buy_order("")).await.json();
    assert_eq!(v["fillStatus"], "full");
    assert_eq!(start.elapsed(), Duration::ZERO);

    // Off market: 1,000,000 B for 600,000 A is far below any price.
    let off = format!(
        "/v2/swap-eta?{}",
        b_for_a("offered_amount=1000000&requested_amount=600000")
    );
    let start = tokio::time::Instant::now();
    let v: Value = h.server.get(&off).await.json();
    assert_eq!(v["priceBand"], "off_market");
    assert_eq!(start.elapsed(), Duration::ZERO);

    // Waiting off in the config.
    let h = live_server(0, running()).await;
    let start = tokio::time::Instant::now();
    h.server.get(&buy_order("")).await.assert_status_ok();
    assert_eq!(start.elapsed(), Duration::ZERO);

    // Settlements paused.
    let h = live_server(5000, SettlementStats::new()).await;
    let start = tokio::time::Instant::now();
    let v: Value = h.server.get(&buy_order("")).await.json();
    assert_eq!(v["settlementsRunning"], false);
    assert_eq!(start.elapsed(), Duration::ZERO);

    // Every waiting place taken: today's immediate answer, never a 503.
    let h = live_server(5000, running()).await;
    let _taken = Arc::clone(&h.waiters)
        .acquire_many_owned(super::MAX_WAITERS as u32)
        .await
        .unwrap();
    let start = tokio::time::Instant::now();
    h.server.get(&buy_order("")).await.assert_status_ok();
    assert_eq!(start.elapsed(), Duration::ZERO);
}

/// No assumption that the maker returns at its old price: the re-check on
/// the book change judges whoever is really back, at their price.
#[tokio::test(start_paused = true)]
async fn a_waiting_order_is_judged_at_the_price_the_makers_return_at() {
    let h = live_server(5000, running()).await;
    h.gap().await;
    // A different, dearer maker comes back: still inside the band, but
    // above what 1,000,000 B for 498,800 A pays (about 2.0028 with the fee).
    let order = format!(
        "/v2/swap-eta?{}",
        b_for_a("offered_amount=1000000&requested_amount=498800")
    );
    let request = h.server.get(&order).into_future();
    tokio::pin!(request);
    tokio::select! {
        biased;
        _ = &mut request => panic!("an at-market shortfall waits"),
        _ = tokio::time::sleep(Duration::from_millis(800)) => {}
    }
    let start = tokio::time::Instant::now();
    h.send(OrderState::Live(entry(
        3,
        RateKey::new(2_003_000, 1_000_000),
        1_000_000_000,
    )));
    let v: Value = request.await.json();
    // Judged at the new maker's price: no longer at market, so it answers
    // on that change instead of waiting on.
    assert_eq!(v["priceBand"], "tolerated");
    assert_eq!(start.elapsed(), Duration::ZERO);
}

/// An order priced between the mid and the makers' price, after the fee,
/// is judged at the makers' price while they are in the book: inside the
/// off-market tolerance it is `tolerated` (reason `liquidity`) at once.
#[tokio::test(start_paused = true)]
async fn an_order_inside_the_spread_is_judged_at_the_makers_price() {
    // 1,000,000 B for at least 498,800 A: about 2.0028 B per A after the
    // fee; the mid is 2, the maker's ask about 2.0033 with the fee.
    let query = b_for_a("offered_amount=1000000&requested_amount=498800");
    let order = format!("/v2/swap-eta?{query}");
    // Without a band (judged at the mid) the same order is at market.
    let h = banded_server(0, makers_ask()).await;
    assert_eq!(swap_get(&h, &query).await["priceBand"], "at_market");

    let h = live_server(5000, running()).await;
    h.change(ask_added()).await;
    let start = tokio::time::Instant::now();
    let v: Value = h.server.get(&order).await.json();
    assert_eq!(v["priceBand"], "tolerated");
    assert_eq!(v["fillStatus"], "none");
    assert_eq!(v["reason"], "liquidity");
    assert_eq!(v["expectedPrice"], ASK_PRICE);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

/// The makers were there but unseen when the clock started (no price for a
/// moment); a book change that removes them restarts it: the gap gets its
/// full 10 s even with no remembered price at all before it.
#[tokio::test(start_paused = true)]
async fn the_clock_starts_when_the_makers_leave() {
    let h = live_server(5000, running()).await;
    // The ask arrives while the pair has no price: nothing remembered.
    h.prices.send_replace(Arc::new(PriceSnapshot::default()));
    h.change(ask_added()).await;
    h.prices.send_replace(Arc::new(banded_snapshot("2")));
    tokio::time::sleep(Duration::from_secs(30)).await;
    // It leaves: the book before this change still had it.
    h.change(ask_removed()).await;
    assert_eq!(h.buyer_price().await, ASK_PRICE);
    tokio::time::sleep(Duration::from_millis(9_500)).await;
    assert_eq!(h.buyer_price().await, ASK_PRICE);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(h.buyer_price().await, "0.5");
}

#[tokio::test(start_paused = true)]
async fn a_waiting_request_answers_when_the_mirror_stops() {
    let live = live_server(5000, running()).await;
    live.change(ask_added()).await;
    live.change(ask_removed()).await;
    let Live {
        server, matcher, ..
    } = live;
    let request = server.get(&buy_order("")).into_future();
    tokio::pin!(request);
    tokio::select! {
        biased;
        _ = &mut request => panic!("must wait"),
        _ = tokio::time::sleep(Duration::from_millis(500)) => {}
    }
    // Shutdown: the matcher drops its sender, the mirror ends.
    let start = tokio::time::Instant::now();
    drop(matcher);
    request.await.assert_status_ok();
    assert!(start.elapsed() < Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn other_routes_answer_while_requests_wait() {
    let h = live_server(5000, running()).await;
    h.gap().await;
    let request = h.server.get(&buy_order("")).into_future();
    tokio::pin!(request);
    tokio::select! {
        biased;
        _ = &mut request => panic!("must wait"),
        _ = tokio::time::sleep(Duration::from_millis(500)) => {}
    }
    let start = tokio::time::Instant::now();
    h.server
        .get(&pair_url(faucet_b(), faucet_a()))
        .await
        .assert_status_ok();
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_memory_the_mirror_cannot_confirm_expires() {
    // The book empties while the pair has no Binance price: the makers'
    // price cannot be confirmed, so its clock starts all the same.
    let key = (faucet_b(), faucet_a());
    let mut remembered = RememberedPrices::new();
    remembered.insert(
        key,
        crate::swap_eta::Remembered {
            limit: crate::clearing::BatchPrice::from_ratio(2_001, 1_000).unwrap(),
            empty_since: None,
        },
    );
    let touched = [(faucet_a(), faucet_b())].into_iter().collect();
    let book = SwapBookSnapshot::default();
    let no_prices = PriceSnapshot::default();
    let start = tokio::time::Instant::now();
    super::remember_prices(
        &mut remembered,
        &book,
        &book,
        &no_prices,
        0,
        &touched,
        start,
    );
    assert_eq!(remembered[&key].empty_since, Some(start));
    let later = start + Duration::from_secs(11);
    super::remember_prices(
        &mut remembered,
        &book,
        &book,
        &no_prices,
        0,
        &touched,
        later,
    );
    assert!(!remembered.contains_key(&key));
}

/// The clock starts on a book change while the pair has no usable price;
/// the price recovers and the maker's ask keeps resting, untouched, for
/// 11 s; then the ask leaves (a real gap). The gap must still get the ask.
#[tokio::test(start_paused = true)]
async fn a_resting_ask_restarts_a_clock_started_while_unpriced() {
    let h = live_server(5000, running()).await;
    h.change(ask_added()).await;
    assert_eq!(h.buyer_price().await, ASK_PRICE);
    // No usable price, and some other order on the pair changes meanwhile.
    h.prices.send_replace(Arc::new(PriceSnapshot::default()));
    let far_ask = entry(4, RateKey::new(3_000_000, 1_000_000), 1_000_000);
    h.change(OrderState::Live(far_ask)).await;
    h.prices.send_replace(Arc::new(banded_snapshot("2")));
    assert_eq!(h.buyer_price().await, ASK_PRICE);
    tokio::time::sleep(Duration::from_secs(11)).await;
    assert_eq!(h.buyer_price().await, ASK_PRICE);
    // The real gap: the maker re-quotes.
    h.change(ask_removed()).await;
    assert_eq!(h.buyer_price().await, ASK_PRICE);
}

// ── The connection loop, on a real socket ────────────────────────────────────

mod connections {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpSocket, TcpStream};
    use tokio_util::sync::CancellationToken;

    use super::super::{
        cap_for_open_file_limit, connection_counts, serve as serve_connections, ConnectionLimits,
        FD_RESERVE,
    };
    use super::*;

    /// A running connection loop and its address; `stop` ends it.
    struct Running {
        addr: std::net::SocketAddr,
        cancel: CancellationToken,
        done: tokio::task::JoinHandle<()>,
    }

    impl Running {
        async fn stop(self) {
            self.cancel.cancel();
            tokio::time::timeout(Duration::from_secs(10), self.done)
                .await
                .expect("the loop stops within its grace period")
                .unwrap();
        }
    }

    const LONG: Duration = Duration::from_secs(30);

    async fn start(
        max_connections: usize,
        header_timeout: Duration,
        write_stall_timeout: Duration,
    ) -> Running {
        let app = app(
            &[],
            PriceSnapshot::default(),
            SwapBookSnapshot::default(),
            SettlementStats::new(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        let limits = ConnectionLimits {
            max_connections,
            header_timeout,
            write_stall_timeout,
        };
        let done = tokio::spawn(serve_connections(listener, app, limits, cancel.clone()));
        Running { addr, cancel, done }
    }

    /// Send `request`, then read one whole response (headers and the body
    /// its `content-length` gives), or what arrives before the peer closes or
    /// `wait` passes.
    async fn exchange(stream: &mut TcpStream, request: &[u8], wait: Duration) -> Vec<u8> {
        stream.write_all(request).await.unwrap();
        let mut out = Vec::new();
        let mut chunk = [0u8; 4096];
        let _ = tokio::time::timeout(wait, async {
            while !whole_response(&out) {
                match stream.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => out.extend_from_slice(&chunk[..n]),
                }
            }
        })
        .await;
        out
    }

    fn whole_response(bytes: &[u8]) -> bool {
        let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") else {
            return false;
        };
        let head = String::from_utf8_lossy(&bytes[..end]).to_ascii_lowercase();
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .and_then(|value| value.trim().parse::<usize>().ok())
            .unwrap_or(0);
        bytes.len() >= end + 4 + length
    }

    /// Whether the peer has closed: a read returns end of stream (or a reset).
    async fn closed(stream: &mut TcpStream, wait: Duration) -> bool {
        let mut byte = [0u8; 1];
        matches!(
            tokio::time::timeout(wait, stream.read(&mut byte)).await,
            Ok(Ok(0)) | Ok(Err(_))
        )
    }

    /// Whether a fresh connection gets an answer to `/livez` within `wait`.
    async fn answered(addr: std::net::SocketAddr, wait: Duration) -> bool {
        let Ok(mut stream) = TcpStream::connect(addr).await else {
            return false;
        };
        exchange(&mut stream, LIVEZ, wait)
            .await
            .starts_with(b"HTTP/1.1 200")
    }

    const LIVEZ: &[u8] = b"GET /livez HTTP/1.1\r\nHost: test\r\n\r\n";

    #[tokio::test]
    async fn a_connection_over_the_cap_is_closed_and_counted() {
        let running = start(1, LONG, LONG).await;
        let mut first = TcpStream::connect(running.addr).await.unwrap();
        let answer = exchange(&mut first, LIVEZ, Duration::from_secs(5)).await;
        assert!(
            answer.starts_with(b"HTTP/1.1 200"),
            "{}",
            String::from_utf8_lossy(&answer)
        );
        let refused_before = connection_counts().1;

        // The first connection is kept alive and holds the only slot.
        let mut second = TcpStream::connect(running.addr).await.unwrap();
        assert!(closed(&mut second, Duration::from_secs(5)).await);
        assert!(connection_counts().1 > refused_before);

        // The kept connection still works, and a slot frees once it closes.
        let again = exchange(&mut first, LIVEZ, Duration::from_secs(5)).await;
        assert!(again.starts_with(b"HTTP/1.1 200"));
        drop(first);
        let mut reused = false;
        for _ in 0..50 {
            if answered(running.addr, Duration::from_millis(500)).await {
                reused = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(reused, "the freed slot is reused");
        running.stop().await;
    }

    #[tokio::test]
    async fn http2_is_not_spoken() {
        let running = start(8, LONG, LONG).await;
        let mut stream = TcpStream::connect(running.addr).await.unwrap();
        // HTTP/2 with prior knowledge starts with this preface; an HTTP/2
        // server would answer with a SETTINGS frame.
        let answer = exchange(
            &mut stream,
            b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
            Duration::from_secs(5),
        )
        .await;
        assert!(
            answer.is_empty() || answer.starts_with(b"HTTP/1.1 "),
            "answered {answer:?}"
        );
        running.stop().await;
    }

    #[tokio::test]
    async fn a_client_too_slow_with_its_headers_is_dropped() {
        let running = start(8, Duration::from_secs(1), LONG).await;
        let mut stream = TcpStream::connect(running.addr).await.unwrap();
        stream
            .write_all(b"GET /livez HTTP/1.1\r\nHost: te")
            .await
            .unwrap();
        assert!(closed(&mut stream, Duration::from_secs(5)).await);
        running.stop().await;
    }

    /// hyper starts the header timer whenever a connection waits for its
    /// next request, so an idle kept-alive connection is closed after it
    /// too. A load balancer's idle timeout must stay below it (see
    /// `engine.price_query_header_timeout_ms`).
    #[tokio::test]
    async fn an_idle_kept_alive_connection_is_closed_after_the_header_timeout() {
        let running = start(8, Duration::from_secs(1), LONG).await;
        let mut stream = TcpStream::connect(running.addr).await.unwrap();
        let answer = exchange(&mut stream, LIVEZ, Duration::from_secs(5)).await;
        assert!(answer.starts_with(b"HTTP/1.1 200"));
        // Kept alive at first, closed once idle past the timeout.
        assert!(!closed(&mut stream, Duration::from_millis(300)).await);
        assert!(closed(&mut stream, Duration::from_secs(5)).await);
        running.stop().await;
    }

    /// A client that pipelines requests and never reads the answers blocks
    /// the server's writes; without a write timeout it would hold its slot
    /// forever (the header timer does not run while a response is written).
    #[tokio::test]
    async fn a_client_that_never_reads_loses_its_slot() {
        let running = start(1, LONG, Duration::from_secs(1)).await;
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(1024).unwrap();
        let stalled = socket.connect(running.addr).await.unwrap();
        let (_read_half, mut write_half) = stalled.into_split();
        // Far more answers than the socket buffers hold, never read.
        let writer = tokio::spawn(async move {
            let requests = LIVEZ.repeat(20_000);
            let _ = write_half.write_all(&requests).await;
            write_half
        });
        // The stalled connection holds the only slot until its write times out.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut freed = false;
        for _ in 0..60 {
            if answered(running.addr, Duration::from_millis(500)).await {
                freed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(freed, "the slot of a client that stopped reading is freed");
        writer.abort();
        running.stop().await;
    }

    #[tokio::test]
    async fn shutdown_stops_accepting_and_ends_idle_connections() {
        let running = start(8, LONG, LONG).await;
        let addr = running.addr;
        let mut idle = TcpStream::connect(addr).await.unwrap();
        let answer = exchange(&mut idle, LIVEZ, Duration::from_secs(5)).await;
        assert!(answer.starts_with(b"HTTP/1.1 200"));
        running.stop().await;
        assert!(closed(&mut idle, Duration::from_secs(5)).await);
        assert!(TcpStream::connect(addr).await.is_err());
    }

    /// While a request is still being answered at shutdown, the listener is
    /// already closed: a new connection is refused at once, not left waiting
    /// in the backlog for the drain.
    #[tokio::test]
    async fn new_connections_are_refused_while_shutdown_drains() {
        let running = start(8, LONG, LONG).await;
        let addr = running.addr;
        // A half-sent request keeps its connection busy through the drain.
        let mut busy = TcpStream::connect(addr).await.unwrap();
        busy.write_all(b"GET /livez HTTP/1.1\r\n").await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        running.cancel.cancel();
        let mut refused = false;
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            if TcpStream::connect(addr).await.is_err() {
                refused = true;
                break;
            }
        }
        assert!(refused, "connections are refused during the drain");
        drop(busy);
        tokio::time::timeout(Duration::from_secs(10), running.done)
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn the_cap_leaves_descriptors_for_the_rest_of_the_solver() {
        // Unknown limit: the configured cap stands.
        assert_eq!(cap_for_open_file_limit(1024, None), 1024);
        // Room enough: unchanged.
        assert_eq!(cap_for_open_file_limit(1024, Some(65_536)), 1024);
        // A 1024 soft limit leaves 1024 - FD_RESERVE for the API.
        let room = usize::try_from(1024 - FD_RESERVE).unwrap();
        assert_eq!(cap_for_open_file_limit(1024, Some(1024)), room);
        // Never below one.
        assert_eq!(cap_for_open_file_limit(1024, Some(10)), 1);
    }
}
