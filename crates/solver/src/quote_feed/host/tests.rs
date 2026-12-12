use std::time::Instant;

use miden_protocol::testing::account_id::{
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
};

use super::*;
use crate::book_feed::{BookEntry, BookFeed};
use crate::db::postgres_models::RegisteredTokenRow;
use crate::matching::types::RateKey;
use crate::price::{AssetCode, ClearingMarket, MarketPlan, PairRules, Symbol};
use crate::price_api::AnswerTerms;
use crate::quote_feed::source::{self, Session};
use crate::quote_feed::wire::Context;
use crate::types::TokenId;

const EXAMPLE: &str = include_str!("../../../../../quote-api.toml.example");

#[test]
fn the_example_parses_and_bad_settings_are_refused() {
    let config: HostConfig = toml::from_str(EXAMPLE).unwrap();
    config.validate().unwrap();
    assert_eq!(config.sync().stale, Duration::from_secs(3));
    let check = |change: fn(&mut HostConfig)| {
        let mut config: HostConfig = toml::from_str(EXAMPLE).unwrap();
        change(&mut config);
        config.validate().unwrap_err().to_string()
    };
    assert!(check(|c| c.network.clear()).contains("network"));
    assert!(check(|c| c.feed.stale_ms = 900).contains("feed.stale_ms"));
    assert!(check(|c| c.feed.ready_stale_ms = 2_000).contains("ready_stale_ms"));
    assert!(check(|c| c.feed.silence_ms = 1_500).contains("silence_ms"));
    assert!(check(|c| c.api.max_batch = 401).contains("api.max_batch"));
    assert!(check(|c| c.api.listen = "0.0.0.0".into()).contains("api.listen"));
    assert!(check(|c| c.feed.listen = "nowhere:x".into()).contains("feed.listen"));
    assert!(check(|c| c.metrics.listen = String::new()).contains("metrics.listen"));
    assert!(check(|c| c.feed.silence_ms = 2_000).contains("silence_ms"));
    assert!(check(|c| c.orders.enabled = true).contains("node.endpoint"));
    assert!(check(|c| c.orders.listen = "7072".into()).contains("orders.listen"));
    assert!(check(|c| c.node.timeout_ms = 0).contains("node.timeout_ms"));
    assert!(check(|c| c.node.timeout_ms = 2_001).contains("node.timeout_ms"));
    assert!(check(|c| c.orders.max_connections = 0).contains("orders.max_connections"));
    let misspelled = EXAMPLE.replace("listen = \"0.0.0.0:7070\"", "listn = \"0.0.0.0:7070\"");
    assert!(toml::from_str::<HostConfig>(&misspelled).is_err());
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn tokens() -> (TokenId, TokenId) {
    (
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap(),
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into().unwrap(),
    )
}

fn session() -> Session {
    let (a, b) = tokens();
    let plan = MarketPlan::new(
        [
            (a, AssetCode::parse("AAA").unwrap()),
            (b, AssetCode::parse("BBB").unwrap()),
        ],
        vec![ClearingMarket {
            name: "AAA-BBB".into(),
            base: a,
            quote: b,
            symbol: Symbol::parse("AAABBB").unwrap(),
            rules: PairRules::default(),
        }],
        AssetCode::parse("BBB").unwrap(),
    )
    .unwrap();
    let row = |token: TokenId| RegisteredTokenRow {
        token_id: crate::quote_feed::wire::token_bytes(token),
        decimals: Some(0),
        ticker: None,
    };
    Session {
        network: "testnet".into(),
        owner_epoch: 1,
        nonce: 1,
        build: "test".into(),
        context: Context {
            tokens: vec![row(a), row(b)],
            plan,
            terms: AnswerTerms {
                vs_currency: "bbb".into(),
                precision: "full".into(),
                swap_matching_trigger_ms: 1000,
                swap_sync_ms: 1000,
                swap_proving_ms: 1000,
                swap_block_ms: 1000,
                swap_offmarket_tolerance_bps: 50,
                clearing_fee_ppm: 0,
            },
        },
    }
}

async fn get(url: &str) -> (u16, serde_json::Value) {
    let response = reqwest::get(url).await.unwrap();
    let status = response.status().as_u16();
    let text = response.text().await.unwrap();
    (
        status,
        serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text)),
    )
}

/// The whole host: before the feed, every quote is `not_ready`; once the
/// solver's feed thread has sent a snapshot, it answers from it.
#[tokio::test]
async fn the_host_answers_only_from_a_synced_feed() {
    let (feed, api, metrics) = (free_port(), free_port(), free_port());
    let config: HostConfig = toml::from_str(&format!(
        "network = \"testnet\"\n\
         [feed]\nlisten = \"127.0.0.1:{feed}\"\n\
         [api]\nlisten = \"127.0.0.1:{api}\"\nswap_eta_wait_ms = 0\n\
         [metrics]\nlisten = \"127.0.0.1:{metrics}\"\n"
    ))
    .unwrap();
    let cancel = CancellationToken::new();
    // Stop the host even when an assert fails: run_host joins the API
    // thread, which runs until this is cancelled, so the test would hang.
    let _stop_host = cancel.clone().drop_guard();
    let host = tokio::spawn(run_host(config, cancel.clone()));
    let base = format!("http://127.0.0.1:{api}");
    let mut livez = None;
    for _ in 0..100 {
        if let Ok(response) = reqwest::get(format!("{base}/livez")).await {
            livez = Some(response.status().as_u16());
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(livez, Some(200));
    let (a, b) = tokens();
    let pair_price = format!(
        "{base}/v2/pair-price?offered_faucet={}&requested_faucet={}",
        a.to_hex(),
        b.to_hex()
    );
    for url in [
        format!("{base}/v2/pairs"),
        format!("{base}/readyz"),
        pair_price.clone(),
        format!("{base}/v1/price/{}", a.to_hex()),
    ] {
        let (status, body) = get(&url).await;
        assert_eq!(status, 503, "{url}");
        if !url.ends_with("readyz") {
            assert_eq!(body["error"], "not_ready", "{url}");
        }
    }

    // The solver's feed thread, sending to this host.
    let (batches_tx, batches) = tokio::sync::mpsc::unbounded_channel();
    let mut matcher = BookFeed::new(batches_tx);
    let prices = Arc::new(PriceSnapshot::for_tests(
        &[(a, b, "2", Instant::now())],
        &[],
        Duration::from_secs(60),
    ));
    let (_prices_tx, prices_rx) = watch::channel(prices);
    let (_stats_tx, stats_rx) = watch::channel(Arc::new(SettlementStats::default()));
    let (book, _) = watch::channel(Arc::new(crate::matching::types::QuoteBook::default()));
    let (remembered, _) = watch::channel(Arc::new(RememberedPrices::new()));
    let solver = CancellationToken::new();
    let _stop_solver = solver.clone().drop_guard();
    source::spawn_feed_thread(
        Some(source::Sending {
            endpoints: vec![format!("127.0.0.1:{feed}")],
            session: session(),
        }),
        source::Inputs {
            batches,
            prices: prices_rx,
            stats: stats_rx,
            fee_ppm: 0,
        },
        source::Outputs { book, remembered },
        solver.clone(),
    )
    .unwrap();
    matcher.live_entry(BookEntry {
        id: miden_protocol::note::NoteId::try_from_hex(&format!("0x{:064x}", 1)).unwrap(),
        pair: (b, a),
        rate: RateKey::new(50, 100),
        priority: 1,
        min_fill_step: 0,
    });
    matcher.flush();

    let mut ready = 0;
    for _ in 0..200 {
        ready = get(&format!("{base}/readyz")).await.0;
        if ready == 200 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(ready, 200);
    let (status, pairs) = get(&format!("{base}/v2/pairs")).await;
    assert_eq!(status, 200);
    assert_eq!(pairs["pairs"][0]["name"], "AAA-BBB");
    let (status, price) = get(&pair_price).await;
    assert_eq!(status, 200, "{price}");
    assert_eq!(price["marketPrice"], "2");
    // 50 A for 100 B (the market's 2 B per A) fills against the book's
    // 100 B offered for 50 A. Ready means synced, not that the order is in:
    // the connection's snapshot can be taken before the round that applies
    // the order, which then follows as a change. So ask until it is in.
    let swap = format!(
        "{base}/v2/swap-eta?offered_faucet={}&offered_amount=50&requested_faucet={}&requested_amount=100",
        a.to_hex(),
        b.to_hex()
    );
    let mut eta = serde_json::Value::Null;
    for _ in 0..500 {
        let (status, body) = get(&swap).await;
        assert_eq!(status, 200, "{body}");
        eta = body;
        if eta["fillStatus"] == "full" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(eta["fillStatus"], "full", "{eta}");

    let page = reqwest::get(format!("http://127.0.0.1:{metrics}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(page.contains("quote_feed_phase 2"), "{page}");
    assert!(
        page.contains("quote_feed_solver_build_info{build=\"test\"} 1"),
        "{page}"
    );
    assert!(page.contains("quote_process_start_time_seconds "), "{page}");
    assert!(page.contains("quote_api_not_ready_total "), "{page}");
    // Counted per process: other tests add to it.
    assert!(
        page.contains("quote_api_requests_total{route=\"/v2/pairs\",code=\"503\"} "),
        "{page}"
    );
    assert_eq!(crate::obs::exposition_errors(&page), Vec::<String>::new());

    // The solver stops: the copy ages out and quotes are not ready again.
    solver.cancel();
    tokio::time::sleep(Duration::from_millis(3_300)).await;
    assert_eq!(get(&pair_price).await.0, 503);
    cancel.cancel();
    host.await.unwrap().unwrap();
}
