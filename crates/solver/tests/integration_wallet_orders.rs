//! Wallet orders end to end on a mock chain (docs/wallet-orders.md): a
//! private order comes in through the order link, is half filled by a public
//! order, its private remainder enters the book, and when the user reclaims
//! the remainder the executor retires it.

mod common;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use diesel::prelude::*;
use miden_client::auth::AuthSchemeId;
use miden_client::note::NoteType;
use miden_client::testing::common::{AccountSetup, TestClient};
use miden_client::testing::mock::MockRpcApi;
use miden_client::transaction::{PswapTransactionData, TransactionRequestBuilder};
use miden_protocol::account::AccountType;
use miden_protocol::asset::FungibleAsset;
use miden_protocol::crypto::utils::{Deserializable, Serializable};
use miden_protocol::note::Note;
use miden_testing::MockChain;
use solver::config::{QuoteFeedConfig, RpcConfig, SolverAccountConfig, SolverConfig};
use solver::order_link::host::OrderLink;
use solver::order_link::proto::note_answer::State;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use common::{build_test_client, temp_paths, MockClientFactory, PgSchema};

/// Blocks proved while waiting for one step: well inside a settlement's
/// 20-block window, so a slow machine fails with a clear message instead of
/// an expired transaction inside the mock's block.
const BLOCKS_PER_STEP: u32 = 10;

/// `(status, priority_seq, note)` of every order row.
async fn rows(db_url: &str) -> Result<Vec<(String, i64, Note)>> {
    let url = db_url.to_owned();
    tokio::task::spawn_blocking(move || -> Result<_> {
        use solver::db::postgres_schema::orders;
        let mut conn = solver::db::postgres_migrations::connect(&url)?;
        let rows: Vec<(String, i64, Vec<u8>)> = orders::table
            .select((orders::status, orders::priority_seq, orders::raw_data))
            .load(&mut conn)?;
        rows.into_iter()
            .map(|(status, slot, raw)| Ok((status, slot, Note::read_from_bytes(&raw)?)))
            .collect()
    })
    .await?
}

/// Ask through the link until the answer is not "retry", proving a block
/// between tries.
async fn post(link: &OrderLink, rpc: &MockRpcApi, note: &Note) -> Result<State> {
    for _ in 0..60 {
        match link.ask(note.to_bytes(), Duration::from_secs(5)).await {
            Ok(answer) if answer.state() != State::Retry => return Ok(answer.state()),
            Ok(_) | Err(_) => {}
        }
        rpc.prove_block();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    bail!("the wallet order was never answered")
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn a_private_wallet_order_is_taken_half_filled_and_its_reclaimed_remainder_retired(
) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_max_level(tracing::Level::WARN)
        .try_init();
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async move {
            let pg = PgSchema::new().await?;
            let rpc = Arc::new(MockRpcApi::new(MockChain::new()));

            let (user_temp, user_keys, user_store) = temp_paths()?;
            let mut users =
                TestClient::new(build_test_client(rpc.clone(), user_keys, user_store).await?);
            users.ensure_genesis_in_place().await?;
            let scheme = AuthSchemeId::Falcon512Poseidon2;
            let mode = AccountType::Public;
            let (usdc, _) = users
                .insert_account(AccountSetup::faucet(mode).auth_scheme(scheme))
                .await?;
            let (eth, _) = users
                .insert_account(AccountSetup::faucet(mode).auth_scheme(scheme))
                .await?;
            let (alice, _) = users
                .insert_account(AccountSetup::wallet(mode).auth_scheme(scheme))
                .await?;
            let (bob, _) = users
                .insert_account(AccountSetup::wallet(mode).auth_scheme(scheme))
                .await?;
            rpc.prove_block();
            users.sync_state().await?;
            for (account, faucet) in [(alice.id(), usdc.id()), (bob.id(), eth.id())] {
                Box::pin(users.mint_and_consume(account, faucet, NoteType::Public)).await?;
                rpc.prove_block();
                users.sync_state().await?;
            }

            let (solver_temp, solver_keys, solver_store) = temp_paths()?;
            let solver_id = {
                let mut client = TestClient::new(
                    build_test_client(rpc.clone(), solver_keys.clone(), solver_store.clone())
                        .await?,
                );
                client.ensure_genesis_in_place().await?;
                let (account, _) = client
                    .insert_account(AccountSetup::wallet(mode).auth_scheme(scheme))
                    .await?;
                account.id()
            };

            // The quote host's end of the order link, and a feed listener
            // that only drains (the feed must be on for the link). They run
            // on their own thread, as the quote host runs in its own process:
            // this thread proves transactions, which blocks it for seconds on
            // a slow machine, and a host that sends nothing for five seconds
            // loses the link.
            let link = OrderLink::default();
            let link_listener = std::net::TcpListener::bind("127.0.0.1:0")?;
            let link_addr = link_listener.local_addr()?.to_string();
            let feed_listener = std::net::TcpListener::bind("127.0.0.1:0")?;
            let feed_addr = feed_listener.local_addr()?.to_string();
            link_listener.set_nonblocking(true)?;
            feed_listener.set_nonblocking(true)?;
            let host_cancel = CancellationToken::new();
            let host = std::thread::spawn({
                let (link, cancel) = (link.clone(), host_cancel.clone());
                move || -> Result<()> {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()?;
                    runtime.block_on(async move {
                        let link_listener = TcpListener::from_std(link_listener)?;
                        let feed_listener = TcpListener::from_std(feed_listener)?;
                        tokio::spawn(async move {
                            use tokio::io::AsyncReadExt;
                            while let Ok((mut stream, _)) = feed_listener.accept().await {
                                tokio::spawn(async move {
                                    let mut buf = vec![0u8; 1 << 16];
                                    while matches!(stream.read(&mut buf).await, Ok(n) if n > 0) {}
                                });
                            }
                        });
                        link.serve(link_listener, "testnet".into(), 2, cancel).await;
                        Ok(())
                    })
                }
            });

            let ingest_store = solver_temp.path().join("ingest.sqlite3");
            let factory: Arc<dyn solver::ClientFactory> = Arc::new(MockClientFactory {
                rpc: rpc.clone(),
                ingest_store: ingest_store.clone(),
                executor_store: solver_store.clone(),
                keystore: solver_keys.clone(),
            });
            let binance = common::BinanceStub::start(&[
                ("ETHUSDC", "ETH", "USDC", "60"),
                ("ETHUSDT", "ETH", "USDT", "60"),
                ("USDCUSDT", "USDC", "USDT", "1"),
            ]);
            let config = SolverConfig {
                rpc: RpcConfig {
                    endpoint: "http://unused".into(),
                    timeout_ms: 1_000,
                    prover_endpoint: None,
                    prover_timeout_ms: 45_000,
                },
                solver: SolverAccountConfig {
                    account_id: solver_id.to_hex(),
                    keystore_path: solver_keys.to_string_lossy().into_owned(),
                    executor_store_path: solver_store.to_string_lossy().into_owned(),
                    ingest_store_path: ingest_store.to_string_lossy().into_owned(),
                    read_pool_size: 2,
                },
                pairs: vec![common::pair_config(
                    "ETH-USDC",
                    eth.id(),
                    "ETH",
                    usdc.id(),
                    "USDC",
                    "ETHUSDC",
                )],
                engine: common::engine_config(),
                binance: binance.config(),
                quote_feed: QuoteFeedConfig {
                    enabled: true,
                    endpoints: vec![feed_addr],
                    network: "testnet".into(),
                    orders: true,
                    orders_endpoints: vec![link_addr],
                },
            };
            let cancel = CancellationToken::new();
            let mut solver = tokio::task::spawn_local({
                let cancel = cancel.clone();
                async move { solver::start(factory, solver_id, config, cancel).await }
            });

            let verdict: Result<()> = async {
                for _ in 0..300 {
                    if link.linked() {
                        break;
                    }
                    if solver.is_finished() {
                        bail!("the solver stopped before linking");
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                anyhow::ensure!(link.linked(), "the solver never linked");

                // Alice's PRIVATE order: sell 600 USDC for 10 ETH. Only the
                // door can bring it in.
                let request = TransactionRequestBuilder::new().build_pswap_create(
                    &PswapTransactionData::new(
                        alice.id(),
                        FungibleAsset::new(usdc.id(), 600)?,
                        FungibleAsset::new(eth.id(), 10)?,
                    ),
                    NoteType::Private,
                    NoteType::Private,
                    None,
                    users.rng(),
                )?;
                let alice_order = request
                    .expected_output_own_notes()
                    .into_iter()
                    .next()
                    .context("no note")?;
                Box::pin(users.submit_new_transaction(alice.id(), request)).await?;
                rpc.prove_block();
                anyhow::ensure!(
                    post(&link, &rpc, &alice_order).await? == State::Live,
                    "not taken"
                );
                // Sent again: the same order, still live.
                anyhow::ensure!(post(&link, &rpc, &alice_order).await? == State::Live);

                // Bob's PUBLIC order (ingest finds it by tag): sell 5 ETH for
                // 300 USDC. Alice is half filled.
                let request = TransactionRequestBuilder::new().build_pswap_create(
                    &PswapTransactionData::new(
                        bob.id(),
                        FungibleAsset::new(eth.id(), 5)?,
                        FungibleAsset::new(usdc.id(), 300)?,
                    ),
                    NoteType::Public,
                    NoteType::Public,
                    None,
                    users.rng(),
                )?;
                Box::pin(users.submit_new_transaction(bob.id(), request)).await?;
                rpc.prove_block();
                let alice_slot = rows(&pg.url)
                    .await?
                    .into_iter()
                    .find(|(_, _, note)| note.id() == alice_order.id())
                    .context("alice's row")?
                    .1;
                // No block while the solver matches and proves: the
                // settlement is valid for 20 blocks after its reference block.
                common::wait_for_submitted_settlement(&pg.url, Duration::from_secs(900), || {
                    solver.is_finished()
                })
                .await?;
                let mut remainder = None;
                let mut blocks = 0;
                for tick in 0..600 {
                    // At most one block a second, and far fewer than the
                    // settlement's window, however slow the machine.
                    if tick % 10 == 0 && blocks < BLOCKS_PER_STEP {
                        rpc.prove_block();
                        blocks += 1;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    let all = rows(&pg.url).await?;
                    let parent_done = all.iter().any(|(status, _, note)| {
                        note.id() == alice_order.id() && status == "executed"
                    });
                    let child = all.iter().find(|(status, slot, note)| {
                        *slot == alice_slot && note.id() != alice_order.id() && status == "active"
                    });
                    if let (true, Some((_, _, note))) = (parent_done, child) {
                        remainder = Some(note.clone());
                        break;
                    }
                }
                let remainder = remainder.with_context(|| {
                    format!("alice's private remainder never became active ({blocks} blocks after the settlement was submitted)")
                })?;
                anyhow::ensure!(
                    remainder.metadata().note_type() == NoteType::Private,
                    "a private order leaves a private remainder"
                );

                // Alice reclaims the remainder from her own wallet.
                users.sync_state().await?;
                let cancel_request = TransactionRequestBuilder::new()
                    .build_pswap_cancel(remainder.clone(), alice.id())?;
                Box::pin(users.submit_new_transaction(alice.id(), cancel_request)).await?;
                let mut retired = false;
                let mut blocks = 0;
                for tick in 0..600 {
                    if tick % 10 == 0 && blocks < BLOCKS_PER_STEP {
                        rpc.prove_block();
                        blocks += 1;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    retired = rows(&pg.url).await?.iter().any(|(status, _, note)| {
                        note.id() == remainder.id() && status == "onchain_nullified"
                    });
                    if retired {
                        break;
                    }
                }
                anyhow::ensure!(
                    retired,
                    "the reclaimed private remainder was never retired"
                );
                // The spend watch saw both spends: alice's order (our
                // settlement) and her reclaimed remainder.
                let deadline = std::time::Instant::now() + Duration::from_secs(30);
                while solver::spend_watch::spends_found() < 2 {
                    anyhow::ensure!(
                        std::time::Instant::now() < deadline,
                        "the spend watch found {} spends, not 2",
                        solver::spend_watch::spends_found()
                    );
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                // Alice's original order is done.
                anyhow::ensure!(post(&link, &rpc, &alice_order).await? == State::Done);
                Ok(())
            }
            .await;

            cancel.cancel();
            host_cancel.cancel();
            let _ = host.join();
            let _ = tokio::time::timeout(Duration::from_secs(30), &mut solver).await;
            drop(binance);
            drop(user_temp);
            drop(solver_temp);
            verdict
        })
        .await
}
