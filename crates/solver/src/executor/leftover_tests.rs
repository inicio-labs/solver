//! The executor's watch over the private remainders its settlements create,
//! on a mock chain, with a vault holding none of the token a remainder asks
//! for (production vaults hold dust). The client keeps a note our transaction
//! created as an input note only when it could fill it from the vault, so a
//! remainder must be admitted to be watched.

use std::sync::Arc;

use miden_client::auth::AuthSchemeId;
use miden_client::builder::ClientBuilder;
use miden_client::keystore::FilesystemKeyStore;
use miden_client::note::NoteType;
use miden_client::rpc::encryption::TransactionEncryptionKey;
use miden_client::rpc::NodeRpcClient;
use miden_client::testing::common::{AccountSetup, TestClient};
use miden_client::testing::mock::MockRpcApi;
use miden_client::transaction::{
    PswapTransactionData, TransactionRequest, TransactionRequestBuilder,
};
use miden_client::Client;
use miden_client_sqlite_store::ClientBuilderSqliteExt;
use miden_protocol::account::{AccountId, AccountType};
use miden_protocol::asset::FungibleAsset;
use miden_protocol::block::BlockNumber;
use miden_protocol::crypto::dsa::eddsa_25519_sha512::KeyExchangeKey;
use miden_protocol::note::{Note, NoteId};
use miden_protocol::transaction::InputNote;
use miden_standards::note::PswapNote;
use miden_testing::MockChain;
use tokio::sync::Mutex;

use crate::ingest::{Admission, MidenClient, MidenClientAdapter};

const SCHEME: AuthSchemeId = AuthSchemeId::Falcon512Poseidon2;

struct World {
    rpc: Arc<MockRpcApi>,
    users: TestClient,
    exec: MidenClientAdapter,
    usdc: AccountId,
    eth: AccountId,
    alice: AccountId,
    bob: AccountId,
    carol: AccountId,
    solver: AccountId,
    _dirs: Vec<tempfile::TempDir>,
}

/// A client on `dir`'s store and keys; reopening the same `dir` sees the same
/// accounts and notes, as the executor's rebuilt client does.
async fn open(rpc: &Arc<MockRpcApi>, dir: &tempfile::TempDir) -> Client<FilesystemKeyStore> {
    let keys = dir.path().join("keys");
    std::fs::create_dir_all(&keys).unwrap();
    ClientBuilder::new()
        .rpc(rpc.clone())
        .sqlite_store(dir.path().join("store.sqlite3"))
        .authenticator(Arc::new(FilesystemKeyStore::new(keys).unwrap()))
        .build()
        .await
        .unwrap()
}

async fn client(rpc: &Arc<MockRpcApi>, dir: &tempfile::TempDir) -> Client<FilesystemKeyStore> {
    let mut client = open(rpc, dir).await;
    // The mock serves no validator key; transactions are sealed to any key
    // bound to this chain's genesis.
    client.ensure_genesis_in_place().await.unwrap();
    let (genesis, _) = client
        .get_block_header_by_num(BlockNumber::GENESIS)
        .await
        .unwrap()
        .unwrap();
    let key = TransactionEncryptionKey::new_unattested(
        b"mock".to_vec(),
        KeyExchangeKey::new().public_key(),
        genesis.commitment(),
    );
    client.seed_transaction_encryption_key(key).await.unwrap();
    client
}

async fn world() -> World {
    let rpc = Arc::new(MockRpcApi::new(MockChain::new()));
    let (users_dir, exec_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut users = TestClient::new(client(&rpc, &users_dir).await);
    let mode = AccountType::Public;
    let new = |setup: AccountSetup| setup.auth_scheme(SCHEME);
    let (usdc, _) = users
        .insert_account(new(AccountSetup::faucet(mode)))
        .await
        .unwrap();
    let (eth, _) = users
        .insert_account(new(AccountSetup::faucet(mode)))
        .await
        .unwrap();
    let (alice, _) = users
        .insert_account(new(AccountSetup::wallet(mode)))
        .await
        .unwrap();
    let (bob, _) = users
        .insert_account(new(AccountSetup::wallet(mode)))
        .await
        .unwrap();
    let (carol, _) = users
        .insert_account(new(AccountSetup::wallet(mode)))
        .await
        .unwrap();
    rpc.prove_block();
    users.sync_state().await.unwrap();
    for (account, faucet) in [
        (alice.id(), usdc.id()),
        (bob.id(), eth.id()),
        (carol.id(), eth.id()),
    ] {
        Box::pin(users.mint_and_consume(account, faucet, NoteType::Public))
            .await
            .unwrap();
        rpc.prove_block();
        users.sync_state().await.unwrap();
    }

    let mut exec_client = TestClient::new(client(&rpc, &exec_dir).await);
    let (solver, _) = exec_client
        .insert_account(new(AccountSetup::wallet(mode)))
        .await
        .unwrap();
    // USDC float only: the vault holds none of the ETH a remainder asks for.
    let (_, float) = Box::pin(users.mint_note(solver.id(), usdc.id(), NoteType::Public))
        .await
        .unwrap();
    rpc.prove_block();
    Box::pin(exec_client.consume_notes(solver.id(), &[float]))
        .await
        .unwrap();
    rpc.prove_block();
    exec_client.sync_state().await.unwrap();
    drop(exec_client);
    users.sync_state().await.unwrap();
    let rpc_dyn: Arc<dyn NodeRpcClient> = rpc.clone();
    World {
        exec: MidenClientAdapter {
            client: Arc::new(Mutex::new(open(&rpc, &exec_dir).await)),
            rpc: rpc_dyn,
        },
        rpc,
        users,
        usdc: usdc.id(),
        eth: eth.id(),
        alice: alice.id(),
        bob: bob.id(),
        carol: carol.id(),
        solver: solver.id(),
        _dirs: vec![users_dir, exec_dir],
    }
}

/// A private PSWAP order of `creator`, on chain.
async fn order(
    w: &mut World,
    creator: AccountId,
    offered: FungibleAsset,
    requested: FungibleAsset,
) -> Note {
    let request = TransactionRequestBuilder::new()
        .build_pswap_create(
            &PswapTransactionData::new(creator, offered, requested),
            NoteType::Private,
            NoteType::Private,
            None,
            w.users.rng(),
        )
        .unwrap();
    let note = request
        .expected_output_own_notes()
        .into_iter()
        .next()
        .unwrap();
    Box::pin(w.users.submit_new_transaction(creator, request))
        .await
        .unwrap();
    w.rpc.prove_block();
    w.users.sync_state().await.unwrap();
    note
}

/// A settlement built as the executor builds it (unauthenticated inputs,
/// fills from other inputs, outputs declared as recipients only), and each
/// input's remainder.
fn settlement(
    solver: AccountId,
    fills: &[(&Note, u64)],
) -> (TransactionRequest, Vec<Option<Note>>) {
    let mut inputs = Vec::new();
    let mut recipients = Vec::new();
    let mut remainders = Vec::new();
    for (note, fill) in fills {
        let pswap = PswapNote::try_from(*note).unwrap();
        let fill_asset = FungibleAsset::new(pswap.storage().requested_faucet_id(), *fill).unwrap();
        let (payback, remainder) = pswap.execute(solver, None, Some(fill_asset)).unwrap();
        recipients.push(payback.recipient().clone());
        let remainder = remainder.map(Note::from);
        if let Some(remainder) = &remainder {
            recipients.push(remainder.recipient().clone());
        }
        remainders.push(remainder);
        let args = PswapNote::create_args(0, *fill).unwrap();
        inputs.push((InputNote::unauthenticated((*note).clone()), Some(args)));
    }
    let request = TransactionRequestBuilder::new()
        .explicit_input_notes(inputs)
        .expected_output_recipients(recipients)
        .expiration_delta(20)
        .build()
        .unwrap();
    (request, remainders)
}

async fn settle(w: &mut World, request: TransactionRequest) {
    let mut client = w.exec.client.lock().await;
    client.sync_state().await.unwrap();
    Box::pin(client.submit_new_transaction(w.solver, request))
        .await
        .unwrap();
    drop(client);
    w.rpc.prove_block();
}

/// Bob fills half of Alice's order: Alice sells 120 USDC for 2 ETH, Bob sells
/// 1 ETH for 60 USDC. Returns Alice's private remainder (60 USDC for 1 ETH),
/// after the executor's client synced the settlement's block.
async fn half_fill(w: &mut World) -> Note {
    let remainder = half_fill_unsynced(w).await;
    w.exec.sync_state().await.unwrap();
    remainder
}

/// As [`half_fill`], with the executor's client still a block behind the
/// settlement, as it usually is when the executor learns of the commit.
async fn half_fill_unsynced(w: &mut World) -> Note {
    let (alice, bob, usdc, eth) = (w.alice, w.bob, w.usdc, w.eth);
    let alice_order = order(
        w,
        alice,
        FungibleAsset::new(usdc, 120).unwrap(),
        FungibleAsset::new(eth, 2).unwrap(),
    )
    .await;
    let bob_order = order(
        w,
        bob,
        FungibleAsset::new(eth, 1).unwrap(),
        FungibleAsset::new(usdc, 60).unwrap(),
    )
    .await;
    let (request, remainders) = settlement(w.solver, &[(&bob_order, 60), (&alice_order, 1)]);
    settle(w, request).await;
    remainders[1].clone().expect("alice is half filled")
}

async fn alice_reclaims(w: &mut World, remainder: &Note) {
    w.users.sync_state().await.unwrap();
    let request = TransactionRequestBuilder::new()
        .build_pswap_cancel(remainder.clone(), w.alice)
        .unwrap();
    Box::pin(w.users.submit_new_transaction(w.alice, request))
        .await
        .unwrap();
    w.rpc.prove_block();
}

/// The spends the executor's next sync reports, and which of them someone
/// else made.
async fn next_spends(w: &mut World) -> (Vec<NoteId>, Vec<NoteId>) {
    let consumed = w.exec.sync_state().await.unwrap().consumed_notes;
    let external = w.exec.externally_consumed(&consumed).await.unwrap();
    (consumed, external)
}

#[tokio::test]
async fn an_admitted_remainder_reclaimed_by_its_creator_is_reported_as_external() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut w = world().await;
            let remainder = half_fill(&mut w).await;
            let admitted = w
                .exec
                .admit_committed(std::slice::from_ref(&remainder), false)
                .await
                .unwrap();
            assert_eq!(admitted[&remainder.id()], Admission::Unspent);

            alice_reclaims(&mut w, &remainder).await;
            let (consumed, external) = next_spends(&mut w).await;
            assert!(consumed.contains(&remainder.id()));
            assert_eq!(external, vec![remainder.id()]);
        })
        .await;
}

#[tokio::test]
async fn our_own_fill_of_an_admitted_remainder_is_not_external() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut w = world().await;
            let remainder = half_fill(&mut w).await;
            w.exec
                .admit_committed(std::slice::from_ref(&remainder), false)
                .await
                .unwrap();

            // Carol sells 1 ETH for 60 USDC: fills the rest of the remainder.
            let (carol, eth, usdc) = (w.carol, w.eth, w.usdc);
            let carol_order = order(
                &mut w,
                carol,
                FungibleAsset::new(eth, 1).unwrap(),
                FungibleAsset::new(usdc, 60).unwrap(),
            )
            .await;
            let (request, _) = settlement(w.solver, &[(&carol_order, 60), (&remainder, 1)]);
            settle(&mut w, request).await;
            let (consumed, external) = next_spends(&mut w).await;
            assert!(consumed.contains(&remainder.id()));
            assert!(external.is_empty(), "our own spends belong to confirmation");
        })
        .await;
}

#[tokio::test]
async fn a_remainder_spent_before_its_admission_is_admitted_as_spent() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut w = world().await;
            let remainder = half_fill(&mut w).await;
            alice_reclaims(&mut w, &remainder).await;
            let admitted = w
                .exec
                .admit_committed(std::slice::from_ref(&remainder), false)
                .await
                .unwrap();
            assert_eq!(admitted[&remainder.id()], Admission::Spent);
        })
        .await;
}

#[tokio::test]
async fn a_note_in_no_block_is_not_admitted() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut w = world().await;
            let (alice, usdc, eth) = (w.alice, w.usdc, w.eth);
            let request = TransactionRequestBuilder::new()
                .build_pswap_create(
                    &PswapTransactionData::new(
                        alice,
                        FungibleAsset::new(usdc, 10).unwrap(),
                        FungibleAsset::new(eth, 1).unwrap(),
                    ),
                    NoteType::Private,
                    NoteType::Private,
                    None,
                    w.users.rng(),
                )
                .unwrap();
            // Built, never sent.
            let never = request
                .expected_output_own_notes()
                .into_iter()
                .next()
                .unwrap();
            let admitted = w
                .exec
                .admit_committed(std::slice::from_ref(&never), false)
                .await
                .unwrap();
            assert_eq!(admitted[&never.id()], Admission::NotInBlock);
        })
        .await;
}

#[tokio::test]
async fn a_note_in_a_block_the_client_has_not_synced_is_behind() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut w = world().await;
            let (alice, usdc, eth) = (w.alice, w.usdc, w.eth);
            // On chain in a block the executor's client has not synced.
            let fresh = order(
                &mut w,
                alice,
                FungibleAsset::new(usdc, 10).unwrap(),
                FungibleAsset::new(eth, 1).unwrap(),
            )
            .await;
            let admitted = w
                .exec
                .admit_committed(std::slice::from_ref(&fresh), true)
                .await
                .unwrap();
            assert_eq!(admitted[&fresh.id()], Admission::Behind);
            w.exec.sync_state().await.unwrap();
            let admitted = w
                .exec
                .admit_committed(std::slice::from_ref(&fresh), true)
                .await
                .unwrap();
            assert_eq!(admitted[&fresh.id()], Admission::Unspent);
        })
        .await;
}

/// The confirmation waits for the executor's own sync: importing the remainder
/// from a block its client has not synced would make that sync fetch every
/// note of the pair's tag.
#[tokio::test]
async fn a_remainder_is_watched_only_once_the_executor_has_synced_its_block() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut w = world().await;
            let remainder = half_fill_unsynced(&mut w).await;
            let early =
                super::executor::remainders_spent(&mut w.exec, std::slice::from_ref(&remainder))
                    .await
                    .unwrap();
            assert_eq!(
                early, None,
                "not before the executor's client syncs the block"
            );

            w.exec.sync_state().await.unwrap();
            let after =
                super::executor::remainders_spent(&mut w.exec, std::slice::from_ref(&remainder))
                    .await
                    .unwrap();
            assert_eq!(after, Some(std::collections::HashSet::new()));

            // Now in the executor's store: a reclaim is reported as external.
            alice_reclaims(&mut w, &remainder).await;
            let (_, external) = next_spends(&mut w).await;
            assert_eq!(external, vec![remainder.id()]);
        })
        .await;
}
