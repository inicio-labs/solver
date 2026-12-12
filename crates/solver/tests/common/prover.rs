//! A local prover a test can hold and fail, and a client factory whose
//! executor proves with it.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use anyhow::{anyhow, Result};
use miden_client::keystore::FilesystemKeyStore;
use miden_client::rpc::NodeRpcClient;
use miden_client::transaction::{
    LocalTransactionProver, ProvenTransaction, TransactionInputs, TransactionProver,
    TransactionProverError,
};
use miden_client::Client;
use tokio::sync::watch;

/// What the next proof does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gate {
    /// Prove at once.
    Open,
    /// Wait until the gate opens or fails.
    Hold,
    /// Fail at once.
    Fail,
}

pub struct GatedProver {
    gate: watch::Sender<Gate>,
    /// Proofs waiting at the gate now.
    held: AtomicUsize,
    inner: LocalTransactionProver,
}

impl GatedProver {
    pub fn new(gate: Gate) -> Arc<Self> {
        Arc::new(Self {
            gate: watch::Sender::new(gate),
            held: AtomicUsize::new(0),
            inner: LocalTransactionProver::default(),
        })
    }

    pub fn set(&self, gate: Gate) {
        self.gate.send_replace(gate);
    }

    pub fn held(&self) -> usize {
        self.held.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl TransactionProver for GatedProver {
    async fn prove(
        &self,
        witness: TransactionInputs,
    ) -> Result<ProvenTransaction, TransactionProverError> {
        let mut gate = self.gate.subscribe();
        self.held.fetch_add(1, Ordering::SeqCst);
        let passed = gate
            .wait_for(|gate| *gate != Gate::Hold)
            .await
            .map(|gate| *gate);
        self.held.fetch_sub(1, Ordering::SeqCst);
        match passed {
            Ok(Gate::Open) => self.inner.prove(witness),
            _ => Err(TransactionProverError::other("the test prover failed")),
        }
    }
}

/// [`super::MockClientFactory`] whose executor proves with a [`GatedProver`].
pub struct GatedFactory {
    pub inner: super::MockClientFactory,
    pub prover: Arc<GatedProver>,
}

#[async_trait::async_trait(?Send)]
impl solver::ClientFactory for GatedFactory {
    async fn build_ingest(&self) -> Result<Client<FilesystemKeyStore>> {
        self.inner.build_ingest().await
    }

    async fn build_executor(&self) -> Result<Client<FilesystemKeyStore>> {
        let executor_store: PathBuf = self.inner.executor_store.clone();
        let prover: Arc<dyn TransactionProver + Send + Sync> = self.prover.clone();
        let mut c = super::build_test_client_with_prover(
            self.inner.rpc.clone(),
            self.inner.keystore.clone(),
            executor_store,
            Some(prover),
        )
        .await?;
        c.ensure_genesis_in_place()
            .await
            .map_err(|e| anyhow!("executor genesis: {e}"))?;
        Ok(c)
    }

    fn rpc(&self) -> Result<Arc<dyn NodeRpcClient>> {
        self.inner.rpc()
    }
}
