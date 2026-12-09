use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use consume_script::ConsumeAssetScript;
use miden_client::note::NoteType;
use miden_client::store::{NoteFilter, TransactionFilter};
use miden_client::transaction::{
    DiscardCause, NoteArgs, TransactionRequest, TransactionRequestBuilder, TransactionResult,
    TransactionStatus,
};
use miden_client::ClientError;
use miden_client::{keystore::FilesystemKeyStore, Client};
use miden_protocol::{
    account::AccountId,
    asset::{Asset, FungibleAsset},
    block::BlockNumber,
    crypto::utils::{Deserializable, Serializable, SliceReader},
    note::{Note, NoteId, NoteRecipient},
    transaction::{InputNote, TransactionId},
};
use miden_standards::note::{NoteConsumptionStatus, P2idNote, P2ideNote, PswapNote};
use tokio::sync::{mpsc, watch, Mutex};
use tokio_util::sync::CancellationToken;

use super::error::{BatchError, ExecResult, ExecutorError};
use super::metrics::{self, FailedStage, RefusalAttempt, ReleaseCause};
use super::refusal;
use crate::client_factory::ClientFactory;
use crate::db::postgres_db::NodeAnswer;
use crate::db::postgres_models::{SettlementAttemptRow, SettlementInputRow, SettlementStatus};
use crate::db::{self, DbPool};
use crate::gateway::metrics as gateway_metrics;
use crate::ingest::{Admission, ChainError, ChainResult, MidenClient, MidenClientAdapter};
use crate::swap_eta::SettlementStats;
use crate::types::{BookOrder, BookUpdate, ExecutionBatch, SettlementError, TokenId};

// ── Backoff knobs ──────────────────────────────────────────────────────────

/// Maximum number of retries after an indeterminate submission. The first
/// submit is "attempt 0," so the helper makes up to `MAX_SUBMISSION_RETRIES + 1`
/// total submit calls before giving up.
const MAX_SUBMISSION_RETRIES: u32 = 5;

/// Initial backoff before retrying an indeterminate submission.
const INITIAL_SUBMISSION_BACKOFF: Duration = Duration::from_millis(500);

/// Maximum per-attempt backoff sleep. Caps `INITIAL_SUBMISSION_BACKOFF * 2^n`.
const MAX_SUBMISSION_BACKOFF: Duration = Duration::from_secs(30);

/// Upper bound on one transaction's fee, in multiples of the verification base
/// fee: `fee = base × (⌊log2 cycles⌋ + 1)` ≤ 30 × base at the 2^29 cycle cap,
/// and the auth procedure may reserve up to 2×.
const FEE_HEADROOM_MULTIPLIER: u64 = 64;

/// Most incoming notes claimed into the solver's vault in one transaction.
const MAX_CLAIM_NOTES: usize = 16;

/// A PSWAP creates a payback and at most one remainder; reserve one output
/// for authentication's transaction fee. Never split a solvent match group.
const MAX_SETTLEMENT_INPUTS: usize = {
    let output_bound = (miden_protocol::MAX_OUTPUT_NOTES_PER_TX - 1) / 2;
    if miden_protocol::MAX_INPUT_NOTES_PER_TX < output_bound {
        miden_protocol::MAX_INPUT_NOTES_PER_TX
    } else {
        output_bound
    }
};

/// After a failed claim, how long the sync loop waits before trying again.
const CLAIM_RETRY_DELAY: Duration = Duration::from_secs(60);
const SETTLEMENT_RECONCILE_INTERVAL: Duration = Duration::from_secs(1);
const RECOVERY_RETRY_DELAY: Duration = Duration::from_secs(30);
/// First hold for the orders of a pair group whose transaction fails the same
/// way every time; it doubles per repeat failure, up to `MAX_FAILED_HOLD`.
/// The cap keeps a held order out of the book for minutes, not an hour, when
/// the cause fixes itself.
const FAILED_HOLD: Duration = Duration::from_secs(30);
const MAX_FAILED_HOLD: Duration = Duration::from_secs(5 * 60);

/// Miden's standard transaction expiry. It bounds how long an indeterminate
/// settlement can reserve its inputs. The custom surplus script applies the
/// same delta itself because the request builder cannot combine an expiration
/// delta with a custom script.
const SETTLEMENT_EXPIRATION_BLOCKS: u16 = 20;

// ── Helpers ─────────────────────────────────────────────────────────────────

enum BatchSubmission {
    /// Submitted; confirmation is reconciled later.
    Accepted(PendingSettlement),
    /// Maybe submitted; inputs stay reserved until reconciliation decides.
    Uncertain(PendingSettlement),
    /// A submitted transaction failed and its parents were already released.
    Released,
    /// Nothing was reserved and the cause was transient (a parent consumed
    /// during proving, a database hiccup): hand the orders straight back.
    GiveBack(Vec<BookOrder>),
    /// Nothing was reserved, but this transaction fails the same way every
    /// time it is built (bad note, insolvent batch, execution or proving
    /// error). Its pair groups are retried one by one, and a group that still
    /// fails is held back with a growing delay.
    Failed,
    /// The executor cannot settle right now (no fee headroom, RPC or database
    /// unavailable). Nothing was reserved; the orders are still Active. Retry
    /// this transaction after verification mode passes.
    Paused(ExecutorError),
}

/// Keep each input and its predicted outputs together, in batch order.
struct PreparedInput {
    note: Arc<Note>,
    args: NoteArgs,
    payback_id: NoteId,
    remainder: Option<Note>,
    /// Requested-asset units filled: the payback amount.
    fill_amount: u64,
}

/// Inputs pre-computed once for a batch. Retries reuse the *same proven
/// transaction*, so its ID and predicted children cannot change.
struct BatchComponents {
    inputs: Vec<PreparedInput>,
    expected_output_recipients: Vec<NoteRecipient>,
    surplus_assets: Vec<Asset>,
}

/// Everything the live executor needs to reconcile one durable settlement.
/// The database is read once at startup to rebuild this state after a crash;
/// normal reconciliation then works from this in-memory registry.
struct PendingSettlement {
    tx_id: TransactionId,
    attempt: SettlementAttemptRow,
    parent_notes: Vec<Note>,
    fills: Arc<db::maker_db::SettlementFills>,
    /// Remainders this transaction creates when it commits.
    child_notes: Vec<Note>,
    /// What the node said when it refused this submission, kept until the
    /// release commits (ADR 0008). Not stored: after a restart a refused
    /// attempt is released as `NodeAnswer::Unclear`.
    answer: Option<NodeAnswer>,
    retry_at: Option<tokio::time::Instant>,
    /// When this process took it on, in Unix milliseconds: when it was
    /// prepared, or, after a restart, when it was loaded. Only for the
    /// oldest-unfinished gauge.
    taken_at_ms: u64,
}

impl PendingSettlement {
    fn prepared(attempt: SettlementAttemptRow, components: &BatchComponents) -> ExecResult<Self> {
        let tx_id = TransactionId::read_from(&mut SliceReader::new(&attempt.tx_id))?;
        Ok(Self {
            tx_id,
            attempt,
            parent_notes: components.notes(),
            fills: Arc::new(
                components
                    .inputs
                    .iter()
                    .map(|input| {
                        Ok((
                            input.note.id().to_bytes().to_vec(),
                            db::maker_db::input_fill(
                                &input.note,
                                input.fill_amount,
                                input.remainder.as_ref(),
                            )?,
                        ))
                    })
                    .collect::<db::DbResult<_>>()?,
            ),
            child_notes: components
                .inputs
                .iter()
                .filter_map(|input| input.remainder.clone())
                .collect(),
            answer: None,
            retry_at: None,
            taken_at_ms: crate::types::now_millis(),
        })
    }

    async fn load(pool: &DbPool) -> ExecResult<HashMap<TransactionId, Self>> {
        let attempts = pool
            .read(db::postgres_db::load_unresolved_attempts_tx)
            .await?;
        let mut pending = HashMap::with_capacity(attempts.len());
        let loaded_at_ms = crate::types::now_millis();

        for recovered in attempts {
            let attempt = recovered.attempt;
            attempt.settlement_status()?;
            let tx_id = TransactionId::read_from(&mut SliceReader::new(&attempt.tx_id))?;
            let result = TransactionResult::read_from(&mut SliceReader::new(&attempt.tx_result))?;
            if result.id() != tx_id {
                return Err(SettlementError::RecordedTransactionIdMismatch.into());
            }
            let child_notes = recovered.children;
            let parent_notes = recovered
                .parents
                .into_iter()
                .map(|parent| parent.note.as_ref().clone())
                .collect();
            pending.insert(
                tx_id,
                Self {
                    tx_id,
                    attempt,
                    parent_notes,
                    fills: Arc::new(recovered.fills),
                    child_notes,
                    answer: None,
                    retry_at: None,
                    taken_at_ms: loaded_at_ms,
                },
            );
        }

        Ok(pending)
    }

    fn id(&self) -> TransactionId {
        self.tx_id
    }

    fn id_bytes(&self) -> &[u8] {
        &self.attempt.tx_id
    }

    fn mark_rejected(&mut self) {
        self.attempt.status = SettlementStatus::Rejected.as_str().to_string();
    }

    fn mark_uncertain(&mut self) {
        self.attempt.status = SettlementStatus::Uncertain.as_str().to_string();
    }
}

impl BatchComponents {
    /// Parse each input once and predict its outputs. Exact per-token balances
    /// must be solvent before the transaction can be built.
    fn prepare(batch: &ExecutionBatch, solver_id: AccountId) -> ExecResult<Self> {
        let mut inputs = Vec::with_capacity(batch.filled_notes.len());
        let mut expected_output_recipients = Vec::new();

        // Net flow per token: positive = surplus staying with solver, negative = insolvent.
        // i128 is lossless for any u64 sum encountered here — no wrap risk on `as i128`.
        let mut flow: HashMap<TokenId, i128> = HashMap::new();

        for filled in &batch.filled_notes {
            let note = Arc::clone(&filled.note);

            let pswap = PswapNote::try_from(note.as_ref())?;

            let offered_asset = pswap.offered_asset();
            let offered_token = offered_asset.faucet_id();
            let requested_token = pswap.storage().requested_faucet_id();

            *flow.entry(offered_token).or_default() += u64::from(offered_asset.amount()) as i128;

            let fill_asset = FungibleAsset::new(requested_token, filled.requested_filled)?;

            // Both-zero args make the script fall back to a vault-funded full fill.
            if filled.requested_filled == 0 {
                return Err(BatchError::ZeroFill(filled.note_id).into());
            }
            let note_args = PswapNote::create_args(0, filled.requested_filled)?;

            let (p2id, remainder) = pswap.execute(solver_id, None, Some(fill_asset))?;
            let payback_id = p2id.id();

            *flow.entry(requested_token).or_default() -= note_asset_amount(&p2id) as i128;
            // Payback + remainder settle to the order CREATOR, not the solver. Declare them
            // as expected OUTPUT RECIPIENTS only — NEVER as expected future notes. This mirrors
            // `miden-client::build_pswap_consume`, which deliberately does the same and warns
            // that registering them as future notes "would leave stale, un-consumable notes in
            // the consumer's store": the future-note record is built from `NoteDetails` (which
            // carries NO attachments), and a PSWAP note's id commits to its attachments — so it
            // would land attachment-stripped, and the kernel later rejects the re-consume with
            // `InputNoteNotInBlock`.
            expected_output_recipients.push(p2id.recipient().clone());

            let remainder = remainder.map(Note::from);
            if let Some(rem_note) = &remainder {
                *flow.entry(offered_token).or_default() -= note_asset_amount(rem_note) as i128;
                expected_output_recipients.push(rem_note.recipient().clone());
            }
            inputs.push(PreparedInput {
                note,
                args: note_args,
                payback_id,
                remainder,
                fill_amount: filled.requested_filled,
            });
        }

        // Negative flow means we owe more than we have — batch is insolvent.
        let mut surplus_assets: Vec<Asset> = Vec::new();
        for (token, net) in &flow {
            if *net < 0 {
                return Err(BatchError::Insolvent {
                    token: *token,
                    deficit: net.unsigned_abs(),
                }
                .into());
            }
            if *net > 0 {
                let amount = u64::try_from(*net).map_err(|_| BatchError::SurplusOverflow {
                    token: *token,
                    surplus: *net,
                })?;
                surplus_assets.push(FungibleAsset::new(*token, amount)?.into());
            }
        }

        Ok(Self {
            inputs,
            expected_output_recipients,
            surplus_assets,
        })
    }

    fn request(&self) -> ExecResult<TransactionRequest> {
        // Every batch note is consumed unauthenticated, from the solver's own copy.
        // `input_notes` would substitute the executor store's copy whenever it holds an
        // inclusion proof, and that copy can have its attachments stripped (see
        // crates/solver/pswap-attachment-corruption-report.md); a PSWAP note id commits
        // to its attachments, so the batch would fail with `InputNoteNotInBlock`.
        let inputs = self.inputs.iter().map(|input| {
            (
                InputNote::unauthenticated(input.note.as_ref().clone()),
                Some(input.args),
            )
        });
        let mut builder = TransactionRequestBuilder::new()
            .explicit_input_notes(inputs)
            .expected_output_recipients(self.expected_output_recipients.clone());

        if !self.surplus_assets.is_empty() {
            let data = ConsumeAssetScript::prepare(&self.surplus_assets);
            builder = builder
                .custom_script(ConsumeAssetScript::tx_script())
                .script_arg(data.commitment_arg)
                .extend_advice_map([data.advice_map_entry]);
        } else {
            builder = builder.expiration_delta(SETTLEMENT_EXPIRATION_BLOCKS);
        }

        Ok(builder.build()?)
    }

    fn settlement_inputs(&self, result: &TransactionResult) -> ExecResult<Vec<SettlementInputRow>> {
        let tx_id = result.id().to_bytes();
        let output_ids: HashSet<_> = result
            .created_notes()
            .iter()
            .map(|note| note.id())
            .collect();
        self.inputs
            .iter()
            .map(|input| {
                let remainder = input.remainder.as_ref();
                let payback_id = input.payback_id;
                if !output_ids.contains(&payback_id) {
                    return Err(SettlementError::MissingPayback(payback_id).into());
                }
                if let Some(note) = remainder {
                    if !output_ids.contains(&note.id()) {
                        return Err(SettlementError::MissingRemainder(note.id()).into());
                    }
                }
                Ok(SettlementInputRow {
                    tx_id: tx_id.clone(),
                    parent_note_id: input.note.id().to_bytes().to_vec(),
                    child_note_id: remainder.map(|note| note.id().to_bytes().to_vec()),
                    child_note_data: remainder.map(Serializable::to_bytes),
                    fill_amount: Some(i64::try_from(input.fill_amount).map_err(db::DbError::from)?),
                })
            })
            .collect()
    }

    /// Only failure paths need a separate note slice for the client API.
    fn notes(&self) -> Vec<Note> {
        self.inputs
            .iter()
            .map(|input| input.note.as_ref().clone())
            .collect()
    }
}

fn submission_outcome_is_unknown(error: &ClientError) -> bool {
    matches!(error, ClientError::SubmissionOutcomeUnknown { .. })
}

/// Verification-mode bookkeeping, kept apart from the I/O so it is testable.
/// While `active`, the executor stops reading its queue; held transactions
/// run, in their original order, once verification passes.
#[derive(Default)]
struct Verification {
    active: bool,
    /// Transactions to run again once verification passes.
    retry: VecDeque<ExecutionBatch>,
    /// Orders owed back to the matcher whose return did not commit yet.
    returning: Vec<BookOrder>,
    /// When this spell of verification began (Unix ms); `None` while not
    /// verifying. Only for the oldest-unfinished gauge.
    since_ms: Option<u64>,
}

impl Verification {
    /// Enter verification mode; `retry` runs, in order, once it passes.
    fn pause(&mut self, retry: impl IntoIterator<Item = ExecutionBatch>) {
        self.retry.extend(retry);
        self.active = true;
        self.since_ms.get_or_insert_with(crate::types::now_millis);
    }

    fn resume(&mut self) {
        self.active = false;
        self.since_ms = None;
    }

    /// Held transactions to run before reading new batches; none while paused.
    fn take_retries(&mut self) -> Vec<ExecutionBatch> {
        if self.active {
            Vec::new()
        } else {
            self.retry.drain(..).collect()
        }
    }
}

/// Give orders that were never reserved back to the matcher, minus any whose
/// note is already consumed on chain (those are marked OnchainNullified). The
/// only give-back path. Leaves `held` intact on error, so verification
/// retries the return once RPC and DB are back.
async fn release_held(
    miden_adapter: &Arc<Mutex<dyn MidenClient>>,
    pool: &DbPool,
    book_tx: &mpsc::Sender<BookUpdate>,
    held: &mut Vec<BookOrder>,
) -> ExecResult<()> {
    if held.is_empty() {
        return Ok(());
    }
    let notes: Vec<Note> = held
        .iter()
        .map(|order| order.note.as_ref().clone())
        .collect();
    let consumed = miden_adapter
        .lock()
        .await
        .check_consumed_notes(&notes)
        .await?;
    let orders: Vec<_> = held
        .iter()
        .filter(|order| !consumed.contains(&order.id()))
        .cloned()
        .collect();
    let returned = orders.len();
    let dropped = consumed.len();
    pool.write_book(book_tx, move |conn| {
        let consumed_bytes: Vec<_> = consumed.iter().map(|id| id.to_bytes().to_vec()).collect();
        db::postgres_db::mark_orders_onchain_nullified_tx(
            conn,
            crate::spend_watch::SpendSource::Executor,
            &consumed_bytes,
        )?;
        // `write_book` keeps only the orders that are still live.
        Ok(BookUpdate {
            removed: consumed.into_iter().collect(),
            active: orders,
            maker_updates: Vec::new(),
        })
    })
    .await?;
    tracing::info!(returned, dropped, "held orders returned to the matcher");
    held.clear();
    Ok(())
}

/// What the chain says about our settlement transaction. Decided only from
/// our transaction ID — never from payback or remainder note IDs, which
/// another filler of the same parent and amount reproduces exactly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TxOutcome {
    /// The node committed our transaction in `block`.
    Committed { block: BlockNumber },
    /// It can never commit: rejected by the node, or its whole validity
    /// window has passed without it appearing. The cause feeds `/metrics`.
    NeverCommits(ReleaseCause),
    /// Not decidable yet (still valid, not seen, or an RPC failed).
    /// `resubmittable`: the executor client has no record of submitting it,
    /// so the executor may have stopped before the node received it.
    Unknown { resubmittable: bool },
}

/// What the executor client's own record of our transaction decides, before
/// asking the node: a commit, a definite discard, or `None` to ask the node.
fn recorded_outcome(status: Option<&TransactionStatus>) -> Option<TxOutcome> {
    match status {
        Some(TransactionStatus::Committed { block_number, .. }) => Some(TxOutcome::Committed {
            block: *block_number,
        }),
        // A definite discard means this transaction can never commit. The
        // client records a submission only after the node accepted it.
        Some(TransactionStatus::Discarded(reason))
            if !matches!(
                reason,
                DiscardCause::Stale | DiscardCause::DiscardedInitialState
            ) =>
        {
            Some(TxOutcome::NeverCommits(ReleaseCause::Dropped))
        }
        // Pending, an ambiguous discard, or no local record (the executor may
        // have stopped between submission and recording): ask the node.
        _ => None,
    }
}

/// The node's answer for our transaction, searched up to `synced`. A
/// transaction is valid in its expiration block; once the chain is past it
/// and the node never committed it, it never will.
fn node_outcome(
    committed: Option<BlockNumber>,
    synced: BlockNumber,
    expiration: BlockNumber,
    resubmittable: bool,
) -> TxOutcome {
    if let Some(block) = committed {
        TxOutcome::Committed { block }
    } else if synced > expiration {
        // A local record exists only once the node accepted the submission.
        TxOutcome::NeverCommits(if resubmittable {
            ReleaseCause::Expired
        } else {
            ReleaseCause::Dropped
        })
    } else {
        TxOutcome::Unknown { resubmittable }
    }
}

/// Release a settlement that never commits. `answer` is what the node said
/// about it, which decides whether its unconfirmed maker orders return to the
/// book or wait for their note (ADR 0008).
async fn release_rejected_settlement(
    adapter: &Arc<Mutex<dyn MidenClient>>,
    pool: &DbPool,
    settlement: &PendingSettlement,
    book_tx: &mpsc::Sender<BookUpdate>,
    cause: ReleaseCause,
    answer: NodeAnswer,
) -> ExecResult<bool> {
    let consumed = match adapter
        .lock()
        .await
        .check_consumed_notes(&settlement.parent_notes)
        .await
    {
        Ok(consumed) => consumed,
        Err(error) => {
            tracing::warn!(error = %error, "nullifier RPC failed; retrying settlement release next tick");
            return Ok(false);
        }
    };
    let attempt_id = settlement.id_bytes().to_vec();
    // Counted for `/metrics` only when this call released the attempt: one
    // already resolved elsewhere is not a release.
    let released = pool
        .write_book_with(book_tx, move |conn| {
            let mut released = db::postgres_db::finish_discarded_settlement_tx(
                conn,
                &attempt_id,
                &consumed,
                &answer,
            )?;
            let update = std::mem::take(&mut released.update);
            let returned = update.active.len();
            Ok((update, released.found.then_some((returned, released))))
        })
        .await?;
    if let Some((returned, released)) = released {
        metrics::record_release(cause, returned, released.unconfirmed > 0);
        for maker_id in released.named_makers {
            gateway_metrics::count(gateway_metrics::UNKNOWN_NOTES_NAMED, maker_id);
        }
        for &maker_id in &released.waiting_makers {
            gateway_metrics::count(gateway_metrics::SENT_TO_WAITING, maker_id);
        }
        if !released.waiting_makers.is_empty() {
            tracing::info!(
                tx_id = %settlement.id(),
                waiting = released.waiting_makers.len(),
                unconfirmed = released.unconfirmed,
                "maker orders wait for their notes"
            );
        }
    }
    Ok(true)
}

/// What the node said about a settlement that never commits, for a release
/// by reconciliation: the answer to a refusal earlier in this run, else
/// unclear. A drop, an expiry, or a refusal from before a restart can't tell
/// whether the notes were known (ADR 0008, D3).
fn release_answer(cause: ReleaseCause, refused: Option<&NodeAnswer>) -> NodeAnswer {
    match (cause, refused) {
        (ReleaseCause::Refused, Some(answer)) => answer.clone(),
        _ => NodeAnswer::Unclear,
    }
}

/// Building this composition failed; it would fail the same way again.
fn build_failed(error: ExecutorError) -> BatchSubmission {
    metrics::record_failed_before_submit(FailedStage::Build, false);
    tracing::error!(%error, "settlement transaction build failed");
    BatchSubmission::Failed
}

/// Execution or proving failed before anything was reserved. A node RPC
/// failure is transient and the orders go straight back; any other error
/// repeats for this composition.
fn execution_failed(
    batch: &ExecutionBatch,
    stage: FailedStage,
    error: ClientError,
) -> BatchSubmission {
    let rpc = matches!(error, ClientError::RpcError(_));
    metrics::record_failed_before_submit(stage, rpc);
    if rpc {
        tracing::warn!(%error, "settlement execution hit an RPC failure; returning its orders");
        BatchSubmission::GiveBack(batch.book_orders())
    } else {
        tracing::error!(%error, "settlement transaction failed before submission");
        BatchSubmission::Failed
    }
}

/// Pack consecutive independently solvent groups without copying note bytes.
/// Validate all boundaries before moving anything out of the caller's batch.
fn split_batch(batch: &mut ExecutionBatch) -> ExecResult<Vec<ExecutionBatch>> {
    let total = batch.filled_notes.len();
    let ends: &[usize] = if batch.group_ends.is_empty() {
        std::slice::from_ref(&total)
    } else {
        &batch.group_ends
    };
    let mut previous = 0;
    let mut packed = 0;
    // Per transaction, the sizes of the pair groups packed into it.
    let mut transactions: Vec<Vec<usize>> = Vec::new();
    let mut groups = Vec::new();
    for &end in ends {
        if end <= previous || end > total {
            return Err(SettlementError::InvalidExecutionGroupBoundary {
                previous,
                end,
                total,
            }
            .into());
        }
        let size = end - previous;
        if size > MAX_SETTLEMENT_INPUTS {
            return Err(SettlementError::ExecutionGroupTooLarge {
                size,
                maximum: MAX_SETTLEMENT_INPUTS,
            }
            .into());
        }
        if packed + size > MAX_SETTLEMENT_INPUTS {
            transactions.push(std::mem::take(&mut groups));
            packed = 0;
        }
        packed += size;
        groups.push(size);
        previous = end;
    }
    if previous != total {
        return Err(SettlementError::IncompleteExecutionGroups {
            covered: previous,
            total,
        }
        .into());
    }
    if !groups.is_empty() {
        transactions.push(groups);
    }
    let mut notes = std::mem::take(&mut batch.filled_notes).into_iter();
    Ok(transactions
        .into_iter()
        .map(|sizes| {
            let group_ends: Vec<usize> = sizes
                .iter()
                .scan(0, |end, size| {
                    *end += size;
                    Some(*end)
                })
                .collect();
            let total = group_ends.last().copied().unwrap_or(0);
            ExecutionBatch {
                filled_notes: notes.by_ref().take(total).collect(),
                group_ends,
            }
        })
        .collect())
}

/// One transaction per pair group of an already split transaction.
fn pair_groups(batch: ExecutionBatch) -> Vec<ExecutionBatch> {
    let mut notes = batch.filled_notes.into_iter();
    let mut start = 0;
    let mut groups: Vec<ExecutionBatch> = batch
        .group_ends
        .iter()
        .map(|&end| {
            let filled_notes = notes.by_ref().take(end - start).collect();
            start = end;
            ExecutionBatch {
                filled_notes,
                group_ends: Vec::new(),
            }
        })
        .collect();
    let rest: Vec<_> = notes.collect();
    if !rest.is_empty() {
        groups.push(ExecutionBatch {
            filled_notes: rest,
            group_ends: Vec::new(),
        });
    }
    groups
}

/// Orders of pair groups that keep failing, held back from the matcher with a
/// per-note delay that doubles on every repeat failure and resets once the
/// note settles. Without it the matcher rebuilds the same failing group on
/// every tick.
#[derive(Default)]
struct FailedHolds {
    /// Consecutive failures per note, and when the last one happened.
    strikes: HashMap<NoteId, (u32, Instant)>,
    held: Vec<(Instant, Vec<BookOrder>)>,
}

impl FailedHolds {
    /// Hold `orders`; returns how long they are held.
    fn hold(&mut self, orders: Vec<BookOrder>, now: Instant) -> Duration {
        let strikes = orders
            .iter()
            .map(|order| self.strikes.get(&order.id()).map_or(0, |(count, _)| *count))
            .max()
            .unwrap_or(0)
            + 1;
        for order in &orders {
            self.strikes.insert(order.id(), (strikes, now));
        }
        let delay = FAILED_HOLD
            .saturating_mul(1 << (strikes - 1).min(16))
            .min(MAX_FAILED_HOLD);
        self.held.push((now + delay, orders));
        delay
    }

    /// Orders whose hold is over. Strikes older than the longest hold are
    /// forgotten, so notes consumed elsewhere do not accumulate.
    fn take_due(&mut self, now: Instant) -> Vec<BookOrder> {
        self.strikes
            .retain(|_, (_, at)| now.duration_since(*at) < MAX_FAILED_HOLD * 2);
        let mut due = Vec::new();
        self.held.retain_mut(|(until, orders)| {
            if *until <= now {
                due.append(orders);
                false
            } else {
                true
            }
        });
        due
    }

    /// The settlement landed: its inputs start over.
    fn settled(&mut self, batch: &ExecutionBatch) {
        for order in batch.book_orders() {
            self.strikes.remove(&order.id());
        }
    }
}

/// After mempool acceptance, record each note's enqueue-to-submit duration
/// (now − arrival) into the in-memory swap-eta window and republish it.
/// `arrival_unix` follows the order from durable ingestion through the batch;
/// the pair is read from the shared original note.
fn record_settlement(
    batch: &ExecutionBatch,
    stats: &mut SettlementStats,
    stats_tx: &watch::Sender<Arc<SettlementStats>>,
) {
    let now = crate::types::now_unix();

    let mut changed = false;
    for filled in &batch.filled_notes {
        // Pair from the note's own terms (offered, requested) — the direction a
        // wallet queries. Skip anything unparseable.
        let Ok(pswap) = PswapNote::try_from(filled.note.as_ref()) else {
            continue;
        };
        let pair = (
            pswap.offered_asset().faucet_id(),
            pswap.storage().requested_faucet_id(),
        );
        let duration = now.saturating_sub(filled.arrival_unix);
        stats.record(pair, now, duration);
        changed = true;
    }
    if changed {
        // send_replace (not send): overwrite the published stats with the latest
        // and return the prior value (ignored). Unlike `send`, it never errors
        // when the swap-eta reader isn't currently subscribed.
        stats_tx.send_replace(Arc::new(stats.clone()));
    }
}

/// Incoming P2ID/P2IDE notes worth claiming into the solver's vault. On a
/// fee-charging chain each must carry at least one settlement's worst-case fee
/// in the fee asset, so a claim never costs more than it brings in and dust
/// notes can't drain the solver through claim fees. `fee` is `None` when the
/// client can't report fee parameters (mocks); then everything qualifies.
/// Only P2ID/P2IDE: the executor store also holds PSWAP remainders the solver
/// created, which it can consume but must not.
fn select_claimable(notes: Vec<Note>, fee: Option<(AccountId, u32)>) -> Vec<Note> {
    let (p2id, p2ide) = (P2idNote::script_root(), P2ideNote::script_root());
    notes
        .into_iter()
        .filter(|note| {
            let root = note.recipient().script().root();
            root == p2id || root == p2ide
        })
        .filter(|note| match fee {
            Some((fee_faucet, base_fee)) if base_fee > 0 => {
                let fee_amount: u64 = note
                    .assets()
                    .iter_fungible()
                    .filter(|asset| asset.faucet_id() == fee_faucet)
                    .map(|asset| u64::from(asset.amount()))
                    .sum();
                fee_amount >= u64::from(base_fee) * FEE_HEADROOM_MULTIPLIER
            }
            _ => true,
        })
        .take(MAX_CLAIM_NOTES)
        .collect()
}

/// Whether the solver can spend a note now. Time-locked notes wait for a later
/// tick: one note that can't be spent yet would fail the whole claim.
fn spendable_now(status: &NoteConsumptionStatus) -> bool {
    matches!(
        status,
        NoteConsumptionStatus::Consumable | NoteConsumptionStatus::ConsumableWithAuthorization
    )
}

/// Consume the notes paying the solver (see [`select_claimable`]) in one
/// transaction, so funding the solver is just sending it tokens. A new
/// account's first claim also deploys it. Returns how many notes were claimed.
async fn claim_incoming_funds(
    client: &Arc<Mutex<Client<FilesystemKeyStore>>>,
    miden_adapter: &Arc<Mutex<dyn MidenClient>>,
    solver_id: AccountId,
) -> ExecResult<usize> {
    // Only P2ID/P2IDE notes are screened: the store also holds every private
    // remainder our settlements created, and screening runs a trial
    // transaction per note (`get_consumable_notes` would screen them all).
    let notes = {
        let client = client.lock().await;
        let (p2id, p2ide) = (P2idNote::script_root(), P2ideNote::script_root());
        let payments: Vec<Note> = client
            .get_input_notes(NoteFilter::Committed)
            .await?
            .into_iter()
            .filter_map(|record| TryInto::<Note>::try_into(record).ok())
            .filter(|note| {
                let root = note.recipient().script().root();
                root == p2id || root == p2ide
            })
            .collect();
        if payments.is_empty() {
            return Ok(0);
        }
        let statuses = client
            .note_screener()
            .get_batch_consumability_for_account(solver_id, &payments)
            .await
            .map_err(ClientError::from)?;
        payments
            .into_iter()
            .filter(|note| {
                statuses.get(&note.id()).is_some_and(|statuses| {
                    statuses
                        .iter()
                        .any(|(account, status)| *account == solver_id && spendable_now(status))
                })
            })
            .collect::<Vec<Note>>()
    };
    let fee = miden_adapter.lock().await.fee_parameters().await?;
    let notes = select_claimable(notes, fee);
    if notes.is_empty() {
        return Ok(0);
    }

    let count = notes.len();
    let request = TransactionRequestBuilder::new().build_consume_notes(notes)?;
    let tx_id = client
        .lock()
        .await
        .submit_new_transaction(solver_id, request)
        .await?;
    tracing::info!(%tx_id, notes = count, "claimed incoming funds into the solver account");
    Ok(count)
}

/// Which of `remainders` (our settlement's leftovers) someone already spent,
/// or `None` while the node has no block holding one. A private remainder is
/// added to the executor's own store so its later syncs report a spend by
/// someone else: the client keeps a note our transaction created as an input
/// note only when it could fill it from the solver's vault. A public one is
/// ingest's, found by its tag, so only its nullifier is checked.
pub(super) async fn remainders_spent(
    chain: &mut dyn MidenClient,
    remainders: &[Note],
) -> ChainResult<Option<HashSet<NoteId>>> {
    let (private, public): (Vec<Note>, Vec<Note>) = remainders
        .iter()
        .cloned()
        .partition(|note| note.metadata().note_type() == NoteType::Private);
    let mut spent = if public.is_empty() {
        HashSet::new()
    } else {
        chain.check_consumed_notes(&public).await?
    };
    if !private.is_empty() {
        // Only from a block the executor's client has synced: importing a
        // note above its sync height would make its next sync fetch every
        // note with that tag (all PSWAPs of the pair). The client is usually
        // a sync behind our own settlement, so the confirmation waits for its
        // next sync (`engine.fetch_interval_ms`).
        match chain.admit_committed(&private, true).await {
            Ok(admissions) => {
                for (id, admission) in admissions {
                    match admission {
                        Admission::Spent => {
                            spent.insert(id);
                        }
                        Admission::Unspent => {}
                        Admission::NotInBlock => {
                            tracing::warn!(note = %id, "a remainder is not in a block on our node yet; confirming next tick");
                            return Ok(None);
                        }
                        Admission::Behind => {
                            tracing::debug!(note = %id, "a remainder's block is not synced by the executor's client yet; confirming after its next sync");
                            return Ok(None);
                        }
                    }
                }
            }
            // Never let the watch hold up a confirmation: check the
            // nullifiers as before; this remainder goes unwatched, and a
            // settlement that later tries to spend it after a reclaim fails
            // and retires it.
            Err(error) => {
                tracing::warn!(%error, "adding remainders to the executor store failed; they stay unwatched");
                spent.extend(chain.check_consumed_notes(&private).await?);
            }
        }
    }
    Ok(Some(spent))
}

/// How long a spend the executor's store saw someone else make may wait for
/// its order row: it can come before our confirmation saves the remainder
/// (the store already kept it when the vault could fill it).
const UNMATCHED_SPEND_TTL: Duration = Duration::from_secs(30 * 60);
/// At most this many waiting spends; the oldest go first.
const UNMATCHED_SPENDS_MAX: usize = 10_000;

/// Retires our private remainders that someone else spent (a reclaim, or a
/// fill elsewhere), seen by the executor's own syncs. Spends of ours are
/// skipped: confirmation owns them. Every spend the store reports stays here
/// until it is classified and matched to an order row, or too old, because
/// the store reports each spend only once.
#[derive(Default)]
struct ExternalSpends {
    waiting: HashMap<NoteId, Instant>,
}

impl ExternalSpends {
    /// Adds this sync's spends, gives up those that waited too long (or the
    /// oldest over the cap), and returns how many were given up.
    fn admit(&mut self, consumed: &[NoteId], now: Instant) -> usize {
        self.admit_capped(consumed, now, UNMATCHED_SPENDS_MAX)
    }

    fn admit_capped(&mut self, consumed: &[NoteId], now: Instant, max: usize) -> usize {
        for id in consumed {
            self.waiting.entry(*id).or_insert(now);
        }
        let before = self.waiting.len();
        self.waiting
            .retain(|_, since| now.duration_since(*since) < UNMATCHED_SPEND_TTL);
        if self.waiting.len() > max {
            let mut by_age: Vec<(NoteId, Instant)> =
                self.waiting.iter().map(|(id, at)| (*id, *at)).collect();
            by_age.sort_by_key(|(_, at)| *at);
            for (id, _) in &by_age[..self.waiting.len() - max] {
                self.waiting.remove(id);
            }
        }
        before - self.waiting.len()
    }

    async fn report(
        &mut self,
        chain: &Arc<Mutex<dyn MidenClient>>,
        pool: &DbPool,
        book_tx: &mpsc::Sender<BookUpdate>,
        consumed: &[NoteId],
    ) {
        let dropped = self.admit(consumed, Instant::now());
        if dropped > 0 {
            tracing::warn!(
                dropped,
                "spends of our private remainders matched no order row for 30 minutes; given up"
            );
            metrics::count_unmatched_dropped(dropped);
        }
        let retired = self.classify_and_retire(chain, pool, book_tx).await;
        // Recorded on every path, failures included, so the gauge never
        // keeps a stale value through an outage.
        metrics::record_external_spends(retired, self.waiting.len());
    }

    /// Keeps the spends someone else made and retires their orders. Returns
    /// how many orders were retired; a failure leaves everything waiting.
    async fn classify_and_retire(
        &mut self,
        chain: &Arc<Mutex<dyn MidenClient>>,
        pool: &DbPool,
        book_tx: &mpsc::Sender<BookUpdate>,
    ) -> usize {
        if self.waiting.is_empty() {
            return 0;
        }
        let candidates: Vec<NoteId> = self.waiting.keys().copied().collect();
        let external: HashSet<NoteId> = match chain
            .lock()
            .await
            .externally_consumed(&candidates)
            .await
        {
            Ok(ids) => ids.into_iter().collect(),
            Err(error) => {
                tracing::warn!(%error, "reading the executor store's spends failed; retrying after the next sync");
                return 0;
            }
        };
        self.waiting.retain(|id, _| external.contains(id));
        if self.waiting.is_empty() {
            return 0;
        }
        let ids: Vec<Vec<u8>> = self
            .waiting
            .keys()
            .map(|id| id.to_bytes().to_vec())
            .collect();
        let outcome = pool
            .write_book_with(book_tx, move |conn| {
                let (update, seen) = db::postgres_db::retire_spent_private_orders_tx(conn, &ids)?;
                let retired = update.removed.len();
                Ok((update, (seen, retired)))
            })
            .await;
        match outcome {
            Ok((seen, retired)) => {
                self.waiting
                    .retain(|id, _| !seen.contains(id.to_bytes().as_slice()));
                if retired > 0 {
                    tracing::info!(retired, "retired private remainders someone else spent");
                }
                retired
            }
            Err(error) => {
                tracing::warn!(%error, "retiring spent private remainders failed; retrying after the next sync");
                0
            }
        }
    }
}

/// Run one claim. On failure, log it and return when the next attempt may run.
async fn claim_or_back_off(
    client: &Arc<Mutex<Client<FilesystemKeyStore>>>,
    miden_adapter: &Arc<Mutex<dyn MidenClient>>,
    solver_id: AccountId,
) -> Option<tokio::time::Instant> {
    match claim_incoming_funds(client, miden_adapter, solver_id).await {
        Ok(_) => None,
        Err(e) => {
            tracing::warn!(error = %e, "claiming incoming funds failed; retrying in 60 s");
            Some(tokio::time::Instant::now() + CLAIM_RETRY_DELAY)
        }
    }
}

fn note_asset_amount(note: &Note) -> u64 {
    note.assets()
        .iter_fungible()
        .next()
        .map(|a| u64::from(a.amount()))
        .unwrap_or(0)
}

// ── Main loop ──────────────────────────────────────────────────────────────

/// Submit batches and reconcile their on-chain outcomes. Local execution and
/// proof precede a durable Active → Settling reservation. Mempool acceptance
/// does not retire the parent: confirmation moves it to Executed and activates
/// any remainder. Unknown outcomes stay reserved; definite failures undergo
/// nullifier classification before parents can return to the book.
#[allow(clippy::too_many_arguments)]
pub async fn run_executor(
    client: Arc<Mutex<Client<FilesystemKeyStore>>>,
    miden_adapter: Arc<Mutex<dyn MidenClient>>,
    solver_id: AccountId,
    pool: DbPool,
    exec_rx: mpsc::Receiver<ExecutionBatch>,
    book_tx: mpsc::Sender<BookUpdate>,
    // In-memory swap-eta settlement-time window; republished on each success.
    stats_tx: watch::Sender<Arc<SettlementStats>>,
    // Verification-mode re-check period (`engine.verify_interval_ms`).
    verify_interval: Duration,
    cancel: CancellationToken,
) {
    let executor = Executor {
        client,
        miden_adapter,
        solver_id,
        pool,
        book_tx,
        cancel,
    };
    let result = executor
        .executor_loop(exec_rx, &stats_tx, verify_interval)
        .await;
    match result {
        Ok(()) | Err(ExecutorError::Cancelled) => {}
        // Only fatal database failures and broken durable state reach here;
        // everything else is handled per batch or by verification mode.
        Err(error) => {
            tracing::error!(%error, "executor failed; stopping pipeline");
            executor.cancel.cancel();
        }
    }
    tracing::info!("executor shutting down");
}

/// Everything the executor needs to settle: the Miden client (and its RPC
/// adapter), the solver account, the database, and the matcher's book channel.
struct Executor {
    client: Arc<Mutex<Client<FilesystemKeyStore>>>,
    miden_adapter: Arc<Mutex<dyn MidenClient>>,
    solver_id: AccountId,
    pool: DbPool,
    book_tx: mpsc::Sender<BookUpdate>,
    cancel: CancellationToken,
}

impl Executor {
    async fn executor_loop(
        &self,
        mut exec_rx: mpsc::Receiver<ExecutionBatch>,
        stats_tx: &watch::Sender<Arc<SettlementStats>>,
        verify_interval: Duration,
    ) -> ExecResult<()> {
        // Owned here (executor thread) and published over `stats_tx`. Ephemeral —
        // no DB persistence; rebuilds after a restart.
        let mut stats = SettlementStats::new();
        // A busy or briefly unreachable database delays startup; only corrupt
        // stored settlements (or a fatal writer) stop the pipeline.
        let mut pending = loop {
            match PendingSettlement::load(&self.pool).await {
                Ok(pending) => break pending,
                Err(ExecutorError::Db(error)) if error.is_transient() => {
                    tracing::warn!(%error, "cannot load pending settlements yet; retrying");
                    tokio::select! {
                        _ = self.cancel.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                }
                Err(error) => return Err(error),
            }
        };
        let mut reconcile_tick = tokio::time::interval(SETTLEMENT_RECONCILE_INTERVAL);
        reconcile_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // In verification mode, re-check this often; the matcher holds clearing
        // at least this long, so a lasting problem is not rebuilt every tick.
        let mut verify_tick = tokio::time::interval(verify_interval);
        verify_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Verification mode. The executor stops reading `exec_rx`; once its one
        // queue slot is full the matcher skips ticks and keeps orders live.
        let mut verification = Verification::default();
        let mut failed = FailedHolds::default();
        loop {
            // Every change to what the executor holds comes back here: a
            // batch handled, a reconciliation round, a verification check.
            metrics::publish_oldest_held(
                pending
                    .values()
                    .map(|settlement| settlement.taken_at_ms)
                    .chain(verification.since_ms)
                    .min(),
            );
            // Tell the swap API whether batches are taken right now. Every
            // entry into or exit from verification mode comes back here.
            let accepting = !verification.active;
            if stats.executor_accepting != accepting {
                stats.executor_accepting = accepting;
                stats_tx.send_replace(Arc::new(stats.clone()));
            }
            let held = verification.take_retries();
            let transactions = if !held.is_empty() {
                held
            } else {
                // Cancellation is only checked BETWEEN batches. Once execute_batch
                // starts, only the backoff sleep is cancel-aware — the on-chain
                // submit runs to completion before a result is observed.
                let mut batch = tokio::select! {
                    _ = self.cancel.cancelled() => return Ok(()),
                    _ = reconcile_tick.tick() => {
                        // RPC failures are handled per settlement inside; an error
                        // here means durable state or the matcher is unavailable.
                        self.reconcile_settlements(&mut pending).await?;
                        // Held failing orders whose delay is over go back.
                        let due = failed.take_due(Instant::now());
                        if !due.is_empty() {
                            verification.returning.extend(due);
                            self.give_back(&mut verification, &mut verify_tick).await?;
                        }
                        continue;
                    }
                    _ = verify_tick.tick(), if verification.active => {
                        match self.verify_ready(&mut verification.returning).await {
                            Ok(()) => {
                                verification.resume();
                                tracing::info!(retrying = verification.retry.len(), "executor verified ready; accepting batches");
                            }
                            Err(error) if error.is_fatal() => return Err(error),
                            Err(error) => tracing::warn!(%error, "executor not ready; still verifying"),
                        }
                        continue;
                    }
                    batch = exec_rx.recv(), if !verification.active => match batch {
                        Some(batch) => batch,
                        None => return Ok(()), // channel closed → upstream is gone
                    },
                };
                if batch.filled_notes.is_empty() {
                    continue;
                }
                match split_batch(&mut batch) {
                    Ok(transactions) => transactions,
                    Err(error) => {
                        // A malformed batch fails the same way on every retry.
                        tracing::error!(%error, "cannot split execution batch safely; holding its orders");
                        failed.hold(batch.book_orders(), Instant::now());
                        continue;
                    }
                }
            };

            metrics::set_in_hand(Some(crate::types::now_millis()));
            let mut transactions = VecDeque::from(transactions);
            while let Some(batch) = transactions.pop_front() {
                if self.cancel.is_cancelled() {
                    // Unsubmitted groups remain Active in the DB for boot recovery.
                    break;
                }
                let notes = batch.filled_notes.len();
                match self.execute_batch(&batch).await? {
                    BatchSubmission::Accepted(settlement) => {
                        tracing::info!(notes, "batch accepted for settlement");
                        failed.settled(&batch);
                        record_settlement(&batch, &mut stats, stats_tx);
                        pending.insert(settlement.id(), settlement);
                    }
                    BatchSubmission::Uncertain(settlement) => {
                        tracing::warn!(notes, "batch submission outcome uncertain");
                        pending.insert(settlement.id(), settlement);
                    }
                    BatchSubmission::Released => {}
                    BatchSubmission::GiveBack(orders) => {
                        verification.returning.extend(orders);
                        if !self.give_back(&mut verification, &mut verify_tick).await? {
                            verification.pause(transactions.drain(..));
                            break;
                        }
                    }
                    // Run each pair group alone so the healthy ones settle now;
                    // a group that still fails on its own is held back.
                    BatchSubmission::Failed => {
                        let groups = pair_groups(batch);
                        if groups.len() > 1 {
                            tracing::warn!(
                                groups = groups.len(),
                                "retrying failed transaction one pair group at a time"
                            );
                            for group in groups.into_iter().rev() {
                                transactions.push_front(group);
                            }
                        } else {
                            for group in groups {
                                let held = failed.hold(group.book_orders(), Instant::now());
                                tracing::warn!(
                                    notes = group.filled_notes.len(),
                                    ?held,
                                    "pair group keeps failing; holding its orders"
                                );
                            }
                        }
                    }
                    BatchSubmission::Paused(reason) => {
                        tracing::warn!(%reason, "executor entering verification mode");
                        verification.pause(std::iter::once(batch).chain(transactions.drain(..)));
                        verify_tick.reset();
                        break;
                    }
                }
            }
            metrics::set_in_hand(None);
        }
    }

    /// Return `verification.returning` to the matcher now. `Ok(false)`: the
    /// return did not commit; the orders stay owed and the executor enters
    /// verification mode, which retries the return.
    async fn give_back(
        &self,
        verification: &mut Verification,
        verify_tick: &mut tokio::time::Interval,
    ) -> ExecResult<bool> {
        match release_held(
            &self.miden_adapter,
            &self.pool,
            &self.book_tx,
            &mut verification.returning,
        )
        .await
        {
            Ok(()) => Ok(true),
            Err(error) if error.is_fatal() => Err(error),
            Err(error) => {
                tracing::warn!(%error, "orders could not be returned; executor entering verification mode");
                verification.pause(std::iter::empty());
                verify_tick.reset();
                Ok(false)
            }
        }
    }

    /// Verification mode's readiness probe. Every check must pass before the
    /// executor accepts batches again: node RPC answers, fee headroom covers one
    /// settlement, the database writer commits, and any orders still owed to the
    /// matcher are returned.
    async fn verify_ready(&self, held: &mut Vec<BookOrder>) -> ExecResult<()> {
        self.check_fee_headroom().await?;
        self.pool.write(|_| Ok(())).await?;
        release_held(&self.miden_adapter, &self.pool, &self.book_tx, held).await
    }

    #[tracing::instrument(skip(self, batch),
                         fields(solver_id = ?self.solver_id, batch_size = batch.filled_notes.len()))]
    async fn execute_batch(&self, batch: &ExecutionBatch) -> ExecResult<BatchSubmission> {
        // Nothing is reserved before `prepare_settlement_tx`, and the matcher took
        // these orders off its book on emit, so every early exit hands them back.
        let components = match BatchComponents::prepare(batch, self.solver_id) {
            Ok(parts) => parts,
            Err(e) => {
                // A batch that cannot be prepared fails the same way on retry.
                metrics::record_failed_before_submit(FailedStage::Build, false);
                tracing::error!(error = %e, notes = batch.filled_notes.len(), "batch preparation failed");
                return Ok(BatchSubmission::Failed);
            }
        };

        // Fee pre-flight (Miden 0.16): each settlement's fee is paid in the native
        // asset from the solver's own vault. A low balance, or a fee or balance
        // lookup that fails, pauses into verification mode; nothing is submitted.
        if let Err(e) = self.check_fee_headroom().await {
            return Ok(BatchSubmission::Paused(e));
        }

        self.submit_with_rpc_backoff(batch, &components).await
    }

    /// A transaction our node rejected after its inputs were reserved: record
    /// the rejection, then release the parents by their nullifiers. If that
    /// cannot finish now, the settlement stays reserved and reconciliation
    /// retries the release.
    async fn rejected(
        &self,
        mut settlement: PendingSettlement,
        error: ClientError,
    ) -> ExecResult<BatchSubmission> {
        let attempt_id = settlement.id_bytes().to_vec();
        if let Err(write) = self
            .pool
            .write(move |conn| db::postgres_db::mark_settlement_rejected_tx(conn, &attempt_id))
            .await
        {
            if write.is_fatal() {
                return Err(write.into());
            }
            // The durable row keeps its pre-rejection status; the discard
            // transaction accepts any unconfirmed status.
            tracing::warn!(error = %write, "rejected settlement status write failed; continuing");
        }
        settlement.mark_rejected();
        let code = metrics::refusal_code(&error);
        metrics::record_refusal(code, RefusalAttempt::First);
        let (answer, conflict) = refusal::node_answer(&error, &settlement.parent_notes);
        if let Some(kind) = conflict {
            metrics::record_conflict(kind);
        }
        // A refusal is an expected outcome, counted above by code; `error`
        // is kept for problems no counter reports.
        tracing::warn!(
            error = %crate::ingest::client_error_detail(&error),
            code = <&str>::from(code),
            conflict = conflict.map(<&str>::from),
            "settlement transaction rejected; releasing its inputs by nullifier"
        );
        settlement.answer = Some(answer.clone());
        match release_rejected_settlement(
            &self.miden_adapter,
            &self.pool,
            &settlement,
            &self.book_tx,
            ReleaseCause::Refused,
            answer,
        )
        .await
        {
            Ok(true) => Ok(BatchSubmission::Released),
            Ok(false) => Ok(BatchSubmission::Uncertain(settlement)),
            Err(error) if error.is_fatal() => Err(error),
            Err(error) => {
                tracing::warn!(%error, "discard write failed; settlement left for reconciliation");
                Ok(BatchSubmission::Uncertain(settlement))
            }
        }
    }

    /// Execute and prove once, record the fixed ID and children, then submit that
    /// same transaction with bounded backoff. Never re-execute an unknown outcome.
    async fn submit_with_rpc_backoff(
        &self,
        batch: &ExecutionBatch,
        components: &BatchComponents,
    ) -> ExecResult<BatchSubmission> {
        // Before the reservation nothing is held: a build error repeats for
        // this composition, a node RPC failure is transient.
        let request = match components.request() {
            Ok(request) => request,
            Err(error) => return Ok(build_failed(error)),
        };
        let execution = self
            .client
            .lock()
            .await
            .execute_transaction(self.solver_id, request)
            .await;
        let result = match execution {
            Ok(result) => result,
            Err(error) => return Ok(execution_failed(batch, FailedStage::Execute, error)),
        };
        let inputs = match components.settlement_inputs(&result) {
            Ok(inputs) => inputs,
            Err(error) => return Ok(build_failed(error)),
        };
        let proven = match self.client.lock().await.prove_transaction(&result).await {
            Ok(proven) => proven,
            Err(error) => return Ok(execution_failed(batch, FailedStage::Prove, error)),
        };
        let attempt = SettlementAttemptRow::prepared(&result);
        let pending = match PendingSettlement::prepared(attempt, components) {
            Ok(pending) => pending,
            Err(error) => return Ok(build_failed(error)),
        };
        let durable_attempt = pending.attempt.clone();
        let fills = pending.fills.clone();
        let persisted = self
            .pool
            .write(move |conn| {
                db::postgres_db::prepare_settlement_tx(
                    conn,
                    &durable_attempt,
                    &inputs,
                    Some(&fills),
                )
            })
            .await;
        match persisted {
            Ok(()) => {}
            Err(error) if error.is_fatal() => return Err(error.into()),
            // The transaction rolled back, so nothing is reserved and nothing
            // was submitted. A parent consumed or reclaimed during proving is
            // the common cause; the DB filter drops it when the rest go back.
            Err(error) => {
                tracing::warn!(%error, "settlement reservation failed; returning its orders");
                return Ok(BatchSubmission::GiveBack(batch.book_orders()));
            }
        }

        let mut backoff = INITIAL_SUBMISSION_BACKOFF;
        let mut unknown_seen = false;
        for attempt in 0..=MAX_SUBMISSION_RETRIES {
            let submit_res = {
                let mut c = self.client.lock().await;
                c.submit_proven_transaction(proven.clone(), &result).await
            };
            match submit_res {
                // Mempool acceptance is not chain confirmation: reconciliation
                // reads the outcome from our transaction ID, and resubmitting
                // it is harmless.
                Ok(height) => {
                    let applied = self
                        .client
                        .lock()
                        .await
                        .apply_transaction(&result, height)
                        .await;
                    return Ok(match applied {
                        Ok(()) => BatchSubmission::Accepted(pending),
                        Err(error) => {
                            tracing::warn!(%error, "transaction accepted but local store update failed; inputs remain reserved");
                            BatchSubmission::Uncertain(pending)
                        }
                    });
                }
                Err(e) if submission_outcome_is_unknown(&e) => {
                    unknown_seen = true;
                    if attempt == MAX_SUBMISSION_RETRIES {
                        tracing::warn!(tx_id = %result.id(), error = %e, "submission outcome unknown; inputs remain reserved");
                        return Ok(BatchSubmission::Uncertain(pending));
                    }
                    tracing::warn!(attempt, error = %e, "submission outcome unknown; retrying same transaction");
                }
                Err(e) if unknown_seen => {
                    metrics::record_refusal(
                        metrics::refusal_code(&e),
                        RefusalAttempt::Resubmission,
                    );
                    tracing::warn!(tx_id = %result.id(), error = %e, "earlier submission may have landed; inputs remain reserved");
                    return Ok(BatchSubmission::Uncertain(pending));
                }
                Err(e) => return self.rejected(pending, e).await,
            }
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    tracing::info!("submit cancelled during backoff; orders remain Settling for reconciliation");
                    return Err(ExecutorError::Cancelled);
                }
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(MAX_SUBMISSION_BACKOFF);
        }
        unreachable!("loop exits via return inside the matched arms")
    }

    /// `Err` when the chain charges a fee and the solver's fee-asset balance is below
    /// one settlement's worst case, or when either lookup fails: the solver never
    /// submits without knowing it can pay. The balance comes from the local store,
    /// so it lags the chain by up to one sync interval.
    async fn check_fee_headroom(&self) -> ExecResult<()> {
        let Some((fee_faucet, base_fee)) = self.miden_adapter.lock().await.fee_parameters().await?
        else {
            return Ok(());
        };
        if base_fee == 0 {
            return Ok(());
        }
        let need = u64::from(base_fee) * FEE_HEADROOM_MULTIPLIER;
        let have = self
            .client
            .lock()
            .await
            .account_reader(self.solver_id)
            .get_balance(fee_faucet)
            .await?
            .as_u64();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        metrics::record_fee(have, u64::from(base_fee), now);
        if have < need {
            return Err(ExecutorError::InsufficientFee {
                have,
                need,
                faucet: fee_faucet,
            });
        }
        Ok(())
    }

    /// The executor client syncs independently. Once its local transaction record
    /// says Committed, atomically hand the original FIFO slot to the child note.
    async fn reconcile_settlements(
        &self,
        pending: &mut HashMap<TransactionId, PendingSettlement>,
    ) -> ExecResult<()> {
        let tx_ids = pending.keys().copied().collect::<Vec<_>>();
        for key in tx_ids {
            let Some(mut settlement) = pending.remove(&key) else {
                continue;
            };
            let resolved = match self.reconcile_settlement(&mut settlement).await {
                Ok(resolved) => resolved,
                Err(error) if error.is_fatal() => return Err(error),
                // One failed lifecycle write leaves this settlement exactly as
                // durable state describes it; try again on the next tick.
                Err(error) => {
                    tracing::warn!(tx_id = %key, %error, "settlement reconciliation failed; retrying next tick");
                    false
                }
            };
            if !resolved {
                pending.insert(key, settlement);
            }
        }
        Ok(())
    }

    /// Look up our transaction: the executor client's record first, then the node
    /// for the solver account's transactions over the attempt's validity window.
    async fn transaction_outcome(&self, settlement: &PendingSettlement) -> ExecResult<TxOutcome> {
        let tx_id = settlement.id();
        if settlement.attempt.settlement_status()? == SettlementStatus::Rejected {
            // Rejected by the node at submission: it never entered the chain.
            return Ok(TxOutcome::NeverCommits(ReleaseCause::Refused));
        }
        let record = match self
            .client
            .lock()
            .await
            .get_transactions(TransactionFilter::Ids(vec![tx_id]))
            .await
        {
            Ok(records) => records.into_iter().next(),
            Err(ClientError::RpcError(error)) => {
                tracing::warn!(%tx_id, %error, "transaction lookup failed; retrying next tick");
                return Ok(TxOutcome::Unknown {
                    resubmittable: false,
                });
            }
            Err(error) => return Err(error.into()),
        };
        let resubmittable = record.is_none();
        let status = record.map(|record| record.status);
        if let Some(outcome) = recorded_outcome(status.as_ref()) {
            if let Some(TransactionStatus::Discarded(reason)) = &status {
                tracing::warn!(%tx_id, %reason, "settlement transaction discarded");
            }
            return Ok(outcome);
        }

        let result =
            TransactionResult::read_from(&mut SliceReader::new(&settlement.attempt.tx_result))?;
        let executed = result.executed_transaction();
        let reference = executed.block_header().block_num();
        let expiration = executed.expiration_block_num();
        // Read the node's chain tip before the lookup, so a negative answer
        // covers every block up to it. The node's tip, not this client's sync
        // height, so a stalled executor sync cannot keep a settlement that is
        // past its expiration undecided forever.
        let lookup = async {
            let mut chain = self.miden_adapter.lock().await;
            let tip = chain.chain_tip().await?;
            let to = tip.min(expiration);
            let committed = chain
                .transaction_committed(self.solver_id, tx_id, reference, to)
                .await?;
            Ok::<_, ChainError>((committed, tip))
        };
        match lookup.await {
            Ok((committed, tip)) => Ok(node_outcome(committed, tip, expiration, resubmittable)),
            Err(error) => {
                tracing::warn!(%tx_id, %error, "node transaction lookup failed; retrying next tick");
                Ok(TxOutcome::Unknown { resubmittable })
            }
        }
    }

    /// Returns `true` only after a terminal database and matcher transition.
    async fn reconcile_settlement(&self, settlement: &mut PendingSettlement) -> ExecResult<bool> {
        match self.transaction_outcome(settlement).await? {
            TxOutcome::Committed { block } => {
                self.activate_confirmed_settlement(settlement, block).await
            }
            // Inputs return by nullifier: a parent someone else consumed is
            // retired, every other parent goes back to the matcher.
            // A refusal answered earlier in this run decides; a drop, an
            // expiry or a refusal from before a restart can't tell whether
            // the notes were known.
            TxOutcome::NeverCommits(cause) => {
                let answer = release_answer(cause, settlement.answer.as_ref());
                release_rejected_settlement(
                    &self.miden_adapter,
                    &self.pool,
                    settlement,
                    &self.book_tx,
                    cause,
                    answer,
                )
                .await
            }
            TxOutcome::Unknown { resubmittable } => {
                // The executor may have stopped after preparing but before the
                // node received the transaction. Resubmitting the same proven
                // transaction keeps its ID; the outcome is still read from it.
                let status = settlement.attempt.settlement_status()?;
                let retry_due = settlement
                    .retry_at
                    .is_none_or(|at| tokio::time::Instant::now() >= at);
                if resubmittable && status != SettlementStatus::Uncertain && retry_due {
                    settlement.retry_at = Some(tokio::time::Instant::now() + RECOVERY_RETRY_DELAY);
                    self.retry_recorded_transaction(settlement).await?;
                }
                Ok(false)
            }
        }
    }

    /// Our transaction committed: retire its parents and activate its remainders.
    /// A remainder may already be consumed by the time we confirm, so it is
    /// checked first; a consumed one keeps its FIFO slot but is never
    /// activated. Returns `false` (retry next tick) if that check fails.
    async fn activate_confirmed_settlement(
        &self,
        settlement: &PendingSettlement,
        commit_block: BlockNumber,
    ) -> ExecResult<bool> {
        // Held until the confirmation commits, so no executor sync runs in
        // between: a spend it saw before the remainder's row exists would
        // match nothing, and the store reports each spend once.
        let mut chain = self.miden_adapter.lock().await;
        let consumed_children = match remainders_spent(&mut *chain, &settlement.child_notes).await {
            Ok(Some(consumed)) => consumed,
            // Logged by `remainders_spent`, which knows why.
            Ok(None) => return Ok(false),
            Err(error) => {
                tracing::warn!(%error, "remainder check failed; confirming next tick");
                return Ok(false);
            }
        };
        let attempt_id = settlement.id_bytes().to_vec();
        let consumer = self.solver_id;
        let fills = settlement.fills.clone();
        let activated = self
            .pool
            .write_book_with(&self.book_tx, move |conn| {
                let confirmed = db::postgres_db::confirm_settlement_tx(
                    conn,
                    &attempt_id,
                    &consumed_children,
                    commit_block,
                    consumer,
                    Some(&fills),
                )?;
                Ok((confirmed.update, confirmed.activated_makers))
            })
            .await?;
        drop(chain);
        metrics::record_confirmed(settlement.taken_at_ms, crate::types::now_millis());
        for maker_id in activated {
            gateway_metrics::count_activation(maker_id, "settlement");
        }
        Ok(true)
    }

    /// A crash may occur after the PostgreSQL prepare write but before the client
    /// stores submission. Re-proving and submitting this *same* executed result
    /// retains its ID. A deliberate rejection is ambiguous if the first copy
    /// already landed, so it is quarantined rather than reactivating parents.
    async fn retry_recorded_transaction(
        &self,
        settlement: &mut PendingSettlement,
    ) -> ExecResult<()> {
        let attempt = &settlement.attempt;
        // `PendingSettlement::load` checked that this result has the stored ID.
        let result = TransactionResult::read_from(&mut SliceReader::new(&attempt.tx_result))?;
        let proven = match self.client.lock().await.prove_transaction(&result).await {
            Ok(proven) => proven,
            Err(error) => {
                metrics::record_failed_before_submit(
                    FailedStage::Prove,
                    matches!(error, ClientError::RpcError(_)),
                );
                tracing::warn!(tx_id = %result.id(), %error, "recovery proof failed; retrying later");
                return Ok(());
            }
        };
        let submission = self
            .client
            .lock()
            .await
            .submit_proven_transaction(proven, &result)
            .await;
        match submission {
            Ok(height) => {
                if let Err(error) = self
                    .client
                    .lock()
                    .await
                    .apply_transaction(&result, height)
                    .await
                {
                    tracing::warn!(tx_id = %result.id(), %error, "recovered submission accepted but local store update failed");
                }
            }
            Err(ClientError::SubmissionOutcomeUnknown { .. }) => {
                tracing::warn!(tx_id = %result.id(), "recovered submission still has no definite outcome");
            }
            Err(error @ ClientError::RpcError(_)) => {
                // This retry was rejected, but the original submission may have
                // been sent before a crash. Keep it reserved until its recorded
                // transaction expires; rejection of the retry cannot disprove the
                // original copy.
                metrics::record_refusal(
                    metrics::refusal_code(&error),
                    RefusalAttempt::Resubmission,
                );
                tracing::warn!(
                    tx_id = %result.id(),
                    error = %crate::ingest::client_error_detail(&error),
                    "recovery retry rejected; waiting for expiry"
                );
            }
            Err(error) => {
                let attempt_id = attempt.tx_id.clone();
                self.pool
                    .write(move |conn| {
                        db::postgres_db::mark_settlement_uncertain_tx(conn, &attempt_id)
                    })
                    .await?;
                settlement.mark_uncertain();
                tracing::error!(tx_id = %result.id(), %error,
                    "recorded transaction rejected; parents remain reserved for inspection");
            }
        }
        Ok(())
    }
}

/// Spawn the keystore **executor** OS thread: own `current_thread` runtime +
/// `LocalSet`; builds the executor client on-thread (so the `!Send` `Client`
/// never crosses a thread boundary), then runs the executor + the tagless
/// executor-sync task. The sync task discovers no notes (no tag
/// subscriptions). It keeps the executor client's reference block recent off
/// the critical path (the node rejects txs whose reference block is older
/// than its acceptance window), and retires our private remainders that its
/// store saw someone else spend. Submitting does NOT pull chain state — the
/// client optimistically applies its own tx — so consecutive settlements stay
/// consistent without a sync between them.
///
/// Returns the joinable thread handle plus a `oneshot::Receiver` that yields
/// `Ok(())` once the client is built and the tasks are spawned, or the build
/// error — so a startup failure surfaces at the caller's readiness gate
/// instead of dying silently in a detached thread.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_executor_thread(
    factory: Arc<dyn ClientFactory>,
    db_pool: DbPool,
    cancel: CancellationToken,
    solver_id: AccountId,
    exec_rx: mpsc::Receiver<ExecutionBatch>,
    book_tx: mpsc::Sender<BookUpdate>,
    stats_tx: watch::Sender<Arc<SettlementStats>>,
    sync_interval: Duration,
    verify_interval: Duration,
) -> anyhow::Result<(thread::JoinHandle<()>, crate::start::ClientReady)> {
    use anyhow::Context;
    let task_cancel = cancel.clone();
    crate::start::spawn_client_thread("executor-client", cancel, move || async move {
        let client = factory.build_executor().await.context("build_executor")?;
        let rpc = factory.rpc().context("build executor rpc")?;
        let shared: Arc<Mutex<Client<FilesystemKeyStore>>> = Arc::new(Mutex::new(client));
        let adapter: Arc<Mutex<dyn MidenClient>> = Arc::new(Mutex::new(MidenClientAdapter {
            client: shared.clone(),
            rpc,
        }));
        // Miden 0.16 seals transaction inputs against synced chain headers, so
        // an unsynced client can't submit. Sync once before accepting batches;
        // the periodic sync task below sleeps before its first tick.
        let first = adapter
            .lock()
            .await
            .sync_state()
            .await
            .context("initial executor sync")?;
        let mut external = ExternalSpends::default();
        external
            .report(&adapter, &db_pool, &book_tx, &first.consumed_notes)
            .await;
        match adapter.lock().await.fee_parameters().await {
            Ok(Some((faucet, base_fee))) => {
                tracing::info!(fee_faucet = %faucet, base_fee, "chain fee parameters");
            }
            Ok(None) => {}
            Err(e) => tracing::warn!(error = %e, "could not read chain fee parameters at boot"),
        }

        let (sync_pool, sync_book_tx) = (db_pool.clone(), book_tx.clone());
        let executor = tokio::task::spawn_local(run_executor(
            shared.clone(),
            adapter.clone(),
            solver_id,
            db_pool,
            exec_rx,
            book_tx,
            stats_tx,
            verify_interval,
            task_cancel.clone(),
        ));
        let sync = tokio::task::spawn_local(async move {
            // Claim funds sent while the solver was down (a new account's first
            // claim also deploys it), then again after every successful sync.
            // Claiming here, not before readiness, keeps a slow proof from
            // delaying startup. A failed claim backs off.
            let mut claim_retry_at = claim_or_back_off(&shared, &adapter, solver_id).await;
            loop {
                tokio::select! {
                    _ = task_cancel.cancelled() => break,
                    _ = tokio::time::sleep(sync_interval) => {
                        let sync = adapter.lock().await.sync_state().await;
                        let sync = match sync {
                            Ok(sync) => sync,
                            Err(e) => {
                                tracing::warn!(error = %e, "executor-client tagless sync failed; will retry next tick");
                                continue;
                            }
                        };
                        external
                            .report(&adapter, &sync_pool, &sync_book_tx, &sync.consumed_notes)
                            .await;
                        if claim_retry_at.is_some_and(|at| tokio::time::Instant::now() < at) {
                            continue;
                        }
                        claim_retry_at = claim_or_back_off(&shared, &adapter, solver_id).await;
                    }
                }
            }
        });
        Ok(vec![("executor", executor), ("executor-sync", sync)])
    })
}

#[cfg(test)]
mod claim_tests {
    use super::*;
    use crate::types::FilledNote;
    use miden_protocol::asset::{AssetAmount, FungibleAsset};
    use miden_protocol::crypto::rand::{FeltRng, RandomCoin};
    use miden_protocol::note::{NoteId, NoteType};
    use miden_protocol::testing::account_id::{
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
        ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE,
    };
    use miden_protocol::Word;
    use miden_standards::note::PswapNoteStorage;

    const BASE_FEE: u32 = 7;

    #[test]
    fn rpc_rejection_is_not_an_unknown_submission() {
        let error = ClientError::RpcError(miden_client::rpc::RpcError::InvalidNodeEndpoint(
            "mock rejection".to_string(),
        ));
        assert!(!submission_outcome_is_unknown(&error));
    }

    fn fee_faucet() -> AccountId {
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap()
    }

    fn other_faucet() -> AccountId {
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into().unwrap()
    }

    /// A public P2ID note paying the solver `amount` of `faucet`.
    fn p2id(faucet: AccountId, amount: u64, rng: &mut RandomCoin) -> Note {
        P2idNote::builder()
            .sender(faucet)
            .target(
                ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE
                    .try_into()
                    .unwrap(),
            )
            .assets(vec![FungibleAsset::new(faucet, amount).unwrap()])
            .note_type(NoteType::Public)
            .generate_serial_number(rng)
            .build()
            .unwrap()
            .into()
    }

    fn ids(notes: &[Note]) -> Vec<NoteId> {
        notes.iter().map(Note::id).collect()
    }

    fn spend_ids(count: usize) -> Vec<NoteId> {
        let mut rng = RandomCoin::new(Word::from([7u32, 0, 0, 0]));
        (0..count)
            .map(|_| p2id(fee_faucet(), 1, &mut rng).id())
            .collect()
    }

    #[test]
    fn an_unmatched_spend_waits_thirty_minutes_then_is_given_up() {
        let [a, b] = spend_ids(2)[..] else {
            unreachable!()
        };
        let start = Instant::now();
        let mut spends = ExternalSpends::default();
        assert_eq!(spends.admit(&[a], start), 0);
        // Seen again later: it keeps its first time.
        let almost = start + UNMATCHED_SPEND_TTL - Duration::from_secs(1);
        assert_eq!(spends.admit(&[a, b], almost), 0);
        assert_eq!(spends.waiting.len(), 2);
        // At 30 minutes the first is given up; the second still waits.
        assert_eq!(spends.admit(&[], start + UNMATCHED_SPEND_TTL), 1);
        assert_eq!(spends.waiting.keys().copied().collect::<Vec<_>>(), vec![b]);
    }

    #[test]
    fn over_the_cap_the_oldest_spends_go_first() {
        let ids = spend_ids(3);
        let start = Instant::now();
        let mut spends = ExternalSpends::default();
        for (age, id) in ids.iter().enumerate() {
            let at = start + Duration::from_secs(age as u64);
            assert_eq!(spends.admit_capped(&[*id], at, 2), usize::from(age == 2));
        }
        let mut kept: Vec<NoteId> = spends.waiting.keys().copied().collect();
        kept.sort();
        let mut newest = ids[1..].to_vec();
        newest.sort();
        assert_eq!(kept, newest);
    }

    #[test]
    fn executor_rechecks_surplus_before_and_after_splitting() {
        let base = fee_faucet();
        let quote = other_faucet();
        let solver_id = ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE
            .try_into()
            .unwrap();
        let mut rng = RandomCoin::new(Word::default());
        let creator =
            miden_protocol::testing::account_id::ACCOUNT_ID_REGULAR_PUBLIC_ACCOUNT_IMMUTABLE_CODE
                .try_into()
                .unwrap();
        let mut make_note = |offered, requested| -> Note {
            let storage = PswapNoteStorage::builder()
                .min_requested_asset(requested)
                .min_fill_step(AssetAmount::new(1).unwrap())
                .creator_account_id(creator)
                .build();
            PswapNote::builder()
                .sender(solver_id)
                .storage(storage)
                .serial_number(rng.draw_word())
                .note_type(NoteType::Public)
                .offered_asset(offered)
                .build()
                .unwrap()
                .into()
        };
        let seller = make_note(
            FungibleAsset::new(base, 11).unwrap(),
            FungibleAsset::new(quote, 18).unwrap(),
        );
        let buyer = make_note(
            FungibleAsset::new(quote, 22).unwrap(),
            FungibleAsset::new(base, 10).unwrap(),
        );
        let batch = ExecutionBatch {
            group_ends: Vec::new(),
            filled_notes: [(seller, 20), (buyer, 10)]
                .into_iter()
                .enumerate()
                .map(|(index, (note, requested_filled))| FilledNote {
                    note_id: note.id(),
                    priority_seq: index as u64 + 1,
                    requested_filled,
                    note: Arc::new(note),
                    arrival_unix: 1,
                })
                .collect(),
        };
        let components = BatchComponents::prepare(&batch, solver_id).unwrap();
        assert_eq!(components.inputs.len(), 2);
        for (input, filled) in components.inputs.iter().zip(&batch.filled_notes) {
            assert_eq!(input.note.id(), filled.note_id);
            assert!(input.remainder.is_none());
        }
        let sources = batch.book_orders();
        for (source, filled) in sources.iter().zip(&batch.filled_notes) {
            assert_eq!(source.id(), filled.note_id);
            assert_eq!(source.priority_seq, filled.priority_seq);
            assert!(Arc::ptr_eq(&source.note, &filled.note));
        }
        let residual: HashMap<_, _> = components
            .surplus_assets
            .into_iter()
            .filter_map(|asset| {
                asset
                    .as_fungible()
                    .map(|fungible| (fungible.faucet_id(), fungible.amount().as_u64()))
            })
            .collect();
        assert_eq!(residual.get(&base), Some(&1));
        assert_eq!(residual.get(&quote), Some(&2));

        let mut partial = batch.clone();
        partial.filled_notes[0].requested_filled = 9;
        partial.filled_notes[1].requested_filled = 5;
        let components = BatchComponents::prepare(&partial, solver_id).unwrap();
        assert_eq!(components.expected_output_recipients.len(), 4);
        for input in &components.inputs {
            let remainder = input.remainder.as_ref().unwrap();
            assert_ne!(remainder.id(), input.note.id());
            assert_ne!(input.payback_id, remainder.id());
        }

        let mut insolvent = batch.clone();
        insolvent.filled_notes[0].requested_filled = 23;
        assert!(BatchComponents::prepare(&insolvent, solver_id).is_err());

        // Cross the transaction bound with independently solvent groups of
        // real, distinct PSWAP notes, not just synthetic note-count metadata.
        let mut combined = ExecutionBatch {
            filled_notes: Vec::new(),
            group_ends: Vec::new(),
        };
        for _ in 0..=MAX_SETTLEMENT_INPUTS / 2 {
            let seller = make_note(
                FungibleAsset::new(base, 11).unwrap(),
                FungibleAsset::new(quote, 18).unwrap(),
            );
            let buyer = make_note(
                FungibleAsset::new(quote, 22).unwrap(),
                FungibleAsset::new(base, 10).unwrap(),
            );
            for (note, payment) in [(seller, 20), (buyer, 10)] {
                combined.filled_notes.push(FilledNote {
                    note_id: note.id(),
                    priority_seq: combined.filled_notes.len() as u64 + 1,
                    requested_filled: payment,
                    note: Arc::new(note),
                    arrival_unix: 1,
                });
            }
            combined.group_ends.push(combined.filled_notes.len());
        }
        let transactions = split_batch(&mut combined).unwrap();
        assert_eq!(transactions.len(), 2);
        for tx in transactions {
            let components = BatchComponents::prepare(&tx, solver_id).unwrap();
            assert!(components.inputs.len() <= miden_protocol::MAX_INPUT_NOTES_PER_TX);
            assert!(
                components.expected_output_recipients.len()
                    < miden_protocol::MAX_OUTPUT_NOTES_PER_TX
            );
        }
    }

    fn sized_batch(group_sizes: &[usize]) -> ExecutionBatch {
        let mut group_ends = Vec::new();
        let mut filled_notes = Vec::new();
        let mut rng = RandomCoin::new(Word::default());
        for &size in group_sizes {
            for _ in 0..size {
                let index = filled_notes.len() as u64 + 1;
                let note = Arc::new(p2id(fee_faucet(), 1, &mut rng));
                filled_notes.push(FilledNote {
                    note_id: note.id(),
                    priority_seq: index,
                    requested_filled: 1,
                    note,
                    arrival_unix: 1,
                });
            }
            group_ends.push(filled_notes.len());
        }
        ExecutionBatch {
            filled_notes,
            group_ends,
        }
    }

    #[test]
    fn executor_splits_all_five_pairs_without_splitting_counterparties() {
        let group_size = crate::clearing::ClearingConfig::default().max_orders_per_side * 2;
        let mut batch = sized_batch(&[group_size; 5]);
        let expected: Vec<_> = batch.filled_notes.iter().map(|note| note.note_id).collect();
        let transactions = split_batch(&mut batch).unwrap();
        assert!(transactions.len() > 1);
        for tx in &transactions {
            assert!(tx.filled_notes.len() <= MAX_SETTLEMENT_INPUTS);
            assert_eq!(tx.filled_notes.len() % group_size, 0);
        }
        assert_eq!(
            transactions
                .iter()
                .flat_map(|tx| tx.filled_notes.iter().map(|note| note.note_id))
                .collect::<Vec<_>>(),
            expected
        );
        assert!(batch.filled_notes.is_empty());
    }

    #[test]
    fn executor_packs_small_pairs_together_and_preserves_legacy_batches() {
        for grouped in [true, false] {
            let mut batch = sized_batch(&[2, 2, 2]);
            if !grouped {
                batch.group_ends.clear();
            }
            let transactions = split_batch(&mut batch).unwrap();
            assert_eq!(transactions.len(), 1);
            assert_eq!(transactions[0].filled_notes.len(), 6);
        }
    }

    #[test]
    fn a_failed_transaction_splits_back_into_its_pair_groups() {
        let mut batch = sized_batch(&[2, 4, 2]);
        let expected: Vec<_> = batch.filled_notes.iter().map(|note| note.note_id).collect();
        let transactions = split_batch(&mut batch).unwrap();
        assert_eq!(transactions.len(), 1);
        assert_eq!(transactions[0].group_ends, vec![2, 6, 8]);

        let groups = pair_groups(transactions.into_iter().next().unwrap());
        assert_eq!(
            groups
                .iter()
                .map(|group| group.filled_notes.len())
                .collect::<Vec<_>>(),
            vec![2, 4, 2]
        );
        assert_eq!(
            groups
                .iter()
                .flat_map(|group| group.filled_notes.iter().map(|note| note.note_id))
                .collect::<Vec<_>>(),
            expected
        );
        // A single group is not split further.
        let single = groups.into_iter().next().unwrap();
        assert_eq!(pair_groups(single).len(), 1);
    }

    #[test]
    fn failing_orders_are_held_with_a_growing_delay_until_they_settle() {
        let batch = sized_batch(&[2]);
        let start = Instant::now();
        let mut failed = FailedHolds::default();

        assert_eq!(failed.hold(batch.book_orders(), start), FAILED_HOLD);
        assert!(
            failed.take_due(start).is_empty(),
            "held, not returned at once"
        );
        assert_eq!(failed.take_due(start + FAILED_HOLD).len(), 2);

        // Failing again doubles the hold; a settled note starts over.
        let again = start + FAILED_HOLD;
        assert_eq!(failed.hold(batch.book_orders(), again), FAILED_HOLD * 2);
        assert_eq!(failed.take_due(again + FAILED_HOLD * 2).len(), 2);
        failed.settled(&batch);
        assert_eq!(failed.hold(batch.book_orders(), again), FAILED_HOLD);

        // The hold never grows past its cap.
        for _ in 0..20 {
            failed.hold(batch.book_orders(), again);
        }
        assert_eq!(failed.hold(batch.book_orders(), again), MAX_FAILED_HOLD);
    }

    #[test]
    fn executor_rejects_invalid_boundaries_without_losing_notes() {
        for ends in [vec![2, 2], vec![2, 5], vec![2], vec![0, 4]] {
            let mut batch = sized_batch(&[2, 2]);
            batch.group_ends = ends;
            assert!(split_batch(&mut batch).is_err());
            assert_eq!(batch.filled_notes.len(), 4);
        }
        let mut oversized = sized_batch(&[MAX_SETTLEMENT_INPUTS + 1]);
        assert!(split_batch(&mut oversized).is_err());
        assert_eq!(oversized.filled_notes.len(), MAX_SETTLEMENT_INPUTS + 1);
    }

    /// Only notes carrying at least one settlement's worst-case fee in the fee
    /// asset are claimed, so dust can't drain the solver through claim fees.
    #[test]
    fn claims_only_notes_worth_their_claim_fee() {
        let mut rng = RandomCoin::new(Word::default());
        let need = u64::from(BASE_FEE) * FEE_HEADROOM_MULTIPLIER;
        let enough = p2id(fee_faucet(), need, &mut rng);
        let dust = p2id(fee_faucet(), need - 1, &mut rng);
        let no_fee_asset = p2id(other_faucet(), 1_000_000, &mut rng);

        let picked = select_claimable(
            vec![enough.clone(), dust, no_fee_asset],
            Some((fee_faucet(), BASE_FEE)),
        );

        assert_eq!(ids(&picked), vec![enough.id()]);
    }

    /// With no fee to pay (or no fee parameters reported), every incoming P2ID
    /// qualifies.
    #[test]
    fn a_fee_free_chain_claims_every_incoming_note() {
        let mut rng = RandomCoin::new(Word::default());
        let notes = vec![
            p2id(fee_faucet(), 1, &mut rng),
            p2id(other_faucet(), 1, &mut rng),
        ];

        assert_eq!(
            select_claimable(notes.clone(), Some((fee_faucet(), 0))).len(),
            2
        );
        assert_eq!(select_claimable(notes, None).len(), 2);
    }

    /// Time-locked notes are left for a later tick instead of failing the claim.
    #[test]
    fn only_notes_spendable_now_are_claimed() {
        use miden_protocol::block::BlockNumber;
        assert!(spendable_now(&NoteConsumptionStatus::Consumable));
        assert!(spendable_now(
            &NoteConsumptionStatus::ConsumableWithAuthorization
        ));
        assert!(!spendable_now(&NoteConsumptionStatus::ConsumableAfter(
            BlockNumber::from(10_u32)
        )));
        assert!(!spendable_now(
            &NoteConsumptionStatus::UnconsumableConditions
        ));
        assert!(!spendable_now(&NoteConsumptionStatus::NeverConsumable(
            "not for us".into()
        )));
    }

    #[test]
    fn claims_are_capped_per_transaction() {
        let mut rng = RandomCoin::new(Word::default());
        let notes: Vec<Note> = (0..MAX_CLAIM_NOTES + 5)
            .map(|_| p2id(fee_faucet(), 1_000_000, &mut rng))
            .collect();

        assert_eq!(
            select_claimable(notes, Some((fee_faucet(), BASE_FEE))).len(),
            MAX_CLAIM_NOTES
        );
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use crate::db::postgres_models::NewOrderRow;
    use crate::db::postgres_schema::{orders, settlement_attempts};
    use crate::db::postgres_test::TestDb;
    use crate::ingest::tests::MockMidenClient;
    use crate::types::OrderStatus;
    use anyhow::Result;
    use diesel::prelude::*;
    use miden_protocol::asset::AssetAmount;
    use miden_protocol::note::NoteType;
    use miden_protocol::testing::account_id::{
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
        ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE,
        ACCOUNT_ID_REGULAR_PUBLIC_ACCOUNT_IMMUTABLE_CODE,
    };
    use miden_protocol::Word;
    use miden_standards::note::PswapNoteStorage;

    /// A chain mock whose nullifier lookup reports every note in `notes` as
    /// consumed (or none), or fails.
    fn chain(notes: &[Note], consumed: bool, fail_lookup: bool) -> Arc<Mutex<dyn MidenClient>> {
        let mut mock = MockMidenClient::new();
        if consumed {
            mock.mark_consumed_silent(notes.iter().map(Note::id).collect());
        }
        mock.fail_consumed_check = fail_lookup;
        Arc::new(Mutex::new(mock))
    }

    fn parent_note() -> Result<Note> {
        parent_note_with(Word::default())
    }

    fn parent_note_with(serial: Word) -> Result<Note> {
        let creator = ACCOUNT_ID_REGULAR_PUBLIC_ACCOUNT_IMMUTABLE_CODE.try_into()?;
        let sender = ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE.try_into()?;
        let offered = ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into()?;
        let requested = ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into()?;
        let storage = PswapNoteStorage::builder()
            .min_requested_asset(FungibleAsset::new(requested, 10)?)
            .min_fill_step(AssetAmount::new(1)?)
            .creator_account_id(creator)
            .build();
        Ok(PswapNote::builder()
            .sender(sender)
            .storage(storage)
            .serial_number(serial)
            .note_type(NoteType::Public)
            .offered_asset(FungibleAsset::new(offered, 11)?)
            .build()?
            .into())
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn rejected_settlement_release_uses_nullifier_evidence_before_book_update() -> Result<()>
    {
        for (consumed, fail_lookup, expected_status) in [
            (false, false, "active"),
            (true, false, "onchain_nullified"),
            (false, true, "settling"),
        ] {
            let test_db = TestDb::new().await?;
            let pool = test_db.pool.clone();
            let parent = parent_note()?;
            let parent_id = parent.id();
            let tx_id = TransactionId::new(
                Word::default(),
                Word::default(),
                Word::default(),
                Word::default(),
            );
            let attempt = SettlementAttemptRow {
                tx_id: tx_id.to_bytes().to_vec(),
                tx_result: vec![1],
                status: SettlementStatus::Prepared.as_str().into(),
            };
            let attempt_for_write = attempt.clone();
            let order_row = NewOrderRow::ingested(&parent, 1)?;
            let input = SettlementInputRow {
                tx_id: attempt.tx_id.clone(),
                parent_note_id: parent_id.to_bytes().to_vec(),
                child_note_id: None,
                child_note_data: None,
                fill_amount: None,
            };
            pool.write(move |conn| {
                db::postgres_db::insert_orders_batch_tx(conn, &[order_row], 1)?;
                db::postgres_db::prepare_settlement_tx(conn, &attempt_for_write, &[input], None)?;
                db::postgres_db::mark_settlement_rejected_tx(conn, &attempt_for_write.tx_id)
            })
            .await?;

            let mut rejected_attempt = attempt;
            rejected_attempt.status = SettlementStatus::Rejected.as_str().into();
            let settlement = PendingSettlement {
                tx_id,
                attempt: rejected_attempt,
                parent_notes: vec![parent],
                fills: Arc::default(),
                child_notes: Vec::new(),
                answer: None,
                retry_at: None,
                taken_at_ms: 0,
            };
            let adapter = chain(&settlement.parent_notes, consumed, fail_lookup);
            let (book_tx, mut book_rx) = mpsc::channel(1);
            let counted = || {
                let bounced = metrics::bounced()
                    .find(|(cause, _)| *cause == "dropped")
                    .map_or(0, |(_, count)| count);
                // Only the `false` label: a metrics unit test records a
                // drop with an unconfirmed input in the same process.
                let dropped = metrics::dropped()
                    .find(|(unconfirmed, _)| *unconfirmed == "false")
                    .map_or(0, |(_, count)| count);
                (dropped, bounced)
            };
            let before = counted();
            let resolved = release_rejected_settlement(
                &adapter,
                &pool,
                &settlement,
                &book_tx,
                ReleaseCause::Dropped,
                NodeAnswer::Unclear,
            )
            .await?;
            assert_eq!(resolved, !fail_lookup);
            // A drop counts once its release commits, with the inputs it
            // returned; a failed lookup counts nothing.
            let expected = if fail_lookup {
                before
            } else {
                (before.0 + 1, before.1 + u64::from(!consumed))
            };
            assert_eq!(counted(), expected);

            let parent_bytes = parent_id.to_bytes().to_vec();
            let (status, unresolved) = pool
                .read(move |conn| {
                    let status = orders::table
                        .find(parent_bytes)
                        .select(orders::status)
                        .first::<String>(conn)?;
                    let unresolved = settlement_attempts::table.count().get_result::<i64>(conn)?;
                    Ok((status, unresolved))
                })
                .await?;
            assert_eq!(status, expected_status);
            assert_eq!(unresolved, i64::from(fail_lookup));
            if fail_lookup {
                assert!(book_rx.try_recv().is_err());
            } else {
                let update = book_rx.try_recv()?;
                assert_eq!(update.active.len(), usize::from(!consumed));
                assert_eq!(update.removed.len(), usize::from(consumed));
                // Releasing an attempt that is already resolved counts nothing.
                let again = release_rejected_settlement(
                    &adapter,
                    &pool,
                    &settlement,
                    &book_tx,
                    ReleaseCause::Dropped,
                    NodeAnswer::Unclear,
                )
                .await?;
                assert!(again);
                assert_eq!(counted(), expected);
            }
        }
        Ok(())
    }

    fn tagged(tag: usize) -> ExecutionBatch {
        ExecutionBatch {
            filled_notes: Vec::new(),
            group_ends: vec![tag],
        }
    }

    fn tags(batches: &[ExecutionBatch]) -> Vec<usize> {
        batches.iter().map(|batch| batch.group_ends[0]).collect()
    }

    #[test]
    fn verification_holds_the_failed_tick_and_retries_it_in_order() {
        let mut verification = Verification::default();
        assert!(verification.take_retries().is_empty());

        // Pausing on transaction 1 holds it and the rest of its tick.
        verification.pause([tagged(1), tagged(2), tagged(3)]);
        assert!(verification.active);
        assert!(
            verification.take_retries().is_empty(),
            "nothing runs while verifying"
        );

        verification.resume();
        assert_eq!(tags(&verification.take_retries()), vec![1, 2, 3]);
        assert!(
            verification.take_retries().is_empty(),
            "retried exactly once"
        );

        // An unreturned give-back pauses without retrying anything.
        verification.pause(std::iter::empty());
        assert!(verification.active);
        verification.resume();
        assert!(verification.take_retries().is_empty());
    }

    #[test]
    fn node_outcome_waits_until_the_validity_window_has_passed() {
        let expiration = BlockNumber::from(100_u32);
        assert_eq!(
            node_outcome(
                Some(BlockNumber::from(40_u32)),
                BlockNumber::from(50_u32),
                expiration,
                true
            ),
            TxOutcome::Committed {
                block: BlockNumber::from(40_u32)
            }
        );
        assert_eq!(
            node_outcome(None, BlockNumber::from(100_u32), expiration, true),
            TxOutcome::Unknown {
                resubmittable: true
            },
            "still valid in its expiration block"
        );
        assert_eq!(
            node_outcome(None, BlockNumber::from(101_u32), expiration, false),
            TxOutcome::NeverCommits(ReleaseCause::Dropped),
            "recorded locally: the node had accepted it"
        );
        assert_eq!(
            node_outcome(None, BlockNumber::from(101_u32), expiration, true),
            TxOutcome::NeverCommits(ReleaseCause::Expired),
            "never recorded: it may never have reached the node"
        );
    }

    #[test]
    fn a_release_uses_only_this_runs_refusal_answer() {
        let named = NodeAnswer::UnknownNotes(Default::default());
        assert_eq!(release_answer(ReleaseCause::Refused, Some(&named)), named);
        assert_eq!(
            release_answer(ReleaseCause::Refused, Some(&NodeAnswer::NotSent)),
            NodeAnswer::NotSent
        );
        // A refused attempt reloaded after a restart lost its answer.
        assert_eq!(
            release_answer(ReleaseCause::Refused, None),
            NodeAnswer::Unclear
        );
        for cause in [ReleaseCause::Dropped, ReleaseCause::Expired] {
            assert_eq!(release_answer(cause, None), NodeAnswer::Unclear);
            assert_eq!(
                release_answer(cause, Some(&NodeAnswer::AccountMismatch)),
                NodeAnswer::Unclear
            );
        }
    }

    #[test]
    fn the_local_record_decides_commits_and_definite_discards() {
        let committed = TransactionStatus::Committed {
            block_number: BlockNumber::from(7_u32),
            commit_timestamp: 0,
        };
        assert_eq!(
            recorded_outcome(Some(&committed)),
            Some(TxOutcome::Committed {
                block: BlockNumber::from(7_u32)
            })
        );
        for cause in [
            DiscardCause::Expired,
            DiscardCause::InputConsumed,
            DiscardCause::Superseded,
        ] {
            assert_eq!(
                recorded_outcome(Some(&TransactionStatus::Discarded(cause))),
                Some(TxOutcome::NeverCommits(ReleaseCause::Dropped)),
                "{cause}: recorded, so the node had accepted it"
            );
        }
        for status in [
            TransactionStatus::Discarded(DiscardCause::Stale),
            TransactionStatus::Discarded(DiscardCause::DiscardedInitialState),
            TransactionStatus::Pending,
        ] {
            assert_eq!(
                recorded_outcome(Some(&status)),
                None,
                "{status:?}: ask the node"
            );
        }
        assert_eq!(recorded_outcome(None), None, "no record: ask the node");
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn release_held_returns_live_orders_and_retires_consumed_ones() -> Result<()> {
        for (consumed, fail_lookup) in [(false, false), (true, false), (false, true)] {
            let test_db = TestDb::new().await?;
            let pool = test_db.pool.clone();
            let notes = [
                parent_note_with(Word::from([1_u32, 0, 0, 0]))?,
                parent_note_with(Word::from([2_u32, 0, 0, 0]))?,
            ];
            let rows: Vec<_> = notes
                .iter()
                .map(|note| NewOrderRow::ingested(note, 1))
                .collect::<crate::db::DbResult<_>>()?;
            pool.write(move |conn| {
                db::postgres_db::insert_orders_batch_tx(conn, &rows, 1)?;
                Ok(())
            })
            .await?;
            let mut held: Vec<_> = notes
                .iter()
                .map(|note| BookOrder {
                    priority_seq: 1,
                    arrival_unix: 1,
                    note: Arc::new(note.clone()),
                    maker: None,
                })
                .collect();
            let adapter = chain(&notes, consumed, fail_lookup);
            let (book_tx, mut book_rx) = mpsc::channel(1);

            let released = release_held(&adapter, &pool, &book_tx, &mut held).await;
            if fail_lookup {
                assert!(released.is_err());
                assert_eq!(held.len(), 2, "kept for the next verification tick");
                assert!(book_rx.try_recv().is_err());
                continue;
            }
            released?;
            assert!(held.is_empty());
            let update = book_rx.try_recv()?;
            let expected_status = if consumed {
                assert_eq!(update.removed.len(), 2);
                assert!(update.active.is_empty());
                OrderStatus::OnchainNullified
            } else {
                assert_eq!(update.active.len(), 2);
                OrderStatus::Active
            };
            let statuses = pool
                .read(|conn| Ok(orders::table.select(orders::status).load::<String>(conn)?))
                .await?;
            assert!(statuses
                .iter()
                .all(|status| status == expected_status.as_str()));
        }
        Ok(())
    }
}
