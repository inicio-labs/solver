//! The solver's order link thread. For each configured quote host it
//! connects, says hello, and serves the host's wallet orders: each request's
//! note is checked here (so hostile bytes never reach the door), handed to
//! the wallet order door without waiting for room, and its answer written
//! back. A
//! link that fails or goes quiet reconnects with backoff; a task that panics
//! is restarted. The thread is outside the solver's shutdown join: nothing a
//! quote host does can stop the solver.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use miden_protocol::account::AccountId;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Semaphore};
use tokio_util::sync::CancellationToken;

use super::proto::{self, link_frame::Kind};
use super::{answer_to_wire, frame, retry_answer, HEARTBEAT, MAX_FRAME_BYTES, MAX_WAIT, SILENCE};
use crate::quote_feed::wire::{self, Decoder};
use crate::wallet_order::check_structure;
use crate::wallet_order::door::{DoorAnswer, DoorRequest, Retry};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const BACKOFF_MIN: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// A link that keeps failing is warned about this often at most.
const WARN_EVERY: Duration = Duration::from_secs(60);
/// Requests one link may have in the solver at once; more are told to retry.
const IN_FLIGHT_MAX: usize = 32;
/// Frames waiting to be written; a link this far behind is dropped.
const OUTBOX: usize = 128;

/// What the link needs.
#[derive(Clone)]
pub struct Linking {
    /// Quote hosts as `name:port`, resolved on every attempt.
    pub endpoints: Vec<String>,
    /// The hello every link of this process sends.
    pub hello: proto::LinkHello,
    pub solver_id: AccountId,
    /// The wallet order door.
    pub door: mpsc::Sender<DoorRequest>,
}

/// Start the link thread. Its runtime is built first, so a solver that
/// cannot run the link fails startup instead of running with wallet orders
/// silently off.
pub fn spawn_order_link_thread(linking: Linking, cancel: CancellationToken) -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    std::thread::Builder::new()
        .name("order-link".into())
        .spawn(move || runtime.block_on(run(linking, cancel)))?;
    Ok(())
}

/// One task per endpoint until cancelled.
pub async fn run(linking: Linking, cancel: CancellationToken) {
    let linking = Arc::new(linking);
    let tasks: Vec<_> = linking
        .endpoints
        .iter()
        .cloned()
        .map(|endpoint| tokio::spawn(keep_linked(linking.clone(), endpoint, cancel.clone())))
        .collect();
    for task in tasks {
        let _ = task.await;
    }
}

/// Keep one endpoint linked: reconnect after a failure or a panic.
async fn keep_linked(linking: Arc<Linking>, endpoint: String, cancel: CancellationToken) {
    let mut backoff = BACKOFF_MIN;
    // A link that keeps failing (refused, another network, a closed port)
    // shows at the default log level, once a minute at most.
    let mut warned: Option<tokio::time::Instant> = None;
    let mut failures: u32 = 0;
    while !cancel.is_cancelled() {
        let started = tokio::time::Instant::now();
        // Its own task, so a panic ends this attempt, not the thread.
        let attempt = tokio::spawn(link_once(linking.clone(), endpoint.clone(), cancel.clone()));
        match attempt.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                failures += 1;
                if warned.is_none_or(|at| at.elapsed() >= WARN_EVERY) {
                    tracing::warn!(%endpoint, %error, failures, "order link down; reconnecting");
                    warned = Some(tokio::time::Instant::now());
                } else {
                    tracing::debug!(%endpoint, %error, "order link closed");
                }
            }
            Err(error) => {
                tracing::error!(%endpoint, %error, "order link task failed; restarting it")
            }
        }
        if started.elapsed() > BACKOFF_MAX {
            // It was up for a while: start again from the shortest wait.
            backoff = BACKOFF_MIN;
            failures = 0;
            warned = None;
        }
        // Jitter, like the feed's: hosts restarted together do not see every
        // solver come back at the same instant.
        let jitter = rand::random_range(0.75..=1.0);
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(backoff.mul_f64(jitter)) => {}
        }
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

async fn link_once(
    linking: Arc<Linking>,
    endpoint: String,
    cancel: CancellationToken,
) -> io::Result<()> {
    let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&endpoint))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect timed out"))??;
    stream.set_nodelay(true)?;
    tracing::info!(%endpoint, "order link connected");
    let (mut read, mut write) = stream.into_split();
    let (outbox, mut queued) = mpsc::channel::<proto::LinkFrame>(OUTBOX);
    outbox
        .try_send(frame(Kind::Hello(linking.hello.clone())))
        .expect("an empty outbox has room");

    let writer = async move {
        let mut beat = tokio::time::interval(HEARTBEAT);
        let mut bytes = Vec::new();
        loop {
            let next = tokio::select! {
                next = queued.recv() => match next {
                    Some(next) => next,
                    None => return Ok::<(), io::Error>(()),
                },
                _ = beat.tick() => frame(Kind::Heartbeat(proto::LinkHeartbeat {})),
            };
            bytes.clear();
            wire::encode(&next, &mut bytes);
            write.write_all(&bytes).await?;
        }
    };

    let in_flight = Arc::new(Semaphore::new(IN_FLIGHT_MAX));
    let reader = async {
        let mut decoder = Decoder::<proto::LinkFrame>::with_limit(MAX_FRAME_BYTES);
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            let read = tokio::time::timeout(SILENCE, read.read(&mut buf))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "quote host went quiet"))??;
            if read == 0 {
                return Err::<(), io::Error>(io::ErrorKind::UnexpectedEof.into());
            }
            decoder.push(&buf[..read]);
            while let Some(next) = decoder
                .next_frame()
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?
            {
                if let Some(Kind::Request(request)) = next.kind {
                    serve(&linking, request, &outbox, &in_flight);
                }
            }
        }
    };

    tokio::select! {
        _ = cancel.cancelled() => Ok(()),
        result = writer => result,
        result = reader => result,
    }
}

/// Answer one request without blocking the reader.
fn serve(
    linking: &Arc<Linking>,
    request: proto::NoteRequest,
    outbox: &mpsc::Sender<proto::LinkFrame>,
    in_flight: &Arc<Semaphore>,
) {
    let number = request.number;
    let reply_to = outbox.clone();
    let send = move |answer: proto::NoteAnswer| {
        // A full outbox means a dead link; the host times the request out.
        let _ = reply_to.try_send(frame(Kind::Answer(answer)));
    };
    let Ok(permit) = in_flight.clone().try_acquire_owned() else {
        send(retry_answer(number, Retry::Busy, Duration::from_secs(1)));
        return;
    };
    // Checked here, under catch_unwind, so bytes from the quote host never
    // reach the door's thread unchecked.
    let solver_id = linking.solver_id;
    let checked = std::panic::catch_unwind(|| check_structure(&request.note, solver_id));
    match checked {
        Ok(Ok(_)) => {}
        Ok(Err(invalid)) => {
            send(answer_to_wire(number, &DoorAnswer::Invalid(invalid.code())));
            return;
        }
        Err(_) => {
            send(answer_to_wire(number, &DoorAnswer::Invalid("not_a_note")));
            return;
        }
    }
    let wait = Duration::from_millis(u64::from(request.wait_ms)).min(MAX_WAIT);
    let deadline = tokio::time::Instant::now() + wait;
    let (reply, answer) = oneshot::channel();
    let handed = linking.door.try_send(DoorRequest {
        note: request.note,
        deadline,
        reply,
    });
    match handed {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(_)) => {
            send(retry_answer(number, Retry::Busy, Duration::from_secs(1)));
            return;
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            send(retry_answer(
                number,
                Retry::Unavailable,
                Duration::from_secs(5),
            ));
            return;
        }
    }
    tokio::spawn(async move {
        let _permit = permit;
        // Past the deadline the host has answered the wallet: nothing to send.
        if let Ok(Ok(answer)) = tokio::time::timeout_at(deadline, answer).await {
            send(answer_to_wire(number, &answer));
        }
    });
}
