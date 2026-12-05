//! The quote host's end of the order link. The solver connects here; the
//! host keeps one link, chosen by the feed's session rule (a lower owner
//! epoch is refused while the current link is up, and taken once it is
//! gone: the database's epoch can go back after a restore). The HTTP door
//! asks through [`OrderLink::ask`]; answers come back matched by request
//! number.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, Semaphore};
use tokio_util::sync::CancellationToken;

use super::proto::{self, link_frame::Kind};
use super::{frame, HEARTBEAT, MAX_FRAME_BYTES, PROTOCOL, SILENCE};
use crate::quote_feed::wire::{self, Decoder};

/// Whether any order link is up in this process, for `/metrics`.
static LINKED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether this process serves the order link (`[orders]` on).
static SERVING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// `quote_order_link_linked`: `None` while no order link is served, so the
/// alert on it stays quiet with `[orders]` off.
pub fn linked_now() -> Option<bool> {
    SERVING
        .load(std::sync::atomic::Ordering::Relaxed)
        .then(|| LINKED.load(std::sync::atomic::Ordering::Relaxed))
}

/// Requests waiting for an answer at once, over all wallets.
const PENDING_MAX: usize = 256;
/// Frames waiting to be written to the solver.
const OUTBOX: usize = 256;

/// Why a request got no answer from the solver.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LinkError {
    #[error("no solver is linked")]
    NotLinked,
    #[error("too many requests are waiting")]
    Busy,
    #[error("the solver did not answer in time")]
    Timeout,
}

#[derive(Default)]
struct State {
    /// The accepted session `(owner_epoch, nonce)`.
    session: Option<(u64, u64)>,
    current: Option<Current>,
    next_connection: u64,
    next_number: u64,
    /// Waiting requests by number, with the link they went out on.
    pending: HashMap<u64, (u64, oneshot::Sender<proto::NoteAnswer>)>,
}

struct Current {
    connection: u64,
    outbox: mpsc::Sender<proto::LinkFrame>,
    genesis: Vec<u8>,
    solver: Option<miden_protocol::account::AccountId>,
}

/// Shared by the listener and the HTTP door.
#[derive(Clone, Default)]
pub struct OrderLink {
    state: Arc<Mutex<State>>,
}

impl OrderLink {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a solver is linked now.
    pub fn linked(&self) -> bool {
        self.state().current.is_some()
    }

    /// The genesis commitment the linked solver reported.
    pub fn genesis(&self) -> Option<Vec<u8>> {
        self.state().current.as_ref().map(|c| c.genesis.clone())
    }

    /// Requests waiting for an answer now.
    #[cfg(test)]
    pub(crate) fn pending_len(&self) -> usize {
        self.state().pending.len()
    }

    /// The linked solver's account.
    pub fn solver_account(&self) -> Option<miden_protocol::account::AccountId> {
        self.state().current.as_ref().and_then(|c| c.solver)
    }

    /// Send `note` to the solver and wait up to `wait` for its answer.
    pub async fn ask(&self, note: Vec<u8>, wait: Duration) -> Result<proto::NoteAnswer, LinkError> {
        let (number, answer) = {
            let mut state = self.state();
            let Some(current) = state.current.as_ref() else {
                return Err(LinkError::NotLinked);
            };
            if state.pending.len() >= PENDING_MAX {
                return Err(LinkError::Busy);
            }
            let (connection, outbox) = (current.connection, current.outbox.clone());
            state.next_number += 1;
            let number = state.next_number;
            let request = proto::NoteRequest {
                number,
                note,
                wait_ms: u32::try_from(wait.as_millis()).unwrap_or(u32::MAX),
            };
            if outbox.try_send(frame(Kind::Request(request))).is_err() {
                return Err(LinkError::Busy);
            }
            let (reply, answer) = oneshot::channel();
            state.pending.insert(number, (connection, reply));
            (number, answer)
        };
        // However this ends (answer, timeout, or the caller dropping this
        // future), the entry goes: a request the solver never answers must
        // not hold a slot until the link closes.
        let _waiting = Waiting { link: self, number };
        match tokio::time::timeout(wait, answer).await {
            Ok(Ok(answer)) => Ok(answer),
            // The link went away; its requests are dropped.
            Ok(Err(_)) => Err(LinkError::NotLinked),
            Err(_) => Err(LinkError::Timeout),
        }
    }

    /// Accept solver links on `listener` until cancelled. `network` is this
    /// host's network; a hello for another is refused.
    pub async fn serve(
        &self,
        listener: TcpListener,
        network: String,
        max_connections: usize,
        cancel: CancellationToken,
    ) {
        SERVING.store(true, std::sync::atomic::Ordering::Relaxed);
        let slots = Arc::new(Semaphore::new(max_connections.max(1)));
        loop {
            let accepted = tokio::select! {
                _ = cancel.cancelled() => return,
                accepted = listener.accept() => accepted,
            };
            let (stream, peer) = match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    tracing::warn!(%error, "order link accept failed");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            let Ok(slot) = slots.clone().try_acquire_owned() else {
                tracing::warn!(%peer, "order link refused: too many connections");
                continue;
            };
            let link = self.clone();
            let network = network.clone();
            let cancel = cancel.clone();
            tokio::spawn(async move {
                let _slot = slot;
                if let Err(error) = link.connection(stream, peer, &network, &cancel).await {
                    tracing::info!(%peer, %error, "order link ended");
                }
            });
        }
    }

    async fn connection(
        &self,
        stream: TcpStream,
        peer: std::net::SocketAddr,
        network: &str,
        cancel: &CancellationToken,
    ) -> io::Result<()> {
        stream.set_nodelay(true)?;
        let (mut read, mut write) = stream.into_split();
        let mut decoder = Decoder::<proto::LinkFrame>::with_limit(MAX_FRAME_BYTES);
        let mut buf = vec![0u8; 16 * 1024];
        // One deadline for the whole hello: a peer trickling a byte at a
        // time cannot hold a connection slot without saying hello.
        let hello_by = tokio::time::Instant::now() + SILENCE;
        let hello = loop {
            if let Some(next) = decoder.next_frame().map_err(invalid)? {
                match next.kind {
                    Some(Kind::Hello(hello)) => break hello,
                    _ => return Err(invalid("the first frame is not a hello")),
                }
            }
            let read = tokio::time::timeout_at(hello_by, read.read(&mut buf))
                .await
                .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
            if read == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            decoder.push(&buf[..read]);
        };
        let (outbox, mut queued) = mpsc::channel(OUTBOX);
        let connection = self.accept(&hello, network, outbox)?;
        tracing::info!(
            %peer,
            owner_epoch = hello.owner_epoch,
            build = %hello.build,
            "order link accepted"
        );

        let writer = async {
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
        let reader = async {
            loop {
                while let Some(next) = decoder.next_frame().map_err(invalid)? {
                    if let Some(Kind::Answer(answer)) = next.kind {
                        self.answered(answer);
                    }
                }
                let read = tokio::time::timeout(SILENCE, read.read(&mut buf))
                    .await
                    .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
                if read == 0 {
                    return Err::<(), io::Error>(io::ErrorKind::UnexpectedEof.into());
                }
                decoder.push(&buf[..read]);
            }
        };
        let result = tokio::select! {
            _ = cancel.cancelled() => Ok(()),
            result = writer => result,
            result = reader => result,
        };
        self.closed(connection);
        result
    }

    /// The session rule; returns this link's number when accepted.
    fn accept(
        &self,
        hello: &proto::LinkHello,
        network: &str,
        outbox: mpsc::Sender<proto::LinkFrame>,
    ) -> io::Result<u64> {
        if hello.protocol != PROTOCOL {
            return Err(invalid("another link protocol"));
        }
        if hello.network != network {
            return Err(invalid("another network"));
        }
        let mut state = self.state();
        if state.current.is_some()
            && state
                .session
                .is_some_and(|(epoch, _)| hello.owner_epoch < epoch)
        {
            return Err(invalid("an older solver while the current one is linked"));
        }
        state.next_connection += 1;
        let connection = state.next_connection;
        if let Some(old) = state.current.take() {
            state.pending.retain(|_, (link, _)| *link != old.connection);
        }
        state.session = Some((hello.owner_epoch, hello.nonce));
        LINKED.store(true, std::sync::atomic::Ordering::Relaxed);
        state.current = Some(Current {
            connection,
            outbox,
            genesis: hello.genesis.clone(),
            solver: <[u8; 15]>::try_from(hello.solver_account.as_slice())
                .ok()
                .and_then(|bytes| miden_protocol::account::AccountId::try_from(bytes).ok()),
        });
        Ok(connection)
    }

    fn answered(&self, answer: proto::NoteAnswer) {
        if let Some((_, reply)) = self.state().pending.remove(&answer.number) {
            let _ = reply.send(answer);
        }
    }

    fn closed(&self, connection: u64) {
        let mut state = self.state();
        if state
            .current
            .as_ref()
            .is_some_and(|c| c.connection == connection)
        {
            state.current = None;
            LINKED.store(false, std::sync::atomic::Ordering::Relaxed);
            state.pending.retain(|_, (link, _)| *link != connection);
        }
    }
}

/// Removes a request's pending entry when its asker stops waiting.
struct Waiting<'a> {
    link: &'a OrderLink,
    number: u64,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.link.state().pending.remove(&self.number);
    }
}

fn invalid(error: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}
