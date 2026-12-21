// Copyright 2025 NetApp Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// SPDX-License-Identifier: Apache-2.0

pub mod auth;
pub mod header;

use crate::error::{NfsError, Result};
use byteorder::{BigEndian, ByteOrder};
use bytes::{BufMut, Bytes, BytesMut};
use std::collections::HashMap;
use std::future::Future;
use std::io::IoSlice;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use tokio::io::{
    AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, ReadHalf, WriteHalf,
};
use tokio::sync::{Mutex as TokioMutex, MutexGuard as TokioMutexGuard, Notify, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, trace, warn};

use crate::dialer::{BoxedRpcStream, Dialer, Endpoint};
use auth::Auth;
pub(crate) use header::Header;

pub(crate) const RPC_VERSION: u32 = 2;
pub(crate) const PORTMAP_PROG: u32 = 100000;
pub(crate) const PORTMAP_VERSION: u32 = 2;
pub(crate) const PORTMAP_PORT: u16 = 111;
pub(crate) const MOUNT_PROG: u32 = 100005;
pub(crate) const MOUNT3_VERSION: u32 = 3;
pub(crate) const NFS_PROG: u32 = 100003;
pub(crate) const NFSACL_PROG: u32 = 100227;
pub(crate) const NFS3_VERSION: u32 = 3;

const IPPROTO_TCP: u32 = 6;

/// Timeout for portmap queries (lightweight metadata operations).
const METADATA_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Controls whether the RPC transport may retransmit the exact logical request.
///
/// A retransmission receives a fresh transport XID, but its encoded RPC body and
/// optional zero-copy payload remain byte-identical. Protocol engines must opt in
/// explicitly because only they know whether replay is safe.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ReplayPolicy {
    max_attempts: usize,
    rebind_on_idle_timeout: bool,
}

impl ReplayPolicy {
    pub(crate) const ONE_ATTEMPT: Self = Self {
        max_attempts: 1,
        rebind_on_idle_timeout: false,
    };

    pub(crate) const fn byte_identical(max_attempts: usize) -> Self {
        assert!(
            max_attempts > 1,
            "byte-identical RPC replay requires at least 2 attempts"
        );
        Self {
            max_attempts,
            rebind_on_idle_timeout: false,
        }
    }

    /// A session-cached request can recover an authoritative reply on a new
    /// connection with exactly the same encoded request and session sequence.
    pub(crate) const fn session_cached(max_attempts: usize) -> Self {
        Self {
            rebind_on_idle_timeout: true,
            ..Self::byte_identical(max_attempts)
        }
    }

    const fn max_attempts(self) -> usize {
        self.max_attempts
    }
}

/// One short budget after definite connection loss. Ordinary operation timeouts
/// and protocol backpressure retain their own policies. RFC 5531 section 5:
/// losing the connection does not establish whether a sent request executed.
struct DisconnectRecovery {
    first: NfsError,
    deadline: tokio::time::Instant,
    reconnects: u32,
}

impl DisconnectRecovery {
    const BUDGET: std::time::Duration = std::time::Duration::from_millis(500);
    const MAX_RECONNECTS: u32 = 4;

    fn new(first: NfsError, operation_deadline: tokio::time::Instant) -> Self {
        Self {
            first,
            deadline: (tokio::time::Instant::now() + Self::BUDGET).min(operation_deadline),
            reconnects: 0,
        }
    }

    fn failure(self, transmission: crate::RequestTransmission) -> NfsError {
        if transmission == crate::RequestTransmission::Sent
            && self.first.request_transmission() != Some(crate::RequestTransmission::Sent)
        {
            NfsError::transport(transmission, self.first)
        } else {
            self.first
        }
    }

    fn next_delay(&mut self) -> Option<std::time::Duration> {
        if self.reconnects >= Self::MAX_RECONNECTS {
            return None;
        }
        let delay = 20u64 << self.reconnects;
        self.reconnects += 1;
        Some(std::time::Duration::from_millis(
            delay + rand::random_range(0..5),
        ))
    }
}

enum PortmapProc2 {
    Null = 0,
    GetPort = 3,
}

pub(crate) async fn portmap(
    dialer: &Arc<dyn Dialer>,
    addrs: &[Endpoint],
    prog: u32,
    vers: u32,
    auth: &Auth,
    max_retries: usize,
) -> Result<u16> {
    let mut last_err = None;
    for addr in addrs {
        debug!(addr = %addr, prog, vers, "attempting portmapper lookup");
        match portmap_on_addr(dialer, addr, prog, vers, auth, max_retries).await {
            Ok(port) => {
                info!(addr = %addr, prog, vers, port, "portmapper resolved port");
                return Ok(port);
            }
            Err(e) => {
                warn!(addr = %addr, prog, vers, error = %e, "portmapper lookup failed on address");
                last_err = Some(e);
            }
        }
    }
    // Keep the last endpoint's transport or protocol evidence. A zero GETPORT
    // reply (RFC 1833, §3.2) is distinct from a failed connection.
    Err(last_err.unwrap_or_else(|| {
        NfsError::Rpc(format!(
            "portmapper lookup failed for prog={prog} vers={vers}: no addresses tried"
        ))
    }))
}

#[derive(Debug, thiserror::Error)]
#[error("portmapper connection to {addr} failed for prog={prog} vers={vers}: {source}")]
struct PortmapDialFailure {
    addr: Endpoint,
    prog: u32,
    vers: u32,
    source: std::io::Error,
}

async fn portmap_on_addr(
    dialer: &Arc<dyn Dialer>,
    addr: &Endpoint,
    prog: u32,
    vers: u32,
    auth: &Auth,
    max_retries: usize,
) -> Result<u16> {
    let mux = StreamMux::dial(Arc::clone(dialer), addr.clone())
        .await
        .map_err(|error| match error {
            NfsError::Io(source) => NfsError::Io(std::io::Error::new(
                source.kind(),
                PortmapDialFailure {
                    addr: addr.clone(),
                    prog,
                    vers,
                    source,
                },
            )),
            other => other,
        })?;
    let client = Client::new(mux, None);
    let result = portmap_calls(&client, prog, vers, auth, max_retries).await;
    let _ = client.shutdown().await;
    result
}

async fn portmap_calls(
    client: &Client,
    prog: u32,
    vers: u32,
    auth: &Auth,
    max_retries: usize,
) -> Result<u16> {
    // PORTMAP NULL
    let mut buf = Vec::<u8>::new();
    Header::new(
        RPC_VERSION,
        PORTMAP_PROG,
        PORTMAP_VERSION,
        PortmapProc2::Null as u32,
        auth,
        &Auth::new_null(),
    )
    .encode(&mut buf);
    client
        .call(
            buf,
            ReplayPolicy::byte_identical(max_retries),
            METADATA_TIMEOUT,
        )
        .await?;

    // PORTMAP GETPORT
    let args = GETPORT2args {
        header: Header::new(
            RPC_VERSION,
            PORTMAP_PROG,
            PORTMAP_VERSION,
            PortmapProc2::GetPort as u32,
            auth,
            &Auth::new_null(),
        ),
        prog,
        vers,
        proto: IPPROTO_TCP,
        port: 0,
    };
    let mut buf = Vec::<u8>::new();
    args.encode(&mut buf);
    let res = client
        .call(
            buf,
            ReplayPolicy::byte_identical(max_retries),
            METADATA_TIMEOUT,
        )
        .await?;
    let bytes: [u8; 4] = res
        .as_ref()
        .try_into()
        .map_err(|_| NfsError::Xdr("GETPORT result must contain exactly 4 bytes".into()))?;
    let port = u16::try_from(u32::from_be_bytes(bytes))
        .map_err(|_| NfsError::Xdr("GETPORT port exceeds 65535".into()))?;
    if port == 0 {
        return Err(NfsError::Rpc("GETPORT service is not registered".into()));
    }
    Ok(port)
}

#[derive(Debug, PartialEq)]
struct GETPORT2args {
    header: Header,
    prog: u32,
    vers: u32,
    proto: u32,
    port: u32,
}

impl GETPORT2args {
    fn encode(&self, buf: &mut Vec<u8>) {
        self.header.encode(buf);
        buf.extend_from_slice(&self.prog.to_be_bytes());
        buf.extend_from_slice(&self.vers.to_be_bytes());
        buf.extend_from_slice(&self.proto.to_be_bytes());
        buf.extend_from_slice(&self.port.to_be_bytes());
    }
}

// ─── StreamMux ───────────────────────────────────────────────────────────────
//
// Multiplexes multiple concurrent RPC calls over a single TCP connection.
// A background reader task dispatches responses by XID via oneshot channels.
// The writer is protected by a TokioMutex that is only held during the write
// phase, allowing true concurrent request/response overlap.

type PendingMap = Arc<std::sync::Mutex<HashMap<u32, oneshot::Sender<Result<Bytes>>>>>;

struct PendingRequestGuard {
    pending: PendingMap,
    xid: u32,
}

impl Drop for PendingRequestGuard {
    fn drop(&mut self) {
        if let Ok(mut map) = self.pending.lock() {
            map.remove(&self.xid);
        }
    }
}

/// Handler for inbound NFSv4.1 backchannel CALLs (server→client CB_COMPOUND).
///
/// Input: the full RPC CALL frame, starting at the xid (record mark already stripped).
/// Output: the full RPC reply frame (also starting at the xid, without record mark),
/// or `None` to drop the message silently (e.g. on a parse error).
///
/// The handler is synchronous — CB processing is pure parsing plus a non-blocking
/// `try_send` to the recall channel, so it never needs to await.
pub(crate) type BackchannelHandler = Arc<dyn Fn(Bytes) -> Option<Vec<u8>> + Send + Sync>;
type ReconnectFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
type ReconnectHandler = Arc<dyn Fn(Client, u64) -> ReconnectFuture + Send + Sync>;

const CONNECTION_READY: u8 = 0;
const CONNECTION_REBINDING: u8 = 1;
const CONNECTION_FAILED: u8 = 2;

struct RebindPublicationGuard<'a> {
    readiness: &'a AtomicU8,
    notify: &'a Notify,
    published: bool,
}

impl RebindPublicationGuard<'_> {
    fn publish(mut self) {
        self.readiness.store(CONNECTION_READY, Ordering::Release);
        self.notify.notify_waiters();
        self.published = true;
    }
}

impl Drop for RebindPublicationGuard<'_> {
    fn drop(&mut self) {
        if !self.published {
            self.readiness.store(CONNECTION_FAILED, Ordering::Release);
            self.notify.notify_waiters();
        }
    }
}

/// Shared slot for the optional backchannel handler. Installed after the session
/// is established (see `enable_backchannel`); read by the reader loop on each CALL.
type BackchannelSlot = Arc<std::sync::Mutex<Option<BackchannelHandler>>>;

/// The write side of one connection.
///
/// Once a record is left partially written the connection cannot carry
/// another record: the writer is poisoned, its half of the stream dropped and
/// the reader told to stop, which releases the other half and closes the
/// stream. Later writes fail with `BrokenPipe` until a reconnect installs a
/// new writer.
struct ConnectionWriter {
    half: Option<WriteHalf<BoxedRpcStream>>,
    closed: Arc<Notify>,
}

impl ConnectionWriter {
    fn poison(&mut self) {
        self.half = None;
        self.closed.notify_one();
    }

    fn poisoned() -> std::io::Error {
        std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "connection closed after an incomplete RPC record",
        )
    }
}

impl AsyncWrite for ConnectionWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.half.as_mut() {
            Some(half) => Pin::new(half).poll_write(cx, buf),
            None => std::task::Poll::Ready(Err(Self::poisoned())),
        }
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buffers: &[IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.half.as_mut() {
            Some(half) => Pin::new(half).poll_write_vectored(cx, buffers),
            None => std::task::Poll::Ready(Err(Self::poisoned())),
        }
    }

    fn is_write_vectored(&self) -> bool {
        self.half
            .as_ref()
            .is_some_and(AsyncWrite::is_write_vectored)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.half.as_mut() {
            Some(half) => Pin::new(half).poll_flush(cx),
            None => std::task::Poll::Ready(Err(Self::poisoned())),
        }
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.half.as_mut() {
            Some(half) => Pin::new(half).poll_shutdown(cx),
            None => std::task::Poll::Ready(Ok(())),
        }
    }
}

/// A partially written record cannot be followed by another RPC record.
/// Poisoning the writer in Drop also covers task cancellation and timeout.
struct FrameWriteGuard<'a> {
    writer: TokioMutexGuard<'a, ConnectionWriter>,
    complete: bool,
}

struct OutgoingRecord<'a> {
    prefix: &'a [u8],
    body: &'a [u8],
    data: &'a [u8],
    padding: usize,
}

impl OutgoingRecord<'_> {
    async fn write(self, stream: &mut ConnectionWriter) -> std::io::Result<()> {
        let mut slices = [
            IoSlice::new(self.prefix),
            IoSlice::new(self.body),
            IoSlice::new(self.data),
            IoSlice::new(&[0; 3][..self.padding]),
        ];
        let mut remaining = slices.as_mut_slice();
        IoSlice::advance_slices(&mut remaining, 0);
        while !remaining.is_empty() {
            let count = stream.write_vectored(remaining).await?;
            if count == 0 {
                return Err(std::io::ErrorKind::WriteZero.into());
            }
            IoSlice::advance_slices(&mut remaining, count);
        }
        stream.flush().await
    }
}

impl Drop for FrameWriteGuard<'_> {
    fn drop(&mut self) {
        if !self.complete {
            self.writer.poison();
        }
    }
}

/// Per-attempt state for `send_and_receive_inner`.
struct SendAttempt {
    bypass_readiness: bool,
    /// Generation of the connection the write actually landed on.
    used_generation: u64,
}

type ConnectionReader = BufReader<ReadHalf<BoxedRpcStream>>;

async fn connect_stream(dialer: &dyn Dialer, endpoint: &Endpoint) -> Result<BoxedRpcStream> {
    tokio::time::timeout(METADATA_TIMEOUT, dialer.dial(endpoint))
        .await
        .map_err(|_| {
            NfsError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "RPC connect timeout",
            ))
        })?
        .map_err(NfsError::Io)
}

/// Splits a fresh stream into the reader the reader task owns and the writer
/// the mux shares; the two are tied by the writer's close signal.
fn split_connection(stream: BoxedRpcStream) -> (ConnectionReader, ConnectionWriter, Arc<Notify>) {
    let (reader, writer) = tokio::io::split(stream);
    let closed = Arc::new(Notify::new());
    let writer = ConnectionWriter {
        half: Some(writer),
        closed: Arc::clone(&closed),
    };
    (BufReader::with_capacity(1_048_576, reader), writer, closed)
}

pub(crate) struct StreamMux {
    /// Wrapped in an `Arc` so the reader loop can also write backchannel replies
    /// onto the same connection (NFSv4.1 backchannel rides the fore-channel TCP).
    writer: Arc<TokioMutex<ConnectionWriter>>,
    pending: PendingMap,
    backchannel: BackchannelSlot,
    /// Redialed through `dialer` on reconnect.
    endpoint: Endpoint,
    dialer: Arc<dyn Dialer>,
    generation: AtomicU64,
    /// Generation of the connection currently installed in `writer`.
    ///
    /// Updated under the writer lock when `reconnect` swaps the stream, before
    /// the post-BIND `generation` publish. A request can therefore observe which
    /// generation its actual write went to even if it was admitted during
    /// `REBINDING` and the published `generation` still names the old link.
    writer_generation: AtomicU64,
    reconnect_lock: TokioMutex<()>,
    reconnect_handler: std::sync::Mutex<Option<ReconnectHandler>>,
    readiness: AtomicU8,
    readiness_notify: Notify,
    reader_handle: std::sync::Mutex<Option<JoinHandle<()>>>,
    /// 标记 shutdown 已调用，阻止后续 reconnect 尝试
    shutdown_flag: AtomicBool,
    /// Wakes a send in progress when shutdown starts, so it gives up the writer.
    stopping: Notify,
    /// Highest closed reader generation plus one; old readers cannot poison a new connection.
    failed_generation: Arc<AtomicU64>,
    /// Highest generation retired because a sent request timed out. Kept separate
    /// from `failed_generation`: a retired reader is still running, only later
    /// callers must avoid queueing behind it.
    retired_generation: AtomicU64,
}

impl StreamMux {
    /// Opens a connection to `endpoint` through `dialer`; reconnects use the same pair.
    pub(crate) async fn dial(dialer: Arc<dyn Dialer>, endpoint: Endpoint) -> Result<Arc<Self>> {
        let stream = connect_stream(&*dialer, &endpoint).await?;
        info!(addr = %endpoint, "RPC stream mux connected");
        Ok(Self::from_stream(stream, endpoint, dialer))
    }

    /// A direct TCP connection, as the default dialer opens it.
    #[cfg(test)]
    pub(crate) async fn connect(addr: std::net::SocketAddr, noresvport: bool) -> Result<Arc<Self>> {
        Self::dial(
            Arc::new(crate::dialer::TcpDialer::new(noresvport)),
            Endpoint::from(addr),
        )
        .await
    }

    fn from_stream(
        stream: BoxedRpcStream,
        endpoint: Endpoint,
        dialer: Arc<dyn Dialer>,
    ) -> Arc<Self> {
        let (reader, writer, closed) = split_connection(stream);
        let pending: PendingMap = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let writer = Arc::new(TokioMutex::new(writer));
        let backchannel: BackchannelSlot = Arc::new(std::sync::Mutex::new(None));
        let failed_generation = Arc::new(AtomicU64::new(0));
        let reader_handle = tokio::spawn(reader_loop(
            reader,
            closed,
            Arc::clone(&pending),
            Arc::clone(&writer),
            Arc::clone(&backchannel),
            Arc::clone(&failed_generation),
            0,
        ));
        Arc::new(Self {
            writer,
            pending,
            backchannel,
            endpoint,
            dialer,
            generation: AtomicU64::new(0),
            writer_generation: AtomicU64::new(0),
            reconnect_lock: TokioMutex::new(()),
            reconnect_handler: std::sync::Mutex::new(None),
            readiness: AtomicU8::new(CONNECTION_READY),
            readiness_notify: Notify::new(),
            reader_handle: std::sync::Mutex::new(Some(reader_handle)),
            shutdown_flag: AtomicBool::new(false),
            stopping: Notify::new(),
            failed_generation,
            retired_generation: AtomicU64::new(0),
        })
    }

    fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Marks `generation` as retired so that the next request reconnects instead of
    /// queueing behind a connection that may be half-open.
    ///
    /// RFC 5531 section 5: a request that timed out after being sent may or may not
    /// have executed, so the caller must still report it as uncertain. Retiring only
    /// affects *later* requests — it never replays the timed-out one.
    fn retire(&self, generation: u64) {
        let next = generation.saturating_add(1);
        let previous = self.retired_generation.fetch_max(next, Ordering::AcqRel);
        if previous < next {
            warn!(
                addr = %self.endpoint,
                generation,
                "retiring RPC connection after a sent request timed out"
            );
        }
    }

    /// Retire a stalled generation only while no unrelated RPC is pending.
    /// Admission checks retirement under this same lock.
    fn retire_if_idle(&self, generation: u64) -> bool {
        let Ok(pending) = self.pending.lock() else {
            return false;
        };
        if !pending.is_empty()
            || self.generation() != generation
            || self.readiness.load(Ordering::Acquire) != CONNECTION_READY
        {
            return false;
        }
        self.retire(generation);
        true
    }

    /// Whether `generation` has been retired.
    fn is_retired(&self, generation: u64) -> bool {
        self.retired_generation.load(Ordering::Acquire) > generation
    }

    /// Install the backchannel handler so the reader loop dispatches inbound
    /// server CB_COMPOUND CALLs. Called once after the session is established.
    fn enable_backchannel(&self, handler: BackchannelHandler) {
        match self.backchannel.lock() {
            Ok(mut slot) => *slot = Some(handler),
            Err(_) => warn!("backchannel slot lock poisoned; cannot enable backchannel"),
        }
    }

    fn set_reconnect_handler(&self, handler: ReconnectHandler) -> Result<()> {
        let mut slot = self
            .reconnect_handler
            .lock()
            .map_err(|_| NfsError::Rpc("reconnect handler lock poisoned".to_string()))?;
        *slot = Some(handler);
        Ok(())
    }

    async fn wait_until_ready(&self) -> Result<()> {
        loop {
            match self.readiness.load(Ordering::Acquire) {
                CONNECTION_READY => return Ok(()),
                CONNECTION_FAILED => {
                    return Err(NfsError::Io(std::io::Error::new(
                        std::io::ErrorKind::NotConnected,
                        "NFSv4.1 connection rebind failed; connection is not ready",
                    )));
                }
                _ => {
                    let notified = self.readiness_notify.notified();
                    if self.readiness.load(Ordering::Acquire) == CONNECTION_REBINDING {
                        notified.await;
                    }
                }
            }
        }
    }

    async fn send_and_receive_inner(
        &self,
        xid: u32,
        record: OutgoingRecord<'_>,
        timeout: std::time::Duration,
        send_attempt: &mut SendAttempt,
    ) -> Result<Bytes> {
        let mut transmission = crate::RequestTransmission::NotSent;
        let attempt = async {
            if !send_attempt.bypass_readiness {
                self.wait_until_ready().await.map_err(|error| {
                    NfsError::transport(crate::RequestTransmission::NotSent, error)
                })?;
            }
            let (tx, rx) = oneshot::channel();
            {
                let mut pending = self.pending.lock().map_err(|_| {
                    NfsError::transport(
                        crate::RequestTransmission::NotSent,
                        NfsError::Rpc("pending map lock poisoned".to_string()),
                    )
                })?;
                // Check under the same lock used when the reader fails waiters: a request
                // is either rejected here or included in that drain, never stranded after it.
                if !send_attempt.bypass_readiness
                    && self.failed_generation.load(Ordering::Acquire)
                        > self.generation.load(Ordering::Acquire)
                {
                    return Err(NfsError::transport(
                        crate::RequestTransmission::NotSent,
                        NfsError::Io(std::io::Error::new(
                            std::io::ErrorKind::NotConnected,
                            "RPC connection reader has stopped",
                        )),
                    ));
                }
                if !send_attempt.bypass_readiness && self.is_retired(self.generation()) {
                    return Err(NfsError::transport(
                        crate::RequestTransmission::NotSent,
                        NfsError::Io(std::io::Error::new(
                            std::io::ErrorKind::NotConnected,
                            "RPC connection retired before send",
                        )),
                    ));
                }
                pending.insert(xid, tx);
            }
            let _pending_guard = PendingRequestGuard {
                pending: Arc::clone(&self.pending),
                xid,
            };

            // Write request under the writer lock — released before awaiting the response.
            // Shutdown interrupts a send waiting for the writer or stalled in
            // it; the frame guard then releases the stream.
            let stopping = self.stopping.notified();
            tokio::pin!(stopping);
            stopping.as_mut().enable();
            if self.shutdown_flag.load(Ordering::Acquire) {
                return Err(NfsError::transport(
                    crate::RequestTransmission::NotSent,
                    NfsError::Io(Self::shut_down()),
                ));
            }
            let write = async {
                let writer = self.writer.lock().await;
                // Record the generation paired with the stream we are about to
                // write to. A rebind may have been admitted while we waited for
                // readiness, so the pre-send snapshot is already stale here.
                send_attempt.used_generation = self.writer_generation.load(Ordering::Acquire);
                let mut frame = FrameWriteGuard {
                    writer,
                    complete: false,
                };
                transmission = crate::RequestTransmission::Sent;
                record.write(&mut frame.writer).await?;
                frame.complete = true;
                Ok::<(), NfsError>(())
            };
            let write_result = tokio::select! {
                biased;
                () = &mut stopping => Err(NfsError::Io(Self::shut_down())),
                result = write => result,
            };

            write_result.map_err(|error| NfsError::transport(transmission, error))?;

            // Wait for response from the reader task with timeout.
            match tokio::time::timeout(timeout, rx).await {
                Ok(Ok(Err(error @ NfsError::Io(_)))) => {
                    Err(NfsError::transport(crate::RequestTransmission::Sent, error))
                }
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err(NfsError::transport(
                    crate::RequestTransmission::Sent,
                    NfsError::Io(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "reader task terminated",
                    )),
                )),
                Err(_) => Err(NfsError::transport(
                    crate::RequestTransmission::Sent,
                    NfsError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "RPC response timeout",
                    )),
                )),
            }
        };
        tokio::time::timeout(timeout, attempt).await.map_err(|_| {
            NfsError::transport(
                transmission,
                NfsError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "RPC attempt timeout",
                )),
            )
        })?
    }

    async fn reconnect(self: &Arc<Self>, failed_gen: u64) -> Result<()> {
        // 已关闭的连接不再重连
        if self.shutdown_flag.load(Ordering::Acquire) {
            return Err(NfsError::Io(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "mux is shut down",
            )));
        }
        let _reconnect = self.reconnect_lock.lock().await;
        let next_generation = failed_gen.saturating_add(1);
        info!(addr = %self.endpoint, failed_gen, "initiating reconnection");
        // Fast path: another caller already reconnected (no lock needed).
        let current_gen = self.generation.load(Ordering::Acquire);
        if current_gen > failed_gen {
            debug!(addr = %self.endpoint, current_gen, failed_gen, "reconnection already performed by another caller");
            return Ok(());
        }
        // Establish new TCP connection OUTSIDE the writer lock so that
        // concurrent send_and_receive() calls are not blocked during connect.
        let stream = connect_stream(&*self.dialer, &self.endpoint).await?;
        let (reader, new_writer, closed) = split_connection(stream);

        // Take the lock only to swap writer/reader (microsecond-level hold).
        let mut writer = self.writer.lock().await;
        let current_gen = self.generation.load(Ordering::Acquire);
        if current_gen > failed_gen {
            debug!(addr = %self.endpoint, current_gen, failed_gen, "reconnection already performed by another caller (after connect)");
            return Ok(()); // discard the connection we just built
        }
        // 再次检查 shutdown，避免在等锁期间被 shutdown
        if self.shutdown_flag.load(Ordering::Acquire) {
            return Err(NfsError::Io(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "mux is shut down",
            )));
        }
        self.readiness
            .store(CONNECTION_REBINDING, Ordering::Release);
        let publication = RebindPublicationGuard {
            readiness: &self.readiness,
            notify: &self.readiness_notify,
            published: false,
        };
        // Abort old reader.
        if let Ok(mut guard) = self.reader_handle.lock()
            && let Some(handle) = guard.take()
        {
            handle.abort();
        }
        // Fail all pending requests.
        {
            let mut map = self
                .pending
                .lock()
                .map_err(|_| NfsError::Rpc("pending map lock poisoned".to_string()))?;
            if !map.is_empty() {
                debug!(addr = %self.endpoint, pending_count = map.len(), "failing pending requests due to reconnection");
            }
            for (_, tx) in map.drain() {
                let _ = tx.send(Err(NfsError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "reconnecting",
                ))));
            }
        }
        // Install new connection. Pair the swap with its generation under the
        // same lock so a send that follows can retire the connection it used,
        // even while the post-BIND `generation` publish is still pending.
        *writer = new_writer;
        self.writer_generation
            .store(next_generation, Ordering::Release);
        {
            let mut guard = self
                .reader_handle
                .lock()
                .map_err(|_| NfsError::Rpc("reader_handle lock poisoned".to_string()))?;
            *guard = Some(tokio::spawn(reader_loop(
                reader,
                closed,
                Arc::clone(&self.pending),
                Arc::clone(&self.writer),
                Arc::clone(&self.backchannel),
                Arc::clone(&self.failed_generation),
                next_generation,
            )));
        }
        drop(writer);
        let handler = self
            .reconnect_handler
            .lock()
            .map_err(|_| NfsError::Rpc("reconnect handler lock poisoned".to_string()))?
            .clone();
        if let Some(handler) = handler
            && let Err(error) = handler(Client::new(Arc::clone(self), None), next_generation).await
        {
            return Err(error);
        }
        self.generation.store(next_generation, Ordering::Release);
        publication.publish();
        info!(addr = %self.endpoint, generation = next_generation, "reconnection ready");
        Ok(())
    }

    fn shut_down() -> std::io::Error {
        std::io::Error::new(std::io::ErrorKind::BrokenPipe, "shutdown")
    }

    async fn shutdown(&self) {
        self.shutdown_flag.store(true, Ordering::Release);
        self.stopping.notify_waiters();
        debug!(addr = %self.endpoint, "shutting down StreamMux");
        if let Ok(mut guard) = self.reader_handle.lock()
            && let Some(handle) = guard.take()
        {
            handle.abort();
        }
        if let Ok(mut map) = self.pending.lock() {
            for (_, tx) in map.drain() {
                let _ = tx.send(Err(NfsError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "shutdown",
                ))));
            }
        }
        // A caller-supplied stream may send bytes to close, and the transport
        // may never take them. The guard is never marked complete, so the
        // writer is poisoned (and the stream released) whether the close
        // finishes, times out or is cancelled.
        let close = async {
            let mut frame = FrameWriteGuard {
                writer: self.writer.lock().await,
                complete: false,
            };
            frame.writer.shutdown().await
        };
        if tokio::time::timeout(METADATA_TIMEOUT, close).await.is_err() {
            warn!(addr = %self.endpoint, "stream close did not finish before the deadline");
        }
    }
}

impl Drop for StreamMux {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.reader_handle.lock()
            && let Some(handle) = guard.take()
        {
            handle.abort();
        }
        if let Ok(mut map) = self.pending.lock() {
            for (_, tx) in map.drain() {
                let _ = tx.send(Err(NfsError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "connection closed",
                ))));
            }
        }
    }
}

/// Background task: reads RPC messages from the TCP stream. Server REPLY messages
/// are dispatched to the waiting caller via the PendingMap; server CALL messages
/// (NFSv4.1 backchannel CB_COMPOUND, which ride the fore-channel connection) are
/// handed to the registered backchannel handler and the reply is written back on
/// the same connection.
async fn reader_loop(
    mut reader: ConnectionReader,
    closed: Arc<Notify>,
    pending: PendingMap,
    writer: Arc<TokioMutex<ConnectionWriter>>,
    backchannel: BackchannelSlot,
    failed_generation: Arc<AtomicU64>,
    reader_generation: u64,
) {
    loop {
        let next = tokio::select! {
            biased;
            () = closed.notified() => Err(NfsError::Io(ConnectionWriter::poisoned())),
            next = read_one_response(&mut reader) => next,
        };
        match next {
            Ok((xid, data)) => {
                // RPC msg_type lives at bytes [4..8]: 0 = CALL, 1 = REPLY.
                // A CALL here is a server-initiated backchannel request, not a
                // response to one of our outstanding calls.
                let msg_type = if data.len() >= 8 {
                    BigEndian::read_u32(&data[4..8])
                } else {
                    MessageType::Response as u32
                };
                if msg_type == MessageType::Request as u32 {
                    dispatch_backchannel_call(xid, data, &writer, &backchannel).await;
                    continue;
                }
                match pending.lock() {
                    Ok(mut map) => match map.remove(&xid) {
                        Some(tx) => {
                            let _ = tx.send(Ok(data));
                        }
                        _ => {
                            debug!(
                                xid,
                                "dropping response for unmatched XID (likely stale retry)"
                            );
                        }
                    },
                    _ => {
                        warn!("pending map lock poisoned in reader loop, terminating");
                        break;
                    }
                }
            }
            Err(e) => {
                warn!(error = %e, "reader loop terminated due to connection error");
                // Publish before draining. Later requests fail before sending rather than
                // waiting on a response reader which has already exited.
                failed_generation.fetch_max(reader_generation.saturating_add(1), Ordering::AcqRel);
                // Connection broken: fail all pending requests.
                if let Ok(mut map) = pending.lock() {
                    for (_, tx) in map.drain() {
                        let error = match &e {
                            NfsError::Rpc(message) => NfsError::Rpc(message.clone()),
                            _ => NfsError::Io(std::io::Error::new(e.kind(), e.to_string())),
                        };
                        let _ = tx.send(Err(error));
                    }
                }
                break;
            }
        }
    }
}

/// Handle a server-initiated backchannel CALL (CB_COMPOUND) received on the
/// fore-channel connection: dispatch it to the registered handler and write the
/// reply back on the same connection. If no handler is registered, the CALL is
/// dropped (the server will observe this via SEQ4_STATUS on the fore channel).
async fn dispatch_backchannel_call(
    xid: u32,
    data: Bytes,
    writer: &Arc<TokioMutex<ConnectionWriter>>,
    backchannel: &BackchannelSlot,
) {
    let handler = match backchannel.lock() {
        Ok(slot) => slot.clone(),
        Err(_) => {
            warn!("backchannel slot lock poisoned, dropping backchannel CALL");
            return;
        }
    };
    let Some(handler) = handler else {
        debug!(
            xid,
            "backchannel CALL received but no handler registered, dropping"
        );
        return;
    };
    let Some(reply) = handler(data) else {
        debug!(xid, "backchannel handler dropped CALL (parse error)");
        return;
    };
    // Frame with the RPC record mark (MSB = last fragment) and write on the
    // shared writer; this serializes against concurrent fore-channel requests.
    let mark = (reply.len() as u32) | 0x80000000;
    let mut out = Vec::with_capacity(4 + reply.len());
    out.extend_from_slice(&mark.to_be_bytes());
    out.extend_from_slice(&reply);
    let result = tokio::time::timeout(METADATA_TIMEOUT, async {
        let mut frame = FrameWriteGuard {
            writer: writer.lock().await,
            complete: false,
        };
        frame.writer.write_all(&out).await?;
        frame.writer.flush().await?;
        frame.complete = true;
        Ok::<(), std::io::Error>(())
    })
    .await;
    if !matches!(result, Ok(Ok(()))) {
        warn!(xid, "failed to write backchannel reply before deadline");
    }
}

/// Maximum RPC response size (4 MiB + 4 KiB overhead). Responses exceeding this
/// are rejected to prevent memory exhaustion from malicious or buggy servers.
const MAX_RPC_RESPONSE: usize = 4 * 1024 * 1024 + 4096;

// The record marker is the bound. Fill spare capacity directly; a short
// read must neither expose uninitialised bytes nor eat the next marker.
async fn read_fragment<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
    size: usize,
) -> Result<()> {
    buf.reserve(size);
    let mut fragment = buf.limit(size);
    while fragment.has_remaining_mut() {
        if reader.read_buf(&mut fragment).await? == 0 {
            return Err(NfsError::Io(std::io::ErrorKind::UnexpectedEof.into()));
        }
    }
    Ok(())
}

async fn read_one_response<R: AsyncRead + Unpin>(reader: &mut R) -> Result<(u32, Bytes)> {
    let mut hdr = [0u8; 4];
    reader.read_exact(&mut hdr).await?;
    let raw = BigEndian::read_u32(&hdr);
    let last = (raw & 0x80000000) != 0;
    let sz = (raw & 0x7FFFFFFF) as usize;
    if sz > MAX_RPC_RESPONSE {
        return Err(NfsError::Rpc(format!(
            "RPC fragment size {} exceeds maximum {}",
            sz, MAX_RPC_RESPONSE
        )));
    }

    let mut buf = BytesMut::with_capacity(sz);
    read_fragment(reader, &mut buf, sz).await?;

    if !last {
        // Multi-fragment: keep reading until the last fragment.
        loop {
            reader.read_exact(&mut hdr).await?;
            let raw = BigEndian::read_u32(&hdr);
            let last = (raw & 0x80000000) != 0;
            let sz = (raw & 0x7FFFFFFF) as usize;
            let total = buf.len() + sz;
            if total > MAX_RPC_RESPONSE {
                return Err(NfsError::Rpc(format!(
                    "RPC accumulated response size {} exceeds maximum {}",
                    total, MAX_RPC_RESPONSE
                )));
            }
            read_fragment(reader, &mut buf, sz).await?;
            if last {
                break;
            }
        }
    }

    if buf.len() < std::mem::size_of::<u32>() {
        return Err(NfsError::Rpc(format!(
            "RPC record size {} is shorter than XID",
            buf.len()
        )));
    }

    let xid = BigEndian::read_u32(&buf[0..4]);
    Ok((xid, buf.freeze()))
}

// ─── Client ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub(crate) struct Client {
    nfs_mux: Arc<StreamMux>,
    mount_mux: Option<Arc<StreamMux>>,
}

impl std::fmt::Debug for StreamMux {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamMux")
            .field("addr", &self.endpoint)
            .field("generation", &self.generation.load(Ordering::Acquire))
            .finish()
    }
}

impl Client {
    pub(crate) fn new(nfs_mux: Arc<StreamMux>, mount_mux: Option<Arc<StreamMux>>) -> Self {
        Self { nfs_mux, mount_mux }
    }

    /// Install the NFSv4.1 backchannel handler on the NFS connection so the
    /// reader loop dispatches inbound server CB_COMPOUND CALLs.
    pub(crate) fn enable_backchannel(&self, handler: BackchannelHandler) {
        self.nfs_mux.enable_backchannel(handler);
    }

    pub(crate) fn set_reconnect_handler<F, Fut>(&self, handler: F) -> Result<()>
    where
        F: Fn(Client, u64) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.nfs_mux
            .set_reconnect_handler(Arc::new(move |client, generation| {
                Box::pin(handler(client, generation))
            }))
    }

    fn get_mux(&self, program: u32) -> Result<&Arc<StreamMux>> {
        match program {
            MOUNT_PROG => Ok(self.mount_mux.as_ref().unwrap_or(&self.nfs_mux)),
            NFS_PROG | PORTMAP_PROG | NFSACL_PROG => Ok(&self.nfs_mux),
            _ => Err(NfsError::InvalidInput(format!(
                "unknown RPC program {}",
                program
            ))),
        }
    }

    pub(crate) async fn call(
        &self,
        msg_body: Vec<u8>,
        replay_policy: ReplayPolicy,
        timeout: std::time::Duration,
    ) -> Result<Bytes> {
        self.call_with_data(&msg_body, &[], replay_policy, timeout)
            .await
    }

    /// Like `call`, but sends `data` after `msg_body` without copying it into the request buffer.
    /// `msg_body` must already contain the XDR length-prefix for the data field (4 bytes at the
    /// end); the raw payload bytes and their padding are written to the stream separately.
    pub(crate) async fn call_with_data(
        &self,
        msg_body: &[u8],
        data: &[u8],
        replay_policy: ReplayPolicy,
        timeout: std::time::Duration,
    ) -> Result<Bytes> {
        self.call_with_data_inner(msg_body, data, replay_policy, timeout, false)
            .await
    }

    pub(crate) async fn call_during_reconnect(
        &self,
        msg_body: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<Bytes> {
        self.call_with_data_inner(&msg_body, &[], ReplayPolicy::ONE_ATTEMPT, timeout, true)
            .await
    }

    async fn call_with_data_inner(
        &self,
        msg_body: &[u8],
        data: &[u8],
        replay_policy: ReplayPolicy,
        timeout: std::time::Duration,
        bypass_readiness: bool,
    ) -> Result<Bytes> {
        const SIZE_HDR_BIT: u32 = 0x80000000;
        const PREFIX_LEN: usize = 12;

        let max_attempts = replay_policy.max_attempts();
        let mut attempt = 0usize;
        let mut last_error = None;
        let mut idle_rebound = false;
        let mut disconnect: Option<DisconnectRecovery> = None;
        let mut logical_transmission = crate::RequestTransmission::NotSent;
        let start = tokio::time::Instant::now();
        // Total replay budget: 3x the per-attempt timeout, so we fail fast instead
        // of accumulating max_attempts * timeout worth of delay.
        let max_total = timeout.saturating_mul(3);
        let deadline = crate::retry::cap_deadline(start + max_total);

        // Determine mux from the program field in msg_body (offset 4, big-endian u32).
        let program = if msg_body.len() >= 8 {
            BigEndian::read_u32(&msg_body[4..8])
        } else {
            NFS_PROG
        };
        let mux = self.get_mux(program)?;

        let data_len = data.len();
        let data_pad = (4 - data_len % 4) % 4;
        let payload_len = (8 + msg_body.len() + data_len + data_pad) as u32;

        // The record marker (RFC 5531 §11), XID and message type precede
        // the body without moving its encoded bytes.
        let mut prefix = [0; PREFIX_LEN];
        BigEndian::write_u32(&mut prefix[0..4], payload_len | SIZE_HDR_BIT);
        BigEndian::write_u32(&mut prefix[8..12], MessageType::Request as u32);

        while attempt < max_attempts {
            let attempt_deadline = disconnect
                .as_ref()
                .map_or(deadline, |recovery| recovery.deadline);
            if tokio::time::Instant::now() >= attempt_deadline {
                break;
            }

            // A previous sent request may have retired this connection because its
            // reply never arrived. Replace it before queueing more work behind a
            // possibly half-open socket; `reconnect` is single-flight and
            // generation-checked, so concurrent callers converge on one new link.
            // The redial is bounded by this attempt's deadline: a connect stall
            // must not push the call past the timeout the caller asked for.
            if !bypass_readiness {
                let current_generation = mux.generation();
                if mux.is_retired(current_generation) {
                    match tokio::time::timeout_at(
                        attempt_deadline,
                        mux.reconnect(current_generation),
                    )
                    .await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => {
                            return Err(if let Some(recovery) = disconnect {
                                recovery.failure(logical_transmission)
                            } else {
                                NfsError::transport(logical_transmission, error)
                            });
                        }
                        Err(_) => {
                            let timeout_error = NfsError::Io(std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                "RPC reconnect timeout",
                            ));
                            return Err(if let Some(recovery) = disconnect {
                                recovery.failure(logical_transmission)
                            } else {
                                NfsError::transport(logical_transmission, timeout_error)
                            });
                        }
                    }
                }
            }

            // Each retry uses a fresh XID (the old one may have stale responses in flight).
            let xid = get_xid();
            BigEndian::write_u32(&mut prefix[4..8], xid);

            debug!(
                xid,
                attempt = attempt + 1,
                max_attempts,
                ?replay_policy,
                program,
                "sending RPC request"
            );
            let mut send_attempt = SendAttempt {
                bypass_readiness,
                used_generation: mux.generation(),
            };
            let res = mux
                .send_and_receive_inner(
                    xid,
                    OutgoingRecord {
                        prefix: &prefix,
                        body: msg_body,
                        data,
                        padding: data_pad,
                    },
                    timeout.min(
                        attempt_deadline.saturating_duration_since(tokio::time::Instant::now()),
                    ),
                    &mut send_attempt,
                )
                .await;

            match res {
                Ok(response_data) => {
                    trace!(xid, "RPC response received");
                    return parse_rpc_response(response_data, xid);
                }
                Err(mut e) => {
                    if e.request_transmission() == Some(crate::RequestTransmission::Sent) {
                        logical_transmission = crate::RequestTransmission::Sent;
                    } else if logical_transmission == crate::RequestTransmission::Sent {
                        e = NfsError::transport(crate::RequestTransmission::Sent, e);
                    }
                    if bypass_readiness {
                        return Err(e);
                    }
                    let kind = e.kind();
                    let is_conn_error = e.is_connection_lost();
                    let is_timeout = kind == std::io::ErrorKind::TimedOut;
                    if is_conn_error {
                        let recovery =
                            disconnect.get_or_insert_with(|| DisconnectRecovery::new(e, deadline));
                        // A request that never crossed the send boundary cannot
                        // have executed, so it does not consume a replay attempt:
                        // ONE_ATTEMPT (WRITE) must still resend after a reconnect.
                        // Only sends after a real transmission are bounded by the
                        // policy's attempt count.
                        if logical_transmission == crate::RequestTransmission::Sent {
                            attempt += 1;
                        }
                        if attempt >= max_attempts {
                            break;
                        }
                        let Some(backoff) = recovery.next_delay() else {
                            break;
                        };
                        debug!(
                            xid,
                            attempt,
                            max_attempts,
                            ?backoff,
                            "brief RPC connection recovery"
                        );
                        let reconnect = async {
                            tokio::time::sleep(backoff).await;
                            // Replace the link this attempt actually used, not the
                            // generation published before the send: an attempt
                            // admitted during REBINDING lands on the new writer.
                            mux.reconnect(send_attempt.used_generation).await
                        };
                        match tokio::time::timeout_at(recovery.deadline, reconnect).await {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) if error.is_connection_lost() => {}
                            Ok(Err(error)) => {
                                debug!(%error, "connection recovery failed; preserving initial disconnect");
                                break;
                            }
                            Err(_) => break,
                        }
                        continue;
                    } else if is_timeout {
                        attempt += 1;
                        if attempt >= max_attempts {
                            // Final timeout for a request that was already written.
                            // Retire the connection so later requests reconnect
                            // instead of each burning a full timeout on the same
                            // stalled socket. The request keeps its Sent/uncertain
                            // outcome; it is never replayed here.
                            //
                            // Only operations that cannot be replayed at the
                            // transport layer (`ONE_ATTEMPT`, i.e. ReplaySensitive)
                            // retire: a replayed read consumes its own retries, so a
                            // slow-but-alive server does not lose the connection and
                            // tear down every other request in flight on it.
                            if logical_transmission == crate::RequestTransmission::Sent
                                && replay_policy.max_attempts() == 1
                            {
                                mux.retire(send_attempt.used_generation);
                            }
                            last_error = Some(e);
                            continue;
                        }
                        // A guarded session-cached OPEN may recover its authoritative
                        // reply on a fresh link. Allow one idle rebind within the
                        // original call budget, preserving the exact request.
                        if replay_policy.rebind_on_idle_timeout
                            && !idle_rebound
                            && logical_transmission == crate::RequestTransmission::Sent
                            && mux.retire_if_idle(send_attempt.used_generation)
                        {
                            idle_rebound = true;
                        }
                        // Timeout — server may be slow but connection could still be alive.
                        // Retry without reconnect to avoid killing other in-flight requests.
                        warn!(
                            xid,
                            attempt,
                            max_attempts,
                            error = %e,
                            idle_rebound,
                            "RPC call timed out, retrying exact request"
                        );
                        last_error = Some(e);
                        continue;
                    } else {
                        if disconnect.is_some() {
                            debug!(xid, error = %e, "retry state failed; preserving initial disconnect");
                            break;
                        }
                        error!(xid, error = %e, "RPC call failed with non-retryable error");
                        return Err(e);
                    }
                }
            }
        }
        error!(
            max_attempts,
            ?replay_policy,
            elapsed_ms = start.elapsed().as_millis() as u64,
            program,
            "RPC retries exhausted, giving up"
        );
        if let Some(recovery) = disconnect {
            return Err(recovery.failure(logical_transmission));
        }
        Err(last_error.unwrap_or_else(|| {
            NfsError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "RPC total attempt budget exhausted",
            ))
        }))
    }

    pub(crate) async fn shutdown(&self) {
        self.nfs_mux.shutdown().await;
        if let Some(ref mount_mux) = self.mount_mux {
            mount_mux.shutdown().await;
        }
    }

    #[cfg(test)]
    pub(crate) async fn new_dummy() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stream_result, _accept_result) =
            tokio::join!(tokio::net::TcpStream::connect(addr), listener.accept());
        let stream = stream_result.unwrap();
        stream.set_nodelay(true).unwrap();
        let mux = StreamMux::from_stream(
            Box::new(stream),
            Endpoint::from(addr),
            Arc::new(crate::dialer::TcpDialer::new(false)),
        );
        Self {
            nfs_mux: mux,
            mount_mux: None,
        }
    }
}

/// Strip the RPC response envelope and return the NFS payload as a zero-copy `Bytes` slice.
///
/// Format: [xid(4)] [msgtype(4)] [msg_status(4)] [verf_flavor(4)] [verf_len(4)]
///         [verf_data…] [accept_stat(4)] [payload…]
fn parse_rpc_response(res: Bytes, xid: u32) -> Result<Bytes> {
    const MAX_AUTH_BODY: usize = 400; // RFC 5531 §8.2, opaque_auth.

    let read_u32 = |data: &[u8], p: usize| -> Result<u32> {
        if p + 4 > data.len() {
            return Err(NfsError::Rpc("response truncated".to_string()));
        }
        Ok(BigEndian::read_u32(&data[p..p + 4]))
    };

    if res.len() < 8 {
        error!(xid, response_len = res.len(), "RPC response too short");
        return Err(NfsError::Rpc("response too short".to_string()));
    }
    let res_xid = BigEndian::read_u32(&res[0..4]);
    let res_msgtype = BigEndian::read_u32(&res[4..8]);
    if res_xid != xid {
        error!(
            expected_xid = xid,
            actual_xid = res_xid,
            "RPC response XID mismatch"
        );
        return Err(NfsError::Rpc(
            "response id does not match expected one".to_string(),
        ));
    }
    if res_msgtype != MessageType::Response as u32 {
        error!(
            xid,
            msgtype = res_msgtype,
            "RPC response has unexpected message type"
        );
        return Err(NfsError::Rpc(
            "response type does not match expected one".to_string(),
        ));
    }

    // reply_body: [msg_status(4)] [verf_flavor(4)] [verf_len(4)] [verf_data] [accept_stat(4)] [data…]
    let mut pos = 8usize;
    let msg_status = read_u32(&res, pos)? as i32;
    pos += 4;
    if msg_status != MessageStatus::Accepted as i32 {
        error!(xid, msg_status, "RPC response rejected (bad status)");
        return Err(NfsError::Rpc(
            "could not parse response due to bad status".to_string(),
        ));
    }
    pos += 4; // skip verifier flavor
    let verf_len = read_u32(&res, pos)? as usize;
    pos += 4;
    let verf_padded = verf_len + (4 - verf_len % 4) % 4;
    if pos + verf_padded > res.len() {
        error!(
            xid,
            response_len = res.len(),
            "RPC response truncated (verifier)"
        );
        return Err(NfsError::Rpc("response truncated (verifier)".to_string()));
    }
    pos += verf_padded;
    let accept_status = read_u32(&res, pos)? as i32;
    pos += 4;
    if accept_status != AcceptStatus::Success as i32 {
        error!(xid, accept_status, "RPC request rejected by server");
        // RFC 5531 §9 defines a void body for GARBAGE_ARGS.
        if accept_status == AcceptStatus::GarbageArgs as i32
            && verf_len <= MAX_AUTH_BODY
            && pos == res.len()
        {
            return Err(NfsError::RpcGarbageArgs);
        }
        // Optional RPC extensions use the service-unavailable statuses to
        // detect support (PROG_UNAVAIL, PROG_MISMATCH, PROC_UNAVAIL).
        if matches!(accept_status, 1..=3) {
            return Err(NfsError::Unsupported(format!(
                "RPC service unavailable (accept status {accept_status})"
            )));
        }
        return Err(NfsError::Rpc("request rejected".to_string()));
    }

    // Zero-copy: slice off the RPC envelope, sharing the underlying buffer.
    Ok(res.slice(pos..))
}

#[derive(Debug, Clone, PartialEq)]
enum MessageType {
    Request = 0,
    Response = 1,
}

enum MessageStatus {
    Accepted = 0,
    #[allow(unused)]
    Denied = 1,
}

enum AcceptStatus {
    Success = 0,
    #[allow(unused)]
    ProgUnavail = 1,
    #[allow(unused)]
    ProgMismatch = 2,
    #[allow(unused)]
    ProcUnavail = 3,
    GarbageArgs = 4,
}

static XID: AtomicU32 = AtomicU32::new(0);

fn get_xid() -> u32 {
    // Seed with wall-clock time on the very first call; a CAS ensures only one thread seeds.
    if XID.load(Ordering::Relaxed) == 0 {
        XID.compare_exchange(0, get_current_time(), Ordering::Relaxed, Ordering::Relaxed)
            .ok();
    }
    XID.fetch_add(1, Ordering::Relaxed).wrapping_add(1)
}

pub(crate) fn get_current_time() -> u32 {
    let now = std::time::SystemTime::now();
    let since_epoch = now
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    (since_epoch.as_secs() as u32).wrapping_mul(1000) + since_epoch.subsec_millis()
}

#[cfg(test)]
mod stream_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn unavailable_rpc_services_do_not_hide_other_rpc_errors() {
        // RFC 5531 section 9 accepted_reply vectors, AUTH_NONE verifier.
        for accept in [1u32, 2, 3] {
            let mut reply: Vec<u8> = [42, 1, 0, 0, 0, accept]
                .into_iter()
                .flat_map(u32::to_be_bytes)
                .collect();
            if accept == 2 {
                // PROG_MISMATCH carries the supported low/high program versions.
                reply.extend_from_slice(&3u32.to_be_bytes());
                reply.extend_from_slice(&3u32.to_be_bytes());
            }
            assert!(matches!(
                parse_rpc_response(Bytes::from(reply), 42),
                Err(NfsError::Unsupported(_))
            ));
        }
        let mut oversized_verifier = vec![42u32, 1, 0, 0, 404];
        oversized_verifier.extend([0; 101]);
        oversized_verifier.push(4);
        for reply in [
            vec![42u32, 1, 0, 0, 0, 4, 0], // GARBAGE_ARGS with unexpected body
            oversized_verifier,            // GARBAGE_ARGS with malformed verifier
            vec![42, 1, 0, 0, 0, 5],       // SYSTEM_ERR
            vec![42, 1, 1, 1, 5],          // MSG_DENIED, AUTH_ERROR, AUTH_TOOWEAK
            vec![42, 1, 0, 0, 0],          // Missing accept status
        ] {
            let reply = reply
                .into_iter()
                .flat_map(u32::to_be_bytes)
                .collect::<Vec<_>>();
            assert!(matches!(
                parse_rpc_response(Bytes::from(reply), 42),
                Err(NfsError::Rpc(_))
            ));
        }
    }

    async fn read_test_record<S: AsyncRead + Unpin>(stream: &mut S) -> std::io::Result<Vec<u8>> {
        let marker = stream.read_u32().await?;
        let len = (marker & 0x7fff_ffff) as usize;
        let mut record = vec![0; len];
        stream.read_exact(&mut record).await?;
        Ok(record)
    }

    async fn write_test_rpc_reply<S: AsyncWrite + Unpin>(
        stream: &mut S,
        xid: u32,
        payload: &[u8],
    ) -> std::io::Result<()> {
        let mut reply = Vec::with_capacity(24 + payload.len());
        reply.extend_from_slice(&xid.to_be_bytes());
        reply.extend_from_slice(&(MessageType::Response as u32).to_be_bytes());
        reply.extend_from_slice(&(MessageStatus::Accepted as u32).to_be_bytes());
        reply.extend_from_slice(&0u32.to_be_bytes()); // AUTH_NONE
        reply.extend_from_slice(&0u32.to_be_bytes()); // verifier length
        reply.extend_from_slice(&(AcceptStatus::Success as u32).to_be_bytes());
        stream
            .write_u32(0x8000_0000 | reply.len().saturating_add(payload.len()) as u32)
            .await?;
        stream.write_all(&reply).await?;
        stream.write_all(payload).await
    }

    // RFC 5531 §11: successive records may share a TCP read.
    #[tokio::test]
    async fn fragmented_record_stops_exactly_before_the_next_marker() {
        let input = [
            0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 128, 0, 0, 3, 0, 7, 99, 128, 0, 0, 4, 0, 0, 0, 8,
        ];
        let mut reader = input.as_slice();
        let (xid, body) = read_one_response(&mut reader).await.unwrap();
        assert_eq!(xid, 7);
        assert_eq!(&body[..], &[0, 0, 0, 7, 99]);
        assert_eq!(read_one_response(&mut reader).await.unwrap().0, 8);
        for end in 4..17 {
            let err = read_one_response(&mut &input[..end]).await.unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
        }
    }

    #[tokio::test]
    async fn short_rpc_records_are_rejected_without_panicking() {
        for payload_len in 0..4usize {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                stream
                    .write_u32(0x8000_0000 | payload_len as u32)
                    .await
                    .unwrap();
                stream.write_all(&vec![0xa5; payload_len]).await.unwrap();
            });
            let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            let (reader, _) = stream.into_split();
            let mut reader = BufReader::new(reader);

            let error = read_one_response(&mut reader)
                .await
                .expect_err("an RPC record without an XID must be rejected");
            assert!(
                matches!(error, NfsError::Rpc(ref message) if message.contains("shorter than XID")),
                "short RPC record must produce a framing error, got: {error}"
            );
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn pending_call_preserves_short_rpc_record_as_a_protocol_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _request = read_test_record(&mut stream).await.unwrap();
            stream.write_u32(0x8000_0003).await.unwrap();
            stream.write_all(&[0xa5; 3]).await.unwrap();
        });
        let mux = StreamMux::connect(addr, true).await.unwrap();
        let client = Client::new(mux, None);
        let mut body = Vec::new();
        body.extend_from_slice(&RPC_VERSION.to_be_bytes());
        body.extend_from_slice(&NFS_PROG.to_be_bytes());
        body.extend_from_slice(&crate::nfs41::NFS4_VERSION.to_be_bytes());
        body.extend_from_slice(&0u32.to_be_bytes());
        let error = client
            .call(
                body,
                ReplayPolicy::ONE_ATTEMPT,
                std::time::Duration::from_secs(1),
            )
            .await
            .expect_err("short record must fail the pending RPC call");
        assert!(
            matches!(error, NfsError::Rpc(ref message) if message.contains("shorter than XID")),
            "RPC framing type was not preserved: {error}"
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn concurrent_reconnect_observers_run_one_effective_rebind() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = Arc::new(Notify::new());
        let accepted_for_server = Arc::clone(&accepted);
        let server = tokio::spawn(async move {
            let (first, _) = listener.accept().await?;
            let (second, _) = listener.accept().await?;
            accepted_for_server.notify_one();
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            Ok::<_, std::io::Error>((first, second))
        });
        let mux = StreamMux::connect(addr, true).await.unwrap();
        let binds = Arc::new(AtomicUsize::new(0));
        let binds_for_handler = Arc::clone(&binds);
        mux.set_reconnect_handler(Arc::new(move |_client, generation| {
            let binds = Arc::clone(&binds_for_handler);
            Box::pin(async move {
                assert_eq!(generation, 1);
                binds.fetch_add(1, Ordering::AcqRel);
                Ok(())
            })
        }))
        .unwrap();

        let tasks = (0..64)
            .map(|_| {
                let mux = Arc::clone(&mux);
                tokio::spawn(async move { mux.reconnect(0).await })
            })
            .collect::<Vec<_>>();
        accepted.notified().await;
        for task in tasks {
            task.await.unwrap().unwrap();
        }
        assert_eq!(binds.load(Ordering::Acquire), 1);
        assert_eq!(mux.generation(), 1);
        assert_eq!(mux.readiness.load(Ordering::Acquire), CONNECTION_READY);
        server.abort();
    }

    #[tokio::test]
    async fn failed_rebind_marks_replacement_connection_unready() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (first, _) = listener.accept().await?;
            let (second, _) = listener.accept().await?;
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            Ok::<_, std::io::Error>((first, second))
        });
        let mux = StreamMux::connect(addr, true).await.unwrap();
        mux.set_reconnect_handler(Arc::new(|_client, _generation| {
            Box::pin(async { Err(NfsError::Rpc("injected bind failure".to_string())) })
        }))
        .unwrap();

        assert!(mux.reconnect(0).await.is_err());
        assert_eq!(mux.readiness.load(Ordering::Acquire), CONNECTION_FAILED);
        assert_eq!(
            mux.wait_until_ready()
                .await
                .unwrap_err()
                .transport_error_kind(),
            Some(std::io::ErrorKind::NotConnected)
        );
        let mut send_attempt = SendAttempt {
            bypass_readiness: false,
            used_generation: 0,
        };
        let error = mux
            .send_and_receive_inner(
                7,
                OutgoingRecord {
                    prefix: &[0; 12],
                    body: &[],
                    data: &[],
                    padding: 0,
                },
                std::time::Duration::from_millis(10),
                &mut send_attempt,
            )
            .await
            .expect_err("failed readiness must reject before sending");
        assert_eq!(
            error.request_transmission(),
            Some(crate::RequestTransmission::NotSent)
        );
        server.abort();
    }

    #[tokio::test]
    async fn cancelled_rebind_marks_replacement_connection_unready() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (first, _) = listener.accept().await?;
            let (second, _) = listener.accept().await?;
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            Ok::<_, std::io::Error>((first, second))
        });
        let mux = StreamMux::connect(addr, true).await.unwrap();
        let entered = Arc::new(Notify::new());
        let entered_for_handler = Arc::clone(&entered);
        mux.set_reconnect_handler(Arc::new(move |_client, _generation| {
            let entered = Arc::clone(&entered_for_handler);
            Box::pin(async move {
                entered.notify_one();
                std::future::pending::<Result<()>>().await
            })
        }))
        .unwrap();

        let mux_for_task = Arc::clone(&mux);
        let task = tokio::spawn(async move { mux_for_task.reconnect(0).await });
        entered.notified().await;
        task.abort();
        let _ = task.await;
        assert_eq!(mux.readiness.load(Ordering::Acquire), CONNECTION_FAILED);
        assert_eq!(
            mux.wait_until_ready()
                .await
                .unwrap_err()
                .transport_error_kind(),
            Some(std::io::ErrorKind::NotConnected)
        );
        server.abort();
    }

    #[test]
    fn message_rpc_version() {
        // Program field is at offset 4 in the body: rpcvers(4) prog(4) vers(4) proc(4)
        let body = vec![0u8, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 4, 0, 0, 0, 5];
        assert_eq!(BigEndian::read_u32(&body[0..4]), 2);
    }

    #[test]
    fn message_program() {
        let body = vec![0u8, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 4, 0, 0, 0, 5];
        assert_eq!(BigEndian::read_u32(&body[4..8]), 3);
    }

    #[test]
    fn message_version() {
        let body = vec![0u8, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 4, 0, 0, 0, 5];
        assert_eq!(BigEndian::read_u32(&body[8..12]), 4);
    }

    #[test]
    fn message_procedure() {
        let body = vec![0u8, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 4, 0, 0, 0, 5];
        assert_eq!(BigEndian::read_u32(&body[12..16]), 5);
    }

    #[tokio::test]
    async fn portmap_error_includes_underlying_detail() {
        // Connect to a localhost port nobody listens on → ConnectionRefused
        let dead_addr: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
        let auth = Auth::new_null();
        let dialer: Arc<dyn Dialer> = Arc::new(crate::dialer::TcpDialer::new(false));
        let res = portmap(
            &dialer,
            &[Endpoint::from(dead_addr)],
            NFS_PROG,
            NFS3_VERSION,
            &auth,
            2,
        )
        .await;
        let err = res.expect_err("dead port should fail");
        let msg = err.to_string();
        assert!(
            msg.contains("127.0.0.1:1")
                || msg.to_lowercase().contains("refused")
                || msg.to_lowercase().contains("connect"),
            "portmap error should expose underlying detail, got: {}",
            msg
        );
    }

    #[tokio::test]
    async fn retransmission_changes_only_xid_and_preserves_zero_copy_payload() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let first = read_test_record(&mut stream).await?;
            let second = read_test_record(&mut stream).await?;
            if first.len() < 8 || second.len() < 8 {
                return Err(std::io::Error::other("RPC request too short"));
            }
            if first[0..4] == second[0..4] {
                return Err(std::io::Error::other(
                    "transport attempts must use distinct XIDs",
                ));
            }
            if first[4..] != second[4..] {
                return Err(std::io::Error::other(
                    "logical request changed across retransmission",
                ));
            }
            let xid = BigEndian::read_u32(&second[0..4]);
            write_test_rpc_reply(&mut stream, xid, b"cached-result").await?;
            Ok::<(Vec<u8>, Vec<u8>), std::io::Error>((first, second))
        });

        let mux = StreamMux::connect(addr, true).await.unwrap();
        let client = Client::new(mux, None);
        let payload = Bytes::from(vec![0x5a; 64 * 1024]);
        let payload_ptr = payload.as_ptr();
        let session_id = [0x33; 16];
        let state_id = [0x44; 16];
        let builder = crate::nfs41::compound::CompoundBuilder::new("retry-write")
            .sequence(&session_id, 17, 3, 7)
            .putfh(b"file-handle")
            .write_header(&state_id, 4096, 2, payload.len() as u32)
            .apply_sequence_cache_policy(4096)
            .unwrap();
        let mut body = Vec::new();
        builder.encode_with_header(&Auth::new_null(), crate::nfs41::MinorVersion::V1, &mut body);
        let response = client
            .call_with_data(
                &body,
                &payload,
                ReplayPolicy::byte_identical(2),
                std::time::Duration::from_millis(20),
            )
            .await
            .unwrap();
        assert_eq!(response, b"cached-result"[..]);
        assert_eq!(payload.as_ptr(), payload_ptr);

        let (first, second) = server.await.unwrap().unwrap();
        let mut request_identity = Vec::from(session_id);
        request_identity.extend_from_slice(&17u32.to_be_bytes());
        request_identity.extend_from_slice(&3u32.to_be_bytes());
        assert!(
            first
                .windows(request_identity.len())
                .any(|window| window == request_identity)
        );
        assert_eq!(&first[first.len() - payload.len()..], payload.as_ref());
        assert_eq!(&second[second.len() - payload.len()..], payload.as_ref());
        client.shutdown().await;
    }

    #[tokio::test]
    async fn one_attempt_does_not_retransmit_and_preserves_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let first = read_test_record(&mut stream).await?;
            let second = tokio::time::timeout(
                std::time::Duration::from_millis(80),
                read_test_record(&mut stream),
            )
            .await;
            Ok::<(Vec<u8>, bool), std::io::Error>((first, second.is_ok()))
        });

        let mux = StreamMux::connect(addr, true).await.unwrap();
        let client = Client::new(mux, None);
        let mut body = Vec::new();
        body.extend_from_slice(&RPC_VERSION.to_be_bytes());
        body.extend_from_slice(&NFS_PROG.to_be_bytes());
        body.extend_from_slice(&crate::nfs41::NFS4_VERSION.to_be_bytes());
        body.extend_from_slice(&1u32.to_be_bytes());

        let err = client
            .call(
                body,
                ReplayPolicy::ONE_ATTEMPT,
                std::time::Duration::from_millis(20),
            )
            .await
            .expect_err("an unanswered one-attempt call must time out");
        assert!(
            err.kind() == std::io::ErrorKind::TimedOut
                && err.request_transmission() == Some(crate::RequestTransmission::Sent),
            "one-attempt call must preserve its authoritative timeout: {err}"
        );

        let (first, saw_second) = server.await.unwrap().unwrap();
        assert!(!first.is_empty());
        assert!(!saw_second, "one-attempt policy must not retransmit");
        client.shutdown().await;
    }

    #[tokio::test]
    async fn one_attempt_connection_failure_does_not_reconnect() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut first_stream, _) = listener.accept().await?;
            let first = read_test_record(&mut first_stream).await?;
            drop(first_stream);
            let reconnected =
                tokio::time::timeout(std::time::Duration::from_millis(250), listener.accept())
                    .await
                    .is_ok();
            Ok::<(Vec<u8>, bool), std::io::Error>((first, reconnected))
        });

        let mux = StreamMux::connect(addr, true).await.unwrap();
        let client = Client::new(mux, None);
        let mut body = Vec::new();
        body.extend_from_slice(&RPC_VERSION.to_be_bytes());
        body.extend_from_slice(&NFS_PROG.to_be_bytes());
        body.extend_from_slice(&crate::nfs41::NFS4_VERSION.to_be_bytes());
        body.extend_from_slice(&1u32.to_be_bytes());
        let err = client
            .call(
                body,
                ReplayPolicy::ONE_ATTEMPT,
                std::time::Duration::from_secs(1),
            )
            .await
            .expect_err("closed connection must fail the call");
        assert_eq!(
            err.request_transmission(),
            Some(crate::RequestTransmission::Sent)
        );
        assert!(matches!(
            err.kind(),
            std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::UnexpectedEof
        ));

        let (first, reconnected) = server.await.unwrap().unwrap();
        assert!(!first.is_empty());
        assert!(!reconnected, "one-attempt policy must not reconnect");
        client.shutdown().await;
    }

    #[tokio::test]
    async fn logical_request_keeps_sent_evidence_after_a_later_before_send_failure() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut first_stream, _) = listener.accept().await?;
            let first = read_test_record(&mut first_stream).await?;
            drop(first_stream);
            let (_replacement, _) = listener.accept().await?;
            Ok::<Vec<u8>, std::io::Error>(first)
        });

        let mux = StreamMux::connect(addr, true).await.unwrap();
        mux.set_reconnect_handler(Arc::new(|_client, _generation| {
            Box::pin(async { Err(NfsError::Rpc("injected bind failure".to_string())) })
        }))
        .unwrap();
        let client = Client::new(mux, None);
        let mut body = Vec::new();
        body.extend_from_slice(&RPC_VERSION.to_be_bytes());
        body.extend_from_slice(&NFS_PROG.to_be_bytes());
        body.extend_from_slice(&crate::nfs41::NFS4_VERSION.to_be_bytes());
        body.extend_from_slice(&1u32.to_be_bytes());

        let error = client
            .call(
                body,
                ReplayPolicy::byte_identical(2),
                std::time::Duration::from_secs(1),
            )
            .await
            .expect_err("failed rebind must fail the logical request");

        assert_eq!(
            error.request_transmission(),
            Some(crate::RequestTransmission::Sent),
            "an earlier sent attempt must remain authoritative"
        );
        assert!(!server.await.unwrap().unwrap().is_empty());
        client.shutdown().await;
    }

    #[tokio::test]
    async fn byte_identical_replay_reconnects_once_after_connection_failure() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut first_stream, _) = listener.accept().await?;
            let first = read_test_record(&mut first_stream).await?;
            drop(first_stream);

            let (mut second_stream, _) = listener.accept().await?;
            let second = read_test_record(&mut second_stream).await?;
            let xid = BigEndian::read_u32(&second[0..4]);
            write_test_rpc_reply(&mut second_stream, xid, b"after-reconnect").await?;
            Ok::<(Vec<u8>, Vec<u8>), std::io::Error>((first, second))
        });

        let mux = StreamMux::connect(addr, true).await.unwrap();
        let client = Client::new(mux, None);
        let mut body = Vec::new();
        body.extend_from_slice(&RPC_VERSION.to_be_bytes());
        body.extend_from_slice(&NFS_PROG.to_be_bytes());
        body.extend_from_slice(&crate::nfs41::NFS4_VERSION.to_be_bytes());
        body.extend_from_slice(&1u32.to_be_bytes());
        let response = client
            .call(
                body,
                ReplayPolicy::byte_identical(2),
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert_eq!(response, b"after-reconnect"[..]);

        let (first, second) = server.await.unwrap().unwrap();
        assert_ne!(&first[0..4], &second[0..4], "attempts need fresh XIDs");
        assert_eq!(&first[4..], &second[4..], "logical request must be stable");
        client.shutdown().await;
    }

    #[test]
    #[should_panic(expected = "requires at least 2 attempts")]
    fn byte_identical_replay_requires_multiple_attempts() {
        let _ = ReplayPolicy::byte_identical(1);
    }

    #[tokio::test]
    async fn cancelled_rpc_removes_pending_xid() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (received_tx, received_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let _request = read_test_record(&mut stream).await?;
            let _ = received_tx.send(());
            std::future::pending::<()>().await;
            #[allow(unreachable_code)]
            Ok::<(), std::io::Error>(())
        });

        let mux = StreamMux::connect(addr, true).await.unwrap();
        let client = Client::new(Arc::clone(&mux), None);
        let mut body = Vec::new();
        body.extend_from_slice(&RPC_VERSION.to_be_bytes());
        body.extend_from_slice(&NFS_PROG.to_be_bytes());
        body.extend_from_slice(&crate::nfs41::NFS4_VERSION.to_be_bytes());
        body.extend_from_slice(&1u32.to_be_bytes());
        let call_client = client.clone();
        let call = tokio::spawn(async move {
            call_client
                .call(
                    body,
                    ReplayPolicy::ONE_ATTEMPT,
                    std::time::Duration::from_secs(30),
                )
                .await
        });
        received_rx.await.unwrap();
        call.abort();
        let _ = call.await;
        tokio::task::yield_now().await;
        assert_eq!(mux.pending.lock().unwrap().len(), 0);

        server.abort();
        let _ = server.await;
        client.shutdown().await;
    }
    fn nfs_test_body() -> Vec<u8> {
        [RPC_VERSION, NFS_PROG, 4, 1]
            .into_iter()
            .flat_map(u32::to_be_bytes)
            .collect()
    }

    #[tokio::test]
    async fn reconnect_redials_the_same_endpoint_through_the_dialer() {
        let dialer = Arc::new(crate::dialer::ScriptedDialer::default());
        let mut first = dialer.accept();
        let mut second = dialer.accept();
        let server = tokio::spawn(async move {
            // The first connection dies after taking the request.
            read_test_record(&mut first).await.unwrap();
            drop(first);
            let record = read_test_record(&mut second).await.unwrap();
            write_test_rpc_reply(&mut second, BigEndian::read_u32(&record[..4]), b"ok")
                .await
                .unwrap();
        });
        let endpoint = Endpoint::new("nfs.example.internal", 2049);
        let mux = StreamMux::dial(dialer.clone(), endpoint.clone())
            .await
            .unwrap();
        let client = Client::new(mux, None);
        let reply = client
            .call(
                nfs_test_body(),
                ReplayPolicy::byte_identical(2),
                std::time::Duration::from_secs(3),
            )
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(reply, Bytes::from_static(b"ok"));
        assert_eq!(dialer.dialed(), vec![endpoint.clone(), endpoint]);
        client.shutdown().await;
    }

    #[tokio::test]
    async fn sent_timeout_retires_connection_and_next_call_uses_a_fresh_one() {
        let dialer = Arc::new(crate::dialer::ScriptedDialer::default());
        let mut first = dialer.accept();
        let mut second = dialer.accept();
        let server = tokio::spawn(async move {
            // First connection: consume the request but never answer, so the
            // client observes a Sent request that timed out.
            read_test_record(&mut first).await.unwrap();
            // Second connection: answer normally.
            let record = read_test_record(&mut second).await.unwrap();
            write_test_rpc_reply(&mut second, BigEndian::read_u32(&record[..4]), b"ok")
                .await
                .unwrap();
            std::future::pending::<()>().await;
        });
        let endpoint = Endpoint::new("nfs.example.internal", 2049);
        let mux = StreamMux::dial(dialer.clone(), endpoint).await.unwrap();
        let client = Client::new(Arc::clone(&mux), None);

        let error = client
            .call(
                nfs_test_body(),
                ReplayPolicy::ONE_ATTEMPT,
                std::time::Duration::from_millis(100),
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(
            error.request_transmission(),
            Some(crate::RequestTransmission::Sent)
        );
        assert!(
            mux.is_retired(mux.generation()),
            "a Sent request that timed out must retire the connection"
        );

        // The following call must reconnect instead of queueing behind the
        // stalled socket; otherwise every later call burns its own timeout.
        let reply = client
            .call(
                nfs_test_body(),
                ReplayPolicy::ONE_ATTEMPT,
                std::time::Duration::from_secs(3),
            )
            .await
            .unwrap();
        assert_eq!(reply, Bytes::from_static(b"ok"));
        assert_eq!(mux.generation(), 1);

        client.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn retired_connection_fails_before_send_when_redial_is_refused() {
        let dialer = Arc::new(crate::dialer::ScriptedDialer::default());
        let mut first = dialer.accept();
        let server = tokio::spawn(async move {
            read_test_record(&mut first).await.unwrap();
            std::future::pending::<()>().await;
        });
        let endpoint = Endpoint::new("nfs.example.internal", 2049);
        let mux = StreamMux::dial(dialer.clone(), endpoint).await.unwrap();
        let client = Client::new(Arc::clone(&mux), None);

        let _ = client
            .call(
                nfs_test_body(),
                ReplayPolicy::ONE_ATTEMPT,
                std::time::Duration::from_millis(100),
            )
            .await
            .unwrap_err();
        assert!(mux.is_retired(mux.generation()));

        // No queued connection: the retry must fail before writing and must not
        // put the request on the retired socket.
        let error = client
            .call(
                nfs_test_body(),
                ReplayPolicy::ONE_ATTEMPT,
                std::time::Duration::from_millis(500),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.request_transmission(),
            Some(crate::RequestTransmission::NotSent)
        );
        assert_eq!(mux.generation(), 0);

        client.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn timeout_before_sending_does_not_retire_connection() {
        let client = Client::new_dummy().await;
        client
            .nfs_mux
            .readiness
            .store(CONNECTION_REBINDING, Ordering::Release);
        let error = client
            .call(
                nfs_test_body(),
                ReplayPolicy::ONE_ATTEMPT,
                std::time::Duration::from_millis(20),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.request_transmission(),
            Some(crate::RequestTransmission::NotSent)
        );
        assert!(
            !client.nfs_mux.is_retired(client.nfs_mux.generation()),
            "a request that never reached the socket must not retire the connection"
        );
        client.shutdown().await;
    }

    #[tokio::test]
    async fn session_cached_timeout_rebinds_and_replays_exact_body() {
        let dialer = Arc::new(crate::dialer::ScriptedDialer::default());
        let mut first = dialer.accept();
        let mut second = dialer.accept();
        let server = tokio::spawn(async move {
            let original = read_test_record(&mut first).await.unwrap();
            let replay = read_test_record(&mut second).await.unwrap();
            assert_eq!(original[4..], replay[4..]);
            write_test_rpc_reply(&mut second, BigEndian::read_u32(&replay[..4]), b"ok")
                .await
                .unwrap();
            std::future::pending::<()>().await;
        });
        let endpoint = Endpoint::new("nfs.example.internal", 2049);
        let mux = StreamMux::dial(dialer.clone(), endpoint).await.unwrap();
        let client = Client::new(Arc::clone(&mux), None);
        let reply = client
            .call(
                nfs_test_body(),
                ReplayPolicy::session_cached(3),
                std::time::Duration::from_millis(100),
            )
            .await
            .unwrap();
        assert_eq!(reply, Bytes::from_static(b"ok"));
        assert_eq!(mux.generation(), 1);
        assert_eq!(dialer.dialed().len(), 2);
        client.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn idle_timeout_does_not_retire_with_another_pending_request() {
        let dialer = Arc::new(crate::dialer::ScriptedDialer::default());
        let _connection = dialer.accept();
        let endpoint = Endpoint::new("nfs.example.internal", 2049);
        let mux = StreamMux::dial(dialer.clone(), endpoint).await.unwrap();
        let (tx, _rx) = oneshot::channel();
        mux.pending.lock().unwrap().insert(11, tx);
        assert!(!mux.retire_if_idle(0));
        assert!(!mux.is_retired(0));
        mux.pending.lock().unwrap().remove(&11);
        assert!(mux.retire_if_idle(0));
        assert!(mux.is_retired(0));
        mux.shutdown().await;
    }

    #[tokio::test]
    async fn replayed_timeout_does_not_retire_the_connection() {
        let dialer = Arc::new(crate::dialer::ScriptedDialer::default());
        let mut first = dialer.accept();
        let server = tokio::spawn(async move {
            read_test_record(&mut first).await.unwrap();
            // Swallow the replay as well: the client must not reconnect between
            // attempts, and a replayable call must leave the link for the next
            // caller instead of retiring it.
            read_test_record(&mut first).await.unwrap();
            std::future::pending::<()>().await;
        });
        let endpoint = Endpoint::new("nfs.example.internal", 2049);
        let mux = StreamMux::dial(dialer.clone(), endpoint).await.unwrap();
        let client = Client::new(mux, None);

        let error = client
            .call(
                nfs_test_body(),
                ReplayPolicy::byte_identical(2),
                std::time::Duration::from_millis(100),
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(
            dialer.dialed().len(),
            1,
            "a replayable call must not reconnect between attempts"
        );
        assert!(
            !client.nfs_mux.is_retired(client.nfs_mux.generation()),
            "only ReplaySensitive (ONE_ATTEMPT) timeouts retire the connection"
        );

        client.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn retiring_a_generation_does_not_retire_its_successor() {
        let client = Client::new_dummy().await;
        let mux = &client.nfs_mux;
        let current = mux.generation();

        mux.retire(current);

        assert!(mux.is_retired(current));
        assert!(
            !mux.is_retired(current + 1),
            "the connection built by reconnect (generation + 1) must stay usable"
        );
        client.shutdown().await;
    }

    #[tokio::test]
    async fn replayable_request_keeps_sent_evidence_when_retired_redial_fails() {
        let dialer = Arc::new(crate::dialer::ScriptedDialer::default());
        let mut first = dialer.accept();
        let _second = dialer.accept();
        let (sent_tx, sent_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            read_test_record(&mut first).await.unwrap();
            let _ = sent_tx.send(());
            std::future::pending::<()>().await;
        });
        let endpoint = Endpoint::new("nfs.example.internal", 2049);
        let mux = StreamMux::dial(dialer.clone(), endpoint).await.unwrap();
        mux.set_reconnect_handler(Arc::new(|_client, _generation| {
            Box::pin(async { Err(NfsError::Rpc("injected bind failure".to_string())) })
        }))
        .unwrap();

        let call = tokio::spawn({
            let mux = Arc::clone(&mux);
            async move {
                Client::new(mux, None)
                    .call(
                        nfs_test_body(),
                        ReplayPolicy::byte_identical(2),
                        std::time::Duration::from_millis(200),
                    )
                    .await
            }
        });
        sent_rx.await.unwrap();
        // Simulate a concurrent ONE_ATTEMPT request retiring the link after this
        // replayable request has already been written to it.
        mux.retire(mux.generation());

        let error = call.await.unwrap().unwrap_err();
        assert_eq!(
            error.request_transmission(),
            Some(crate::RequestTransmission::Sent),
            "already-sent evidence must survive a failed retirement redial"
        );

        mux.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn request_admitted_during_rebind_retires_the_connection_it_used() {
        let dialer = Arc::new(crate::dialer::ScriptedDialer::default());
        let _first = dialer.accept();
        let mut second = dialer.accept();
        let server = tokio::spawn(async move {
            // The rebound connection receives the request but never answers it.
            read_test_record(&mut second).await.unwrap();
            std::future::pending::<()>().await;
        });
        let endpoint = Endpoint::new("nfs.example.internal", 2049);
        let mux = StreamMux::dial(dialer.clone(), endpoint).await.unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            mux.set_reconnect_handler(Arc::new(move |_client, _generation| {
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                Box::pin(async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok(())
                })
            }))
            .unwrap();
        }
        let rebind = tokio::spawn({
            let mux = Arc::clone(&mux);
            async move { mux.reconnect(0).await }
        });
        entered.notified().await;

        // Admitted while the mux is REBINDING: the pre-send generation is the
        // old one, but the write below lands on the new connection.
        let call = tokio::spawn({
            let mux = Arc::clone(&mux);
            async move {
                Client::new(mux, None)
                    .call(
                        nfs_test_body(),
                        ReplayPolicy::ONE_ATTEMPT,
                        std::time::Duration::from_millis(300),
                    )
                    .await
            }
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        release.notify_one();

        let error = call.await.unwrap().unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(
            error.request_transmission(),
            Some(crate::RequestTransmission::Sent)
        );
        assert_eq!(mux.generation(), 1);
        assert!(
            mux.is_retired(mux.generation()),
            "the retired generation must be the one whose writer sent the request"
        );

        rebind.await.unwrap().unwrap();
        mux.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn connection_error_on_the_rebind_link_replaces_that_link() {
        let dialer = Arc::new(crate::dialer::ScriptedDialer::default());
        let _first = dialer.accept();
        let mut second = dialer.accept();
        let mut third = dialer.accept();
        let endpoint = Endpoint::new("nfs.example.internal", 2049);
        let mux = StreamMux::dial(dialer.clone(), endpoint).await.unwrap();

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let rebinds = Arc::new(AtomicUsize::new(0));
        {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            let rebinds = Arc::clone(&rebinds);
            mux.set_reconnect_handler(Arc::new(move |_client, _generation| {
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                let rebinds = Arc::clone(&rebinds);
                Box::pin(async move {
                    // Hold the first BIND open so the call below is admitted
                    // while `generation` still names the old link.
                    if rebinds.fetch_add(1, Ordering::SeqCst) == 0 {
                        entered.notify_one();
                        release.notified().await;
                    }
                    Ok(())
                })
            }))
            .unwrap();
        }

        let server = tokio::spawn(async move {
            // The rebound link takes the request and dies; the client must
            // replace *that* link, not the already-replaced predecessor.
            read_test_record(&mut second).await.unwrap();
            drop(second);
            let record = read_test_record(&mut third).await.unwrap();
            write_test_rpc_reply(&mut third, BigEndian::read_u32(&record[..4]), b"ok")
                .await
                .unwrap();
            std::future::pending::<()>().await;
        });

        let rebind = tokio::spawn({
            let mux = Arc::clone(&mux);
            async move { mux.reconnect(0).await }
        });
        entered.notified().await;

        let call = tokio::spawn({
            let mux = Arc::clone(&mux);
            async move {
                Client::new(mux, None)
                    .call(
                        nfs_test_body(),
                        ReplayPolicy::byte_identical(2),
                        std::time::Duration::from_secs(2),
                    )
                    .await
            }
        });
        // Let the call capture generation 0 and block on readiness, then finish
        // the BIND so its write lands on generation 1.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(mux.generation(), 0);
        release.notify_one();

        let reply = call.await.unwrap().unwrap();
        assert_eq!(reply, Bytes::from_static(b"ok"));
        assert_eq!(
            mux.generation(),
            2,
            "the failed rebound link must be replaced by a new generation"
        );
        assert_eq!(
            dialer.dialed().len(),
            3,
            "recovery must redial instead of retrying on the dead rebound link"
        );

        rebind.await.unwrap().unwrap();
        mux.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn rpc_timeout_includes_waiting_for_writer() {
        let client = Client::new_dummy().await;
        let writer = client.nfs_mux.writer.lock().await;
        let result = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            client.call(
                nfs_test_body(),
                ReplayPolicy::ONE_ATTEMPT,
                std::time::Duration::from_millis(20),
            ),
        )
        .await
        .expect("RPC deadline must include lock admission")
        .unwrap_err();
        assert_eq!(result.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(
            result.request_transmission(),
            Some(crate::RequestTransmission::NotSent)
        );
        drop(writer);
        client.shutdown().await;
    }

    #[tokio::test]
    async fn portmap_rejects_short_and_out_of_range_results() {
        for payload in [
            vec![],
            vec![0; 3],
            65536u32.to_be_bytes().to_vec(),
            0u32.to_be_bytes().to_vec(),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                for data in [vec![], payload] {
                    let record = read_test_record(&mut stream).await.unwrap();
                    let xid = BigEndian::read_u32(&record[..4]);
                    write_test_rpc_reply(&mut stream, xid, &data).await.unwrap();
                }
            });
            let client = Client::new(StreamMux::connect(addr, true).await.unwrap(), None);
            assert!(
                portmap_calls(&client, NFS_PROG, 3, &Auth::new_null(), 2)
                    .await
                    .is_err()
            );
            client.shutdown().await;
            server.await.unwrap();
        }
    }

    /// TCP with a 1 KiB send buffer, so a large record stays partially written.
    struct SmallSendBufferDialer;

    #[async_trait::async_trait]
    impl Dialer for SmallSendBufferDialer {
        async fn dial(&self, endpoint: &Endpoint) -> std::io::Result<BoxedRpcStream> {
            let addr = endpoint
                .socket_addr()
                .expect("test endpoint is an IP literal");
            let stream = tokio::net::TcpStream::connect(addr).await?;
            socket2::SockRef::from(&stream).set_send_buffer_size(1024)?;
            Ok(Box::new(stream))
        }
    }

    async fn unfinished_frame_is_discarded(cancel: bool) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (started_tx, started_rx) = oneshot::channel();
        let (drain_tx, drain_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let marker = stream.read_u32().await.unwrap();
            started_tx.send(()).unwrap();
            drain_rx.await.unwrap();
            let mut received = Vec::new();
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                stream.read_to_end(&mut received),
            )
            .await
            .expect("cancelled partial frame must close its socket")
            .unwrap();
            assert!(received.len() < (marker & 0x7fffffff) as usize);
            let (mut stream, _) = listener.accept().await.unwrap();
            let record = read_test_record(&mut stream).await.unwrap();
            assert_eq!(&record[8..], &nfs_test_body());
            write_test_rpc_reply(&mut stream, BigEndian::read_u32(&record[..4]), b"ok")
                .await
                .unwrap();
        });
        let mux = StreamMux::dial(Arc::new(SmallSendBufferDialer), Endpoint::from(addr))
            .await
            .unwrap();
        let client = Client::new(mux, None);
        let task_client = client.clone();
        let call = tokio::spawn(async move {
            task_client
                .call_with_data(
                    &nfs_test_body(),
                    &vec![1; 16 * 1024 * 1024],
                    ReplayPolicy::ONE_ATTEMPT,
                    if cancel {
                        std::time::Duration::from_secs(10)
                    } else {
                        std::time::Duration::from_millis(20)
                    },
                )
                .await
        });
        started_rx.await.unwrap();
        if cancel {
            call.abort();
            let _ = call.await;
        } else {
            let error = call.await.unwrap().unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
            assert_eq!(
                error.request_transmission(),
                Some(crate::RequestTransmission::Sent)
            );
        }
        drain_tx.send(()).unwrap();
        let result = client
            .call(
                nfs_test_body(),
                ReplayPolicy::byte_identical(2),
                std::time::Duration::from_secs(3),
            )
            .await;
        server.await.unwrap();
        assert_eq!(result.unwrap(), Bytes::from_static(b"ok"));
        client.shutdown().await;
    }
    #[tokio::test]
    async fn cancelling_partial_frame_closes_stream_and_next_call_reconnects() {
        unfinished_frame_is_discarded(true).await;
    }

    #[tokio::test]
    async fn sending_deadline_discards_partial_frame() {
        unfinished_frame_is_discarded(false).await;
    }

    #[tokio::test]
    async fn rpc_timeout_includes_readiness() {
        let client = Client::new_dummy().await;
        client
            .nfs_mux
            .readiness
            .store(CONNECTION_REBINDING, Ordering::Release);
        let error = client
            .call(
                nfs_test_body(),
                ReplayPolicy::ONE_ATTEMPT,
                std::time::Duration::from_millis(20),
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(
            error.request_transmission(),
            Some(crate::RequestTransmission::NotSent)
        );
        client.shutdown().await;
    }
    #[tokio::test]
    async fn short_recovery_preserves_later_transmission_after_initial_before_send_failure() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (first, _) = listener.accept().await.unwrap();
            drop(first);
            let (mut replacement, _) = listener.accept().await.unwrap();
            read_test_record(&mut replacement).await.unwrap();
            std::future::pending::<()>().await;
        });
        let mux = StreamMux::connect(addr, true).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while mux.failed_generation.load(Ordering::Acquire) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let client = Client::new(mux, None);
        let error = tokio::time::timeout(
            std::time::Duration::from_millis(750),
            client.call(
                nfs_test_body(),
                ReplayPolicy::byte_identical(100),
                std::time::Duration::from_secs(5),
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            error.transport_error_kind(),
            Some(std::io::ErrorKind::NotConnected)
        );
        assert_eq!(
            error.request_transmission(),
            Some(crate::RequestTransmission::Sent)
        );
        client.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn default_disconnect_recovery_tolerates_brief_flaps() {
        for flap_ms in [50, 120, 250] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let started = tokio::time::Instant::now();
                let mut frames = Vec::new();
                loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let frame = read_test_record(&mut stream).await.unwrap();
                    if started.elapsed() >= std::time::Duration::from_millis(flap_ms) {
                        write_test_rpc_reply(
                            &mut stream,
                            BigEndian::read_u32(&frame[..4]),
                            b"recovered",
                        )
                        .await
                        .unwrap();
                        frames.push(frame);
                        break;
                    }
                    frames.push(frame);
                }
                frames
            });
            let client = Client::new(StreamMux::connect(addr, true).await.unwrap(), None);
            let result = tokio::time::timeout(
                std::time::Duration::from_millis(750),
                client.call(
                    nfs_test_body(),
                    ReplayPolicy::byte_identical(100),
                    std::time::Duration::from_secs(5),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(result, Bytes::from_static(b"recovered"));
            let frames = server.await.unwrap();
            assert!(
                (2..=5).contains(&frames.len()),
                "bounded reconnect attempts: {}",
                frames.len()
            );
            for frame in &frames[1..] {
                assert_eq!(
                    &frames[0][4..],
                    &frame[4..],
                    "retries preserve the logical request"
                );
            }
            client.shutdown().await;
        }
    }

    #[tokio::test]
    async fn lost_rebind_connection_cannot_replace_the_initial_disconnect_with_rpc_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.unwrap();
            read_test_record(&mut first).await.unwrap();
            drop(first);
            let (_replacement, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let mux = StreamMux::connect(addr, true).await.unwrap();
        mux.set_reconnect_handler(Arc::new(|_, _| {
            Box::pin(async {
                Err(NfsError::Io(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "binding connection reset",
                )))
            })
        }))
        .unwrap();
        let client = Client::new(mux, None);
        let error = tokio::time::timeout(
            std::time::Duration::from_millis(750),
            client.call(
                nfs_test_body(),
                ReplayPolicy::byte_identical(100),
                std::time::Duration::from_secs(5),
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(
            error.is_connection_lost(),
            "binding state must retain the initial transport cause: {error:?}"
        );
        assert_ne!(
            error.transport_error_kind(),
            Some(std::io::ErrorKind::NotConnected),
            "the later readiness failure must not replace the first socket failure"
        );
        assert_eq!(
            error.request_transmission(),
            Some(crate::RequestTransmission::Sent)
        );
        client.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn default_disconnect_budget_includes_connection_rebinding() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.unwrap();
            read_test_record(&mut first).await.unwrap();
            drop(first);
            let (_replacement, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let mux = StreamMux::connect(addr, true).await.unwrap();
        mux.set_reconnect_handler(Arc::new(|_, _| Box::pin(std::future::pending())))
            .unwrap();
        let client = Client::new(mux.clone(), None);
        let error = tokio::time::timeout(
            std::time::Duration::from_millis(750),
            client.call(
                nfs_test_body(),
                ReplayPolicy::byte_identical(100),
                std::time::Duration::from_secs(5),
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(
            error.is_connection_lost(),
            "binding deadline must retain first failure"
        );
        assert_eq!(mux.readiness.load(Ordering::Acquire), CONNECTION_FAILED);
        client.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn default_disconnect_recovery_is_bounded_and_preserves_first_cause() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.unwrap();
            read_test_record(&mut first).await.unwrap();
            drop(first);
            let (replacement, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
            drop(replacement);
        });
        let client = Client::new(StreamMux::connect(addr, true).await.unwrap(), None);
        let started = tokio::time::Instant::now();
        let error = tokio::time::timeout(
            std::time::Duration::from_millis(750),
            client.call(
                nfs_test_body(),
                ReplayPolicy::byte_identical(100),
                std::time::Duration::from_secs(5),
            ),
        )
        .await
        .expect("known disconnect must not spend the ordinary RPC retry budget")
        .unwrap_err();
        assert!(
            error.is_connection_lost(),
            "first disconnect must survive a stalled retry: {error}"
        );
        assert_ne!(
            error.transport_error_kind(),
            Some(std::io::ErrorKind::TimedOut)
        );
        assert_eq!(
            error.request_transmission(),
            Some(crate::RequestTransmission::Sent)
        );
        assert!(started.elapsed() < std::time::Duration::from_millis(750));
        client.shutdown().await;
        server.abort();
    }
}
