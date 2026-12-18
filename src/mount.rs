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

use crate::Time;
use crate::error::{NfsError, Result};
use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt;
use futures::stream::Stream;
use std::collections::HashSet;
use std::pin::Pin;

/// Tracks page boundaries without assuming cookies are ordered offsets.
/// An empty non-EOF page or a repeated boundary must not masquerade as EOF.
#[derive(Default)]
pub(crate) struct DirectoryCursor {
    pub cookie: u64,
    pub verifier: [u8; 8],
    // Only older, nonzero boundaries need storage. A caller-owned page
    // validates against zero and the current position without allocating.
    seen: HashSet<u64>,
}

impl DirectoryCursor {
    /// Starts a cursor at a caller-held position. The starting cookie counts as
    /// seen, so a page whose last entry repeats it is rejected as no progress.
    pub fn resume(position: DirectoryCookie) -> Self {
        Self {
            cookie: position.cookie,
            verifier: position.verifier,
            seen: HashSet::new(),
        }
    }

    /// Validates one page fetched from this cursor's position and returns the
    /// position that continues after it. `entries` counts every entry the server
    /// returned, including entries the public listing omits.
    ///
    /// A page without entries (only valid at EOF) returns the requested position
    /// unchanged: a cookie must travel with the verifier of the reply that
    /// produced it (RFC 1813 §3.3.16, RFC 7530 §16.24.4, RFC 5661 §18.23.3).
    pub fn page(
        &self,
        last_cookie: u64,
        verifier: [u8; 8],
        entries: usize,
        eof: bool,
    ) -> Result<DirectoryCookie> {
        if (!eof && entries == 0)
            || (entries > 0
                && (last_cookie == 0
                    || last_cookie == self.cookie
                    || self.seen.contains(&last_cookie)))
        {
            return Err(NfsError::Xdr(
                "READDIR page made no progress or repeated a cookie".into(),
            ));
        }
        if entries == 0 {
            return Ok(DirectoryCookie {
                cookie: self.cookie,
                verifier: self.verifier,
            });
        }
        Ok(DirectoryCookie {
            cookie: last_cookie,
            verifier,
        })
    }

    pub fn advance(
        &mut self,
        cookie: u64,
        verifier: [u8; 8],
        entries: usize,
        eof: bool,
    ) -> Result<bool> {
        let next = self.page(cookie, verifier, entries, eof)?;
        if self.cookie != 0 && entries > 0 {
            self.seen.insert(self.cookie);
        }
        self.cookie = next.cookie;
        self.verifier = next.verifier;
        Ok(!eof)
    }
}

// Implementation payload ceiling; server and session limits may be smaller.
pub(crate) const MAX_IO_SIZE: u32 = 4 * 1024 * 1024;

/// READDIR / READDIRPLUS `dircount` and `maxcount` when neither the URL nor the server sets them.
pub(crate) const DEFAULT_READDIR_BUFFER: u32 = 8192;

/// The `(dircount, maxcount)` a mount sends with READDIR (v4.x) and READDIRPLUS (v3).
///
/// An explicit `readdir-buffer` URL value is used as given. Otherwise both come from
/// `read_limit`, the server's published read limit as the mount already negotiated it for READ
/// (v3 FSINFO `rtmax`, v4.0 `maxread`, v4.1 `maxread` bounded by the session's
/// `ca_maxresponsesize`, all bounded by the client payload ceiling):
///
/// - `maxcount` is the read limit. The reply is at most that large and at most what the
///   directory holds; a server that caps directory replies itself answers with less.
/// - `dircount` equals `maxcount`. It bounds only the names, cookies and file ids of the reply
///   (RFC 1813 §3.3.17; a hint in RFC 7530 §16.24 and RFC 5661 §18.23), a subset of what
///   `maxcount` bounds, so it never cuts a reply `maxcount` allows. `dtpref` is not used for it:
///   it is a preferred READDIR size, Linux knfsd reports one page there, and a server honoring a
///   one-page `dircount` would return a few hundred names per reply.
///
/// A server that publishes no read limit (a v4.0 server without `maxread`) keeps
/// [`DEFAULT_READDIR_BUFFER`] for both.
pub(crate) fn directory_reply_limits(
    explicit: Option<(u32, u32)>,
    read_limit: Option<u32>,
) -> (u32, u32) {
    match (explicit, read_limit) {
        (Some(explicit), _) => explicit,
        (None, Some(limit)) => (limit, limit),
        (None, None) => (DEFAULT_READDIR_BUFFER, DEFAULT_READDIR_BUFFER),
    }
}

pub(crate) fn negotiated_io_size(server_max: u64) -> Result<u32> {
    let size = server_max.min(u64::from(MAX_IO_SIZE)) as u32;
    if size == 0 {
        return Err(NfsError::Xdr(
            "server reported a zero maximum I/O size".into(),
        ));
    }
    Ok(size)
}

/// An empty READ without EOF must not silently terminate a buffer fill.
pub(crate) fn read_reply(data: Bytes, eof: bool) -> Result<Bytes> {
    if data.is_empty() && !eof {
        return Err(NfsError::Rpc("READ made no progress without EOF".into()));
    }
    Ok(data)
}

pub(crate) fn block_on_compat<F: std::future::Future>(f: F) -> F::Output {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(f))
        }
        _ => futures::executor::block_on(f),
    }
}

/// A resumable position in a directory listing: the cookie of the last entry
/// already received and the cookie verifier returned with it (RFC 1813 §3.3.16,
/// RFC 7530 §16.24, RFC 5661 §18.23).
///
/// [`DirectoryCookie::default`] is the start of the directory (cookie 0,
/// verifier 0). A position stays usable in a later request sequence on the same
/// mount or on a new mount of the same server, but the server may reject it once
/// the directory changed or the server restarted; see
/// [`NfsError::is_bad_directory_cookie`].
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct DirectoryCookie {
    pub cookie: u64,
    pub verifier: [u8; 8],
}

/// One page of [`Mount::readdirplus_page`].
#[derive(Debug)]
pub struct ReaddirplusPage {
    /// Entries in server order. NFSv3 `.` and `..` are omitted, as in
    /// [`Mount::readdirplus`], so a non-EOF page may be empty only when the
    /// server returned nothing but those two names.
    pub entries: Vec<ReaddirplusEntry>,
    /// Position after the last entry of this page with the verifier of this
    /// reply; pass it to the next call. When the server returned no entries at
    /// all (only valid at EOF), this is the requested position unchanged; an
    /// NFSv3 page holding only `.` and `..` still advances past them.
    pub next: DirectoryCookie,
    /// The server reported the end of the directory.
    pub eof: bool,
}

pub type ReaddirStream<'a> = Pin<Box<dyn Stream<Item = Result<ReaddirEntry>> + Send + 'a>>;

pub type ReaddirplusStream<'a> = Pin<Box<dyn Stream<Item = Result<ReaddirplusEntry>> + Send + 'a>>;

/// Access modes for [`Mount::open`].
pub const OPEN_READ: u32 = 1;
pub const OPEN_WRITE: u32 = 2;
pub const OPEN_BOTH: u32 = 3;

/// Server-reported WRITE commitment (RFC 1813 §3.3.7, RFC 7530 §16.38,
/// RFC 5661 §18.32). This describes the response, not the requested stability.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
#[repr(u32)]
pub enum WriteCommitted {
    /// Data may be volatile; data and metadata still require synchronization.
    Unstable = 0,
    /// Data and metadata needed to recover it are durable; other metadata may not be.
    DataSync = 1,
    /// File data and metadata are durable.
    FileSync = 2,
}

impl TryFrom<u32> for WriteCommitted {
    type Error = NfsError;

    fn try_from(value: u32) -> Result<Self> {
        match value {
            0 => Ok(Self::Unstable),
            1 => Ok(Self::DataSync),
            2 => Ok(Self::FileSync),
            _ => Err(NfsError::Xdr(format!(
                "invalid WRITE committed value: {value}"
            ))),
        }
    }
}

/// Protocol write acknowledgement used by higher-level durability adapters.
/// Result of one WRITE as reported by the server.
#[derive(Clone, Debug)]
pub struct WriteOutcome {
    /// Bytes the server accepted (may be fewer than requested).
    pub count: u32,
    /// Actual server response. For pNFS, the lowest level across all DS
    /// replies (including short-write retries) contributing to `count`.
    /// Preserve the outcome for `commit_write_batch`, which also handles
    /// required pNFS layout synchronization.
    pub committed: WriteCommitted,
    /// Single-server write verifier. pNFS verifiers are held in the opaque
    /// receipt and checked by `commit_write_batch`. A changed verifier means
    /// uncommitted data may have been lost and must be rewritten.
    pub verifier: Option<[u8; 8]>,
    /// Opaque routing information retained until batch commit completes.
    pub(crate) pnfs: Option<std::sync::Arc<crate::nfs41::pnfs_io::PendingWrite>>,
}

impl WriteOutcome {
    /// Construct an acknowledgement for a write to a single NFS server.
    pub fn new(count: u32, committed: WriteCommitted, verifier: Option<[u8; 8]>) -> Self {
        Self {
            count,
            committed,
            verifier,
            pnfs: None,
        }
    }
}

/// Stability level requested for a WRITE (`stable_how` in RFC 1813 §3.3.7,
/// `stable_how4` in RFC 5661 §18.32). Internal: the public API exposes
/// [`Mount::write`] (UNSTABLE).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WriteStability {
    /// The server may buffer the data; COMMIT before relying on it.
    Unstable,
}

impl WriteStability {
    /// Wire value shared by NFSv3 `stable_how` and NFSv4 `stable_how4`.
    pub(crate) fn stable_how(self) -> u32 {
        match self {
            WriteStability::Unstable => 0,
        }
    }
}

/// Creation has succeeded on the server, but its handle or final attributes are unavailable.
pub(crate) fn incomplete_create(
    protocol: NFSVersion,
    error: NfsError,
    close: Option<NfsError>,
) -> NfsError {
    let source = match close {
        Some(close) => NfsError::FileClose(vec![
            crate::error::FileCloseFailure {
                operation: "create",
                error: error.into(),
            },
            crate::error::FileCloseFailure {
                operation: "close",
                error: close.into(),
            },
        ]),
        None => error,
    };
    NfsError::OperationOutcome(Box::new(crate::error::OperationOutcomeError::new(
        crate::OperationOutcome::Uncertain,
        crate::OperationClass::ReplaySensitive,
        crate::RecoveryAction::VerifyThenResume,
        crate::RequestContext {
            operation: "create_guarded".into(),
            protocol,
            request_id: None,
        },
        source,
    )))
}

/// Error for a write verifier that changed between WRITE and COMMIT: the
/// server restarted and the uncommitted data must be rewritten.
pub(crate) fn write_verifier_changed(protocol: NFSVersion) -> NfsError {
    NfsError::OperationOutcome(Box::new(crate::error::OperationOutcomeError::new(
        crate::error::OperationOutcome::Uncertain,
        crate::error::OperationClass::ReplaySensitive,
        crate::error::RecoveryAction::VerifyThenResume,
        crate::error::RequestContext {
            operation: "write_verifier".into(),
            protocol,
            request_id: None,
        },
        NfsError::Rpc("WRITE verifier changed before COMMIT".into()),
    )))
}

/// Negotiated and currently effective NFSv4.1 fore-channel bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Nfs41ChannelLimits {
    pub max_request_size: u32,
    pub max_response_size: u32,
    pub max_cached_response_size: u32,
    pub max_operations: u32,
    pub max_requests: u32,
    pub effective_highest_slot_id: u32,
}

/// Redacted NFSv4.1 callback lifecycle counters for reliability diagnostics.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Nfs41CallbackStats {
    pub layout_recalls_received: u64,
    pub layout_returns_completed: u64,
}

/// Protocol-neutral features exposed by a mounted client.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MountCapabilities {
    /// NFSv4 ACL attribute support; native POSIX ACL support is separate.
    pub acl: bool,
    /// Native NFSACL v3 POSIX access/default ACL extension was probed successfully.
    pub posix_acl: bool,
    pub named_attributes: bool,
    pub locks: bool,
    pub callbacks: bool,
    pub delegation_retention: bool,
    pub pnfs: bool,
    pub session_diagnostics: bool,
}

/// One native POSIX ACL entry. Tags use the POSIX values 1, 2, 4, 8, 16, 32.
/// Only named user/group identifiers have portable meaning; NFSACL may return
/// actual owner/group identifiers in the corresponding object entries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PosixAclEntry {
    /// Owner (1), named user (2), owning group (4), named group (8), mask (16),
    /// or other (32). Default entries use the same tags, without wire bit 0x1000.
    pub tag: u32,
    /// UID/GID for named user/group entries; otherwise a server-defined qualifier.
    pub id: u32,
    /// Raw read/write/execute bits (4/2/1), before applying an ACL mask.
    pub permissions: u32,
}

/// Complete POSIX ACL state. An empty default list explicitly clears defaults
/// when written. Entries retain raw permissions, including those hidden by mask.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PosixAcl {
    /// Access ACL entries, including any mask and permissions hidden by it.
    pub access: Vec<PosixAclEntry>,
    /// Directory default ACL entries; an empty list explicitly clears defaults.
    pub default: Vec<PosixAclEntry>,
}

/// High-level lifecycle state of a mount.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum MountLifecycleState {
    #[default]
    Ready,
    Reconnecting,
    Suspect,
    Recovering,
    Reclaiming,
    LostState,
    Closing,
    Closed,
}

/// Protocol-neutral mount health. Stateful engines may override the defaults.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MountHealth {
    pub lifecycle: MountLifecycleState,
    pub generation: u64,
    pub lease_healthy: Option<bool>,
    /// Server-advertised lease duration when the protocol exposes one.
    pub lease_seconds: Option<u32>,
    /// Number of validated background lease renewals in this generation.
    pub lease_renewals: u64,
    pub callback_healthy: Option<bool>,
}

/// Redacted callback counters shared by NFSv4 client engines.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CallbackStats {
    /// Delegations granted by the server and observed by the client.
    pub grants_received: u64,
    pub recalls_received: u64,
    pub returns_completed: u64,
    pub returns_failed: u64,
}

/// An opened object plus protocol-owned state hidden from callers.
#[derive(Debug, PartialEq)]
pub struct OpenFile {
    pub object: ObjRes,
    state: Option<Bytes>,
}

/// Intent for a stateful open, shared by all protocol engines.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OpenOptions {
    /// One of [`OPEN_READ`], [`OPEN_WRITE`], or [`OPEN_BOTH`].
    pub access: u32,
    /// Create a missing file with these permissions; `None` requires an existing file.
    pub create_mode: Option<u32>,
    /// Truncate an existing file to zero before returning the open resource.
    pub truncate: bool,
}

impl OpenOptions {
    pub(crate) fn validate(self) -> Result<()> {
        if !matches!(self.access, OPEN_READ | OPEN_WRITE | OPEN_BOTH)
            || (self.truncate && self.access == OPEN_READ)
        {
            return Err(NfsError::InvalidInput(
                "invalid stateful open options".into(),
            ));
        }
        Ok(())
    }
}

pub(crate) async fn finish_open<M: Mount + ?Sized>(
    mount: &M,
    file: OpenFile,
    truncate: bool,
) -> Result<OpenFile> {
    if truncate
        && let Err(error) = mount
            .setattr(
                file.file_handle(),
                None,
                None,
                None,
                None,
                Some(0),
                None,
                None,
            )
            .await
    {
        let _ = mount.close_stateful(file).await;
        return Err(error);
    }
    Ok(file)
}

/// Protocol engines supply a GUARDED create; only its success proves a new file.
/// RFC 1813 §3.3.8 / RFC 7530 §16.16.5. Reuse the resolved parent even if a
/// competing creator wins, and retain normal SETATTR ordering for existing files.
pub(crate) async fn open_path_guarded<'a, M, F, Fut>(
    mount: &M,
    path: &'a [u8],
    options: OpenOptions,
    create: F,
) -> Result<OpenFile>
where
    M: Mount + ?Sized,
    F: FnOnce(Bytes, &'a [u8]) -> Fut + Send,
    Fut: std::future::Future<Output = Result<OpenFile>> + Send,
{
    options.validate()?;
    if options.create_mode.is_none() {
        let file = mount.open_path_stateful(path, options.access).await?;
        return finish_open(mount, file, options.truncate).await;
    }
    let (dir, name) = crate::path_resolution::split_byte_path(path)?;
    let parent = mount.lookup_path(dir).await?.fh;
    let file = match mount
        .open_stateful(parent.clone(), name, options.access)
        .await
    {
        Ok(file) => file,
        Err(error) if error.is_not_found() => match create(parent.clone(), name).await {
            Ok(file) => return Ok(file),
            Err(error) if error.is_exist() => {
                mount.open_stateful(parent, name, options.access).await?
            }
            Err(error) => return Err(error),
        },
        Err(error) => return Err(error),
    };
    finish_open(mount, file, options.truncate).await
}

impl OpenFile {
    /// Build a handle for a mount whose CLOSE only needs the file handle.
    #[must_use]
    pub fn from_object(object: ObjRes) -> Self {
        Self {
            object,
            state: None,
        }
    }

    pub(crate) fn with_protocol_state(object: ObjRes, state: Bytes) -> Self {
        Self {
            object,
            state: Some(state),
        }
    }

    pub(crate) fn into_parts(self) -> (ObjRes, Option<Bytes>) {
        (self.object, self.state)
    }

    pub(crate) fn protocol_state(&self) -> Option<&Bytes> {
        self.state.as_ref()
    }

    pub(crate) fn file_handle(&self) -> Bytes {
        self.object.fh.clone()
    }
}

/// A byte-range lock together with everything required to release it safely.
#[derive(Debug, Eq, PartialEq)]
pub struct LockToken {
    pub(crate) fh: Bytes,
    pub(crate) stateid: Bytes,
    pub(crate) lock_type: u32,
    pub(crate) offset: u64,
    pub(crate) length: u64,
    pub(crate) issuer: u64,
    pub(crate) generation: u64,
}

impl LockToken {
    pub(crate) fn new(
        fh: Bytes,
        stateid: Bytes,
        lock_type: u32,
        offset: u64,
        length: u64,
        issuer: u64,
        generation: u64,
    ) -> Self {
        Self {
            fh,
            stateid,
            lock_type,
            offset,
            length,
            issuer,
            generation,
        }
    }
}

/// Trait which defines the procedures that can be performed on an NFS mount.
///
/// NFS version agnostic.  However, since NFSv4 introduces procedures that are not present in NFSv3, invoking those
/// procedures will return an error when relevant [`Mount`] is NFSv3.
///
/// **Stale handles**: If the NFS server reboots, file handles become invalid and operations
/// return `NfsError::Nfs3` with `NFS3ERR_STALE`. Callers should re-mount via
/// [`parse_url_and_mount`](crate::parse_url_and_mount) to obtain fresh handles.
#[async_trait]
pub trait Mount: std::fmt::Debug + Send + Sync {
    /// Return features implemented by this mounted client.
    fn capabilities(&self) -> MountCapabilities {
        MountCapabilities::default()
    }

    /// Return a redacted, protocol-neutral lifecycle snapshot.
    fn health(&self) -> MountHealth {
        MountHealth::default()
    }

    /// Return protocol-neutral callback counters.
    async fn callback_stats(&self) -> CallbackStats {
        let stats = self.nfs41_callback_stats().await.unwrap_or_default();
        CallbackStats {
            grants_received: 0,
            recalls_received: stats.layout_recalls_received,
            returns_completed: stats.layout_returns_completed,
            returns_failed: 0,
        }
    }

    /// Utility function get_max_read_size returns maximum read chunk size.
    ///
    /// # Example
    ///
    /// ```
    /// async fn read_chunk(mount: &dyn nfs_rs::Mount, fh: bytes::Bytes, offset: u64, size: u32) -> nfs_rs::Result<bytes::Bytes> {
    ///     let chunk_size = mount.get_max_read_size().min(size);
    ///     mount.read(fh, offset, chunk_size).await
    /// }
    /// ```
    fn get_max_read_size(&self) -> u32;

    /// Utility function get_max_write_size returns maximum write chunk size.
    ///
    /// # Example
    ///
    /// ```
    /// async fn write_chunk(mount: &dyn nfs_rs::Mount, fh: bytes::Bytes, offset: u64, data: &[u8], size: u32) -> nfs_rs::Result<u64> {
    ///     let chunk_size = mount.get_max_write_size().min(size) as usize;
    ///     let data = data[0..chunk_size].to_vec();
    ///     nfs_rs::write_all(mount, fh, offset, bytes::Bytes::from(data)).await
    /// }
    /// ```
    fn get_max_write_size(&self) -> u32;

    /// Return NFSv4.1 fore-channel limits, or `None` for other protocol versions.
    async fn nfs41_channel_limits(&self) -> Option<Nfs41ChannelLimits> {
        None
    }

    /// Return redacted callback counters, or `None` for other protocol versions.
    async fn nfs41_callback_stats(&self) -> Option<Nfs41CallbackStats> {
        None
    }

    /// Procedure NULL does not do any work. It is made available to allow server response testing and timing.
    ///
    /// # Example
    ///
    /// ```
    /// async fn is_mount_alive(mount: &dyn nfs_rs::Mount) -> nfs_rs::Result<bool> {
    ///     mount.null().await?;
    ///     Ok(true)
    /// }
    /// ```
    async fn null(&self) -> Result<()>;

    /// Procedure ACCESS determines the access rights that a user, as identified by the credentials in the request,
    /// has with respect to a file system object.
    ///
    /// # Example
    ///
    /// ```
    /// async fn check_access(mount: &dyn nfs_rs::Mount, fh: bytes::Bytes, mode: u32) -> nfs_rs::Result<bool> {
    ///     let access = mount.access(fh, mode).await?;
    ///     Ok(mode == access)
    /// }
    /// ```
    async fn access(&self, fh: Bytes, mode: u32) -> Result<u32>;

    /// Same as [`Mount::access`] but instead of taking in a file handle, takes in a path for which file handle is
    /// obtained by performing one or more LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// async fn check_access_for_path(mount: &dyn nfs_rs::Mount, path: &[u8], mode: u32) -> nfs_rs::Result<bool> {
    ///     let access = mount.access_path(path, mode).await?;
    ///     Ok(mode == access)
    /// }
    /// ```
    async fn access_path(&self, path: &[u8], mode: u32) -> Result<u32> {
        let res = self.lookup_path(path).await?;
        self.access(res.fh, mode).await
    }

    /// Open a file for read/write access, returning a file handle and attributes.
    ///
    /// For NFSv4.1 this sends OPEN and tracks the stateid internally.
    /// For NFSv3 this is equivalent to [`Mount::lookup`] (stateless protocol).
    ///
    /// `access` is one of [`OPEN_READ`], [`OPEN_WRITE`], or [`OPEN_BOTH`].
    ///
    /// The returned [`ObjRes`] contains the file handle to use with
    /// [`Mount::read`] / [`Mount::write`]. Call [`Mount::close`] when done.
    async fn open(&self, dir_fh: Bytes, filename: &[u8], _access: u32) -> Result<ObjRes> {
        // Default: stateless lookup (NFSv3)
        self.lookup(dir_fh, filename).await
    }

    /// Same as [`Mount::open`] but takes a full path instead of dir_fh + filename.
    async fn open_path(&self, path: &[u8], _access: u32) -> Result<ObjRes> {
        // Default: stateless lookup (NFSv3)
        self.lookup_path(path).await
    }

    /// Stateful form of [`Mount::open`]. Future protocol engines can attach
    /// owner state without exposing wire stateids in the public API.
    async fn open_stateful(&self, dir_fh: Bytes, filename: &[u8], access: u32) -> Result<OpenFile> {
        Ok(OpenFile {
            object: self.open(dir_fh, filename, access).await?,
            state: None,
        })
    }

    /// Stateful form of [`Mount::open_path`].
    async fn open_path_stateful(&self, path: &[u8], access: u32) -> Result<OpenFile> {
        Ok(OpenFile {
            object: self.open_path(path, access).await?,
            state: None,
        })
    }

    /// Open, optionally create, and optionally truncate a file before returning
    /// its owned state. Close it with [`Mount::close_stateful`]. Existing-file
    /// permissions are preserved. These operations are non-transactional: a
    /// created/truncated file can remain when a later step fails.
    ///
    /// The default preserves compatibility for external implementations using
    /// unchecked creation. Built-in engines use guarded creation to omit the
    /// redundant truncate only when creation is confirmed.
    ///
    /// ```no_run
    /// # use nfs_rs::{Mount, OpenOptions, OPEN_WRITE, Result};
    /// # async fn example(mount: &dyn Mount) -> Result<()> {
    /// let file = mount.open_path_with_options(b"output.bin", OpenOptions {
    ///     access: OPEN_WRITE,
    ///     create_mode: Some(0o666),
    ///     truncate: true,
    /// }).await?;
    /// // Use file.file_handle() for I/O, then release the owned OPEN state.
    /// mount.close_stateful(file).await?;
    /// # Ok(())
    /// # }
    /// ```
    async fn open_path_with_options(&self, path: &[u8], options: OpenOptions) -> Result<OpenFile> {
        options.validate()?;
        let file = match self.open_path_stateful(path, options.access).await {
            Ok(file) => file,
            Err(error) if options.create_mode.is_some() && error.is_not_found() => {
                match self
                    .create_path_stateful_with_access(path, options.create_mode, options.access)
                    .await
                {
                    Ok(file) => file,
                    Err(error) if error.is_exist() => {
                        self.open_path_stateful(path, options.access).await?
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(error) => return Err(error),
        };
        finish_open(self, file, options.truncate).await
    }

    /// Procedure CLOSE releases share reservations for a file (NFSv4).
    /// For NFSv3 this is a no-op since NFSv3 is stateless.
    /// The file handle should have been obtained via [`Mount::open`] or [`Mount::open_path`].
    async fn close(&self, _fh: Bytes) -> Result<()> {
        Ok(()) // Default: no-op for stateless protocols (NFSv3)
    }

    /// Close an object returned by a stateful open operation.
    async fn close_stateful(&self, file: OpenFile) -> Result<()> {
        let _protocol_state = file.state;
        self.close(file.object.fh).await
    }

    /// Procedure COMMIT forces or flushes data to stable storage that was previously written with a WRITE procedure
    /// call with the stable field set to UNSTABLE.
    ///
    /// # Example
    ///
    /// ```
    /// async fn write_and_flush(mount: &dyn nfs_rs::Mount, fh: bytes::Bytes, offset: u64, data: &[u8]) -> nfs_rs::Result<()> {
    ///     let outcome = mount.write(fh.clone(), offset, bytes::Bytes::copy_from_slice(data)).await?;
    ///     mount.commit_write_batch(fh, offset, outcome.count, &[outcome]).await
    /// }
    /// ```
    async fn commit(&self, fh: Bytes, offset: u64, count: u32) -> Result<()>;

    #[doc(hidden)]
    async fn commit_with_verifier(
        &self,
        fh: Bytes,
        offset: u64,
        count: u32,
    ) -> Result<Option<[u8; 8]>> {
        self.commit(fh, offset, count).await?;
        Ok(None)
    }

    /// Complete a batch of WRITE acknowledgements, checking all verifiers.
    /// pNFS implementations route COMMIT to the appropriate servers and
    /// complete required LAYOUTCOMMITs. Retain the data until this succeeds.
    /// The range must cover every acknowledgement; `(0, 0)` covers the file.
    /// Pass only acknowledgements from writes on this mount and file handle.
    async fn commit_write_batch(
        &self,
        fh: Bytes,
        offset: u64,
        count: u32,
        writes: &[WriteOutcome],
    ) -> Result<()> {
        if writes
            .iter()
            .all(|w| w.committed == crate::WriteCommitted::FileSync)
        {
            return Ok(());
        }
        let actual = self.commit_with_verifier(fh, offset, count).await?;
        verify_write_batch(self.version(), writes, actual)
    }

    /// Same as [`Mount::commit`] but instead of taking in a file handle, takes in a path for which file handle is
    /// obtained by performing one or more LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// async fn write_to_path_and_flush(mount: &dyn nfs_rs::Mount, path: &str, offset: u64, data: &[u8]) -> nfs_rs::Result<()> {
    ///     let obj = mount.lookup_path(path.as_bytes()).await?;
    ///     nfs_rs::write_all(mount, obj.fh, offset, bytes::Bytes::copy_from_slice(data)).await?;
    ///     Ok(())
    /// }
    /// ```
    async fn commit_path(&self, path: &[u8], offset: u64, count: u32) -> Result<()> {
        let res = self.lookup_path(path).await?;
        self.commit(res.fh, offset, count).await
    }

    /// Procedure CREATE creates a regular file.
    ///
    /// # Examples
    ///
    /// ```
    /// async fn create_txt(mount: &dyn nfs_rs::Mount, dir_fh: bytes::Bytes, name: &str) -> nfs_rs::Result<nfs_rs::ObjRes> {
    ///     let mode = 0o640;
    ///     let filename = format!("{}.txt", name);
    ///     mount.create(dir_fh, filename.as_bytes(), Some(mode)).await
    /// }
    ///
    /// async fn create_sh(mount: &dyn nfs_rs::Mount, dir_fh: bytes::Bytes, name: &str) -> nfs_rs::Result<nfs_rs::ObjRes> {
    ///     let mode = 0o750;
    ///     let filename = format!("{}.sh", name);
    ///     mount.create(dir_fh, filename.as_bytes(), Some(mode)).await
    /// }
    ///
    /// async fn create_with_default_mode(mount: &dyn nfs_rs::Mount, dir_fh: bytes::Bytes, name: &str) -> nfs_rs::Result<nfs_rs::ObjRes> {
    ///     let filename = format!("{}.txt", name);
    ///     mount.create(dir_fh, filename.as_bytes(), None).await
    /// }
    /// ```
    async fn create(&self, dir_fh: Bytes, filename: &[u8], mode: Option<u32>) -> Result<ObjRes>;

    /// Atomically create a new file. An existing name returns EXIST without
    /// opening or modifying it. On success release the returned handle with
    /// [`Mount::close_stateful`]. An uncertain outcome requires reconciliation.
    async fn create_new(
        &self,
        _dir_fh: Bytes,
        _filename: &[u8],
        _mode: Option<u32>,
    ) -> Result<crate::OpenFile> {
        Err(NfsError::Unsupported("guarded creation".into()))
    }

    /// Same as [`Mount::create`] but instead of taking in directory file handle and filename, takes in a path for
    /// which directory file handle is obtained by performing one or more LOOKUP procedures.
    ///
    /// # Examples
    ///
    /// ```
    /// async fn create_txt(mount: &dyn nfs_rs::Mount, dir: &str, name: &str) -> nfs_rs::Result<nfs_rs::ObjRes> {
    ///     let mode = 0o640;
    ///     let path = format!("{}/{}.txt", dir, name);
    ///     mount.create_path(path.as_bytes(), Some(mode)).await
    /// }
    ///
    /// async fn create_sh(mount: &dyn nfs_rs::Mount, dir: &str, name: &str) -> nfs_rs::Result<nfs_rs::ObjRes> {
    ///     let mode = 0o750;
    ///     let path = format!("{}/{}.sh", dir, name);
    ///     mount.create_path(path.as_bytes(), Some(mode)).await
    /// }
    ///
    /// async fn create_path_with_default_mode(mount: &dyn nfs_rs::Mount, path: &[u8]) -> nfs_rs::Result<nfs_rs::ObjRes> {
    ///     mount.create_path(path, None).await
    /// }
    /// ```
    async fn create_path(&self, path: &[u8], mode: Option<u32>) -> Result<ObjRes>;

    /// Stateful form of [`Mount::create_path`] used when the caller must later
    /// release protocol-owned open state deterministically.
    async fn create_path_stateful(&self, path: &[u8], mode: Option<u32>) -> Result<OpenFile> {
        Ok(OpenFile::from_object(self.create_path(path, mode).await?))
    }

    /// Stateful create that preserves the caller's requested OPEN share access.
    /// Stateless protocol engines may ignore the access after validating it.
    async fn create_path_stateful_with_access(
        &self,
        path: &[u8],
        mode: Option<u32>,
        access: u32,
    ) -> Result<OpenFile> {
        if !matches!(access, OPEN_READ | OPEN_WRITE | OPEN_BOTH) {
            return Err(NfsError::InvalidInput(format!(
                "invalid create OPEN access {access}"
            )));
        }
        self.create_path_stateful(path, mode).await
    }

    /// Procedure DELEGPURGE purges delegations (NFSv4 only; returns Unsupported on NFSv3).
    #[deprecated(note = "delegation lifecycle is managed internally by the mount")]
    async fn delegpurge(&self, _clientid: u64) -> Result<()> {
        Err(NfsError::Unsupported(
            "DELEGPURGE requires NFSv4".to_string(),
        ))
    }

    /// Procedure DELEGRETURN returns a delegation (NFSv4 only; returns Unsupported on NFSv3).
    #[deprecated(note = "delegation lifecycle is managed internally by the mount")]
    async fn delegreturn(&self, _stateid: u64) -> Result<()> {
        Err(NfsError::Unsupported(
            "DELEGRETURN requires NFSv4".to_string(),
        ))
    }

    /// Procedure LOCK acquires a byte-range lock (NFSv4.0/NFSv4.1 only; Unsupported on NFSv3).
    /// lock_type: 1=READ, 2=WRITE. Returns the lock stateid on success.
    /// `length` must be non-zero; `u64::MAX` (RFC 7530 §16.10) locks through EOF.
    async fn lock(&self, _fh: Bytes, _lock_type: u32, _offset: u64, _length: u64) -> Result<Bytes> {
        Err(NfsError::Unsupported(
            "LOCK requires NFSv4.0 or NFSv4.1".to_string(),
        ))
    }

    /// Test whether a byte range can be locked without acquiring it (NFSv4.0/NFSv4.1 LOCKT).
    async fn lock_test(
        &self,
        _fh: Bytes,
        _lock_type: u32,
        _offset: u64,
        _length: u64,
    ) -> Result<()> {
        Err(NfsError::Unsupported(
            "LOCKT requires NFSv4.0 or NFSv4.1".to_string(),
        ))
    }

    /// Procedure LOCKU releases a byte-range lock (NFSv4 only; returns Unsupported on NFSv3).
    async fn locku(
        &self,
        _fh: Bytes,
        _lock_stateid: Bytes,
        _lock_type: u32,
        _offset: u64,
        _length: u64,
    ) -> Result<()> {
        Err(NfsError::Unsupported("LOCKU requires NFSv4".to_string()))
    }

    /// Typed LOCK API that preserves the release parameters in one token.
    async fn lock_stateful(
        &self,
        fh: Bytes,
        lock_type: u32,
        offset: u64,
        length: u64,
    ) -> Result<LockToken> {
        let stateid = self.lock(fh.clone(), lock_type, offset, length).await?;
        Ok(LockToken::new(fh, stateid, lock_type, offset, length, 0, 0))
    }

    /// Acquire a typed lock through a specific independent open-owner.
    async fn lock_open_stateful(
        &self,
        opened: &OpenFile,
        lock_type: u32,
        offset: u64,
        length: u64,
    ) -> Result<LockToken> {
        self.lock_stateful(opened.object.fh.clone(), lock_type, offset, length)
            .await
    }

    /// Release a lock using the opaque token returned by [`Mount::lock_stateful`].
    async fn unlock_stateful(&self, token: LockToken) -> Result<()> {
        self.locku(
            token.fh,
            token.stateid,
            token.lock_type,
            token.offset,
            token.length,
        )
        .await
    }

    /// Release every lock still tracked for `fh`.
    ///
    /// This is the recovery path for a cancelled LOCK whose token was never
    /// delivered to the caller: the mount keeps such a lock registered so it is
    /// never silently dropped, and this call lets the owner of the file handle
    /// release it before closing.
    ///
    /// The NFSv4.0 backend waits for LOCK requests it issued before this call
    /// that have not settled yet, so a lock granted to a cancelled caller is
    /// still released. LOCK requests started after this call begins are not
    /// awaited: callers must not open new locks on `fh` concurrently with this
    /// cleanup, and must call it before closing. A LOCK whose outcome is
    /// uncertain (for example a timeout before the reply was received) cannot
    /// be released here because its server-side stateid was never learned.
    ///
    /// Only the NFSv4.0 backend tracks locks by file handle. NFSv4.1 callers
    /// must retain the token from [`Mount::lock_stateful`] and pass it to
    /// [`Mount::unlock_stateful`].
    async fn release_locks(&self, _fh: Bytes) -> Result<()> {
        Err(NfsError::Unsupported(
            "releasing tracked locks requires the NFSv4.0 backend".to_string(),
        ))
    }

    /// Read complete native POSIX access/default ACLs through NFSACL v3.
    ///
    /// Requires an NFSv3 server supporting the optional Sun NFSACL extension.
    /// Other protocol engines and unsupported objects return [`NfsError::Unsupported`].
    /// [`MountCapabilities::posix_acl`] reports the mount-time extension probe;
    /// an individual filesystem or object can still reject this operation.
    ///
    /// Raw entry permissions, mask entries and server-supplied object identifiers
    /// are retained. A mode-only ACL may contain the extension's synthesized mask.
    /// This is a typed native ACL, not Linux xattr bytes or an NFSv4 ACL mapping.
    ///
    /// ```no_run
    /// use nfs_rs::{Result, parse_url_and_mount};
    ///
    /// # async fn example() -> Result<()> {
    /// let mount = parse_url_and_mount("nfs://127.0.0.1/export?version=3").await?;
    /// let acl = mount.get_posix_acl_path(b"file.txt").await?;
    /// println!("access: {:?}; default: {:?}", acl.access, acl.default);
    /// mount.set_posix_acl_path(b"file.txt", &acl).await?;
    /// mount.umount().await?;
    /// # Ok(())
    /// # }
    /// ```
    async fn get_posix_acl(&self, _fh: Bytes) -> Result<PosixAcl> {
        Err(NfsError::Unsupported(
            "POSIX ACL requires the NFSACL v3 extension".into(),
        ))
    }

    /// Resolve a path and read its native POSIX ACL through [`Mount::get_posix_acl`].
    async fn get_posix_acl_path(&self, path: &[u8]) -> Result<PosixAcl> {
        let res = self.lookup_path(path).await?;
        self.get_posix_acl(res.fh).await
    }

    /// Replace native POSIX access/default ACLs, including clearing absent ACLs.
    ///
    /// Both lists are sent; an empty default list removes any existing default ACL.
    /// Tags must use the native POSIX values, permissions must fit `rwx`, and each
    /// list is bounded to 1024 entries. The server validates the complete ACL.
    ///
    /// SETACL is sent once. A lost or malformed reply can return an
    /// [`NfsError::OperationOutcome`] requiring readback before resuming. Servers
    /// may apply the access ACL before rejecting the default ACL, so an error does
    /// not guarantee that the previous ACL remains unchanged. Identity mapping and
    /// equivalence checks between servers belong to the caller.
    async fn set_posix_acl(&self, _fh: Bytes, _acl: &PosixAcl) -> Result<()> {
        Err(NfsError::Unsupported(
            "POSIX ACL requires the NFSACL v3 extension".into(),
        ))
    }

    /// Resolve a path and replace its native POSIX ACL through [`Mount::set_posix_acl`].
    async fn set_posix_acl_path(&self, path: &[u8], acl: &PosixAcl) -> Result<()> {
        let res = self.lookup_path(path).await?;
        self.set_posix_acl(res.fh, acl).await
    }

    /// Retrieve the NFSv4 ACL for a file (NFSv4 only; returns Unsupported on NFSv3).
    async fn getacl(&self, _fh: Bytes) -> Result<Acl> {
        Err(NfsError::Unsupported("GETACL requires NFSv4".to_string()))
    }

    /// Retrieve the NFSv4 ACL by path (NFSv4 only; returns Unsupported on NFSv3).
    async fn getacl_path(&self, path: &[u8]) -> Result<Acl> {
        let res = self.lookup_path(path).await?;
        self.getacl(res.fh).await
    }

    /// Set the NFSv4 ACL on a file (NFSv4 only; returns Unsupported on NFSv3).
    async fn setacl(&self, _fh: Bytes, _acl: &Acl) -> Result<()> {
        Err(NfsError::Unsupported("SETACL requires NFSv4".to_string()))
    }

    /// Set the NFSv4 ACL by path (NFSv4 only; returns Unsupported on NFSv3).
    async fn setacl_path(&self, path: &[u8], acl: &Acl) -> Result<()> {
        let res = self.lookup_path(path).await?;
        self.setacl(res.fh, acl).await
    }

    /// Retrieve the NFSv4.1 discretionary ACL, including ACL-wide flags.
    async fn getdacl(&self, _fh: Bytes) -> Result<NfsAcl41> {
        Err(NfsError::Unsupported("DACL requires NFSv4.1".to_string()))
    }

    async fn getdacl_path(&self, path: &[u8]) -> Result<NfsAcl41> {
        let res = self.lookup_path(path).await?;
        self.getdacl(res.fh).await
    }

    /// Atomically replace the complete NFSv4.1 discretionary ACL.
    async fn setdacl(&self, _fh: Bytes, _acl: &NfsAcl41) -> Result<()> {
        Err(NfsError::Unsupported("DACL requires NFSv4.1".to_string()))
    }

    async fn setdacl_path(&self, path: &[u8], acl: &NfsAcl41) -> Result<()> {
        let res = self.lookup_path(path).await?;
        self.setdacl(res.fh, acl).await
    }

    /// Retrieve the NFSv4.1 system ACL, including ACL-wide flags.
    async fn getsacl(&self, _fh: Bytes) -> Result<NfsAcl41> {
        Err(NfsError::Unsupported("SACL requires NFSv4.1".to_string()))
    }

    async fn getsacl_path(&self, path: &[u8]) -> Result<NfsAcl41> {
        let res = self.lookup_path(path).await?;
        self.getsacl(res.fh).await
    }

    /// Atomically replace the complete NFSv4.1 system ACL.
    async fn setsacl(&self, _fh: Bytes, _acl: &NfsAcl41) -> Result<()> {
        Err(NfsError::Unsupported("SACL requires NFSv4.1".to_string()))
    }

    async fn setsacl_path(&self, path: &[u8], acl: &NfsAcl41) -> Result<()> {
        let res = self.lookup_path(path).await?;
        self.setsacl(res.fh, acl).await
    }

    /// Query which ACE types the server supports (FATTR4_ACLSUPPORT, NFSv4 only).
    async fn aclsupport(&self, _fh: Bytes) -> Result<AclSupport> {
        Err(NfsError::Unsupported(
            "ACLSUPPORT requires NFSv4".to_string(),
        ))
    }

    /// RFC 7862 ALLOCATE. Requires a writable OPEN; may extend EOF.
    async fn allocate(&self, _fh: Bytes, _offset: u64, _length: u64) -> Result<()> {
        Err(NfsError::Unsupported("ALLOCATE requires NFSv4.2".into()))
    }

    /// RFC 7862 DEALLOCATE (hole punching). Requires a writable OPEN; preserves EOF.
    async fn deallocate(&self, _fh: Bytes, _offset: u64, _length: u64) -> Result<()> {
        Err(NfsError::Unsupported("DEALLOCATE requires NFSv4.2".into()))
    }

    /// Locate server-reported data or a hole (RFC 7862 §15.11). Requires a readable OPEN.
    async fn seek_content(
        &self,
        _fh: Bytes,
        _offset: u64,
        _what: crate::SeekContent,
    ) -> Result<crate::SeekResult> {
        Err(NfsError::Unsupported("SEEK requires NFSv4.2".into()))
    }

    /// Read data and sparse extents without allocating hole contents. Requires a readable OPEN.
    /// Replies may be short and are bounded by negotiated READ/session limits;
    /// at most 4096 extents are accepted per reply.
    async fn read_plus(
        &self,
        _fh: Bytes,
        _offset: u64,
        _count: u32,
    ) -> Result<crate::ReadPlusResult> {
        Err(NfsError::Unsupported("READ_PLUS requires NFSv4.2".into()))
    }

    /// Synchronous intra-server COPY (RFC 7862 §15.2), with readable source and writable
    /// destination OPENs on this mount. Returns a durable, possibly short byte count.
    /// A zero count copies through source EOF. No software or async fallback is implicit.
    async fn copy_range(
        &self,
        _source: Bytes,
        _destination: Bytes,
        _source_offset: u64,
        _destination_offset: u64,
        _count: u64,
    ) -> Result<crate::CopyResult> {
        Err(NfsError::Unsupported("COPY requires NFSv4.2".into()))
    }

    /// Atomic server-side CLONE (RFC 7862 §15.13). Requires readable source and writable
    /// destination OPENs. Server clone_blksize alignment applies; count zero means source EOF.
    async fn clone_range(
        &self,
        _source: Bytes,
        _destination: Bytes,
        _source_offset: u64,
        _destination_offset: u64,
        _count: u64,
    ) -> Result<()> {
        Err(NfsError::Unsupported("CLONE requires NFSv4.2".into()))
    }

    /// Inspect per-object NFSv4.2 supported_attrs, clone_blksize and RFC 8276 xattr_support.
    async fn nfs42_attributes(&self, _fh: Bytes) -> Result<crate::Nfs42Attributes> {
        Err(NfsError::Unsupported(
            "NFSv4.2 attributes require NFSv4.2".into(),
        ))
    }

    /// RFC 8276 SETXATTR with atomic create/replace policy. Distinct from OPENATTR.
    async fn setxattr_with_mode(
        &self,
        _fh: Bytes,
        _name: &str,
        _value: Bytes,
        _mode: crate::XattrSetMode,
    ) -> Result<()> {
        Err(NfsError::Unsupported(
            "xattr create/replace policy requires NFSv4.2 RFC 8276".into(),
        ))
    }

    /// Get an xattr value. NFSv4.2 uses RFC 8276, while v4.0/v4.1 retain
    /// the distinct OPENATTR named-attribute namespace (no implicit fallback).
    /// NFSv4.1 reads to EOF, completing short reads, with a 1 MiB complete-value
    /// ceiling. Oversized values return an error, never a truncated success.
    async fn getxattr(&self, _fh: Bytes, _name: &str) -> Result<Bytes> {
        Err(NfsError::Unsupported(
            "Named attributes require NFSv4".to_string(),
        ))
    }

    /// Get a named attribute (xattr) value by path.
    async fn getxattr_path(&self, path: &[u8], name: &str) -> Result<Bytes> {
        let res = self.lookup_path(path).await?;
        self.getxattr(res.fh, name).await
    }

    /// Set an xattr value. NFSv4.2 uses atomic RFC 8276 SETXATTR (EITHER),
    /// bounded by the 4 MiB client ceiling and negotiated channel/server limits.
    /// NFSv4.1 replaces the complete value (at most 1 MiB), including truncating
    /// shorter/empty replacements. This is not atomic across clients; errors after
    /// truncation carry an uncertain outcome and require verification.
    async fn setxattr(&self, _fh: Bytes, _name: &str, _value: Bytes) -> Result<()> {
        Err(NfsError::Unsupported(
            "Named attributes require NFSv4".to_string(),
        ))
    }

    /// Set a named attribute (xattr) value by path.
    async fn setxattr_path(&self, path: &[u8], name: &str, value: Bytes) -> Result<()> {
        let res = self.lookup_path(path).await?;
        self.setxattr(res.fh, name, value).await
    }

    /// List xattr names. NFSv4.2 uses RFC 8276, with at most 65536 names and
    /// progress-checked cookies; v4.0/v4.1 retain the separate OPENATTR namespace.
    async fn listxattr(&self, _fh: Bytes) -> Result<Vec<String>> {
        Err(NfsError::Unsupported(
            "Named attributes require NFSv4".to_string(),
        ))
    }

    /// List named attribute (xattr) names by path.
    async fn listxattr_path(&self, path: &[u8]) -> Result<Vec<String>> {
        let res = self.lookup_path(path).await?;
        self.listxattr(res.fh).await
    }

    /// Remove a named attribute (xattr) (NFSv4 only; returns Unsupported on NFSv3).
    async fn removexattr(&self, _fh: Bytes, _name: &str) -> Result<()> {
        Err(NfsError::Unsupported(
            "Named attributes require NFSv4".to_string(),
        ))
    }

    /// Remove a named attribute (xattr) by path.
    async fn removexattr_path(&self, path: &[u8], name: &str) -> Result<()> {
        let res = self.lookup_path(path).await?;
        self.removexattr(res.fh, name).await
    }

    /// Procedure FSINFO retrieves non-volatile file system state information.
    ///
    /// # Example
    ///
    /// ```
    /// async fn get_max_filesize(mount: &dyn nfs_rs::Mount) -> nfs_rs::Result<u64> {
    ///     let info = mount.fsinfo().await?;
    ///     Ok(info.maxfilesize)
    /// }
    /// ```
    async fn fsinfo(&self) -> Result<FSInfo>;

    /// Procedure FSSTAT retrieves volatile file system state information.
    ///
    /// # Example
    ///
    /// ```
    /// async fn has_space_for_files(mount: &dyn nfs_rs::Mount, num_files: u64, num_bytes: u64) -> nfs_rs::Result<bool> {
    ///     let fsstats = mount.fsstat().await?;
    ///     Ok(fsstats.ffiles >= num_files && fsstats.fbytes >= num_bytes)
    /// }
    /// ```
    async fn fsstat(&self) -> Result<FSStat>;

    /// Procedure GETATTR retrieves the attributes for a specified file system object.
    /// Ordinary NFSv4 GETATTR/LOOKUP/READDIR observations exclude ACLs; use
    /// [`Mount::get_acl`] explicitly when the caller requires ACL metadata.
    ///
    /// # Example
    ///
    /// ```
    /// async fn has_changed_since(mount: &dyn nfs_rs::Mount, fh: bytes::Bytes, time: &nfs_rs::Time) -> nfs_rs::Result<bool> {
    ///     let attr = mount.getattr(fh).await?;
    ///     Ok(attr.mtime.seconds != time.seconds || attr.mtime.nseconds != time.nseconds)
    /// }
    /// ```
    async fn getattr(&self, fh: Bytes) -> Result<Attr>;

    /// Same as [`Mount::getattr`] but instead of taking in a file handle, takes in a path for which file handle is
    /// obtained by performing one or more LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// async fn has_path_changed_since(mount: &dyn nfs_rs::Mount, path: &str, time: &nfs_rs::Time) -> nfs_rs::Result<bool> {
    ///     let attr = mount.getattr_path(path.as_bytes()).await?;
    ///     Ok(attr.mtime.seconds != time.seconds || attr.mtime.nseconds != time.nseconds)
    /// }
    /// ```
    async fn getattr_path(&self, path: &[u8]) -> Result<Attr> {
        let res = self.lookup_path(path).await?;
        self.getattr(res.fh).await
    }

    /// Procedure SETATTR changes one or more of the attributes of a file system object on the server.
    ///
    /// # Examples
    ///
    /// ```
    /// async fn chmod(mount: &dyn nfs_rs::Mount, fh: bytes::Bytes, mode: u32, guard: Option<nfs_rs::Time>) -> nfs_rs::Result<()> {
    ///     mount.setattr(fh, guard, Some(mode), None, None, None, None, None).await
    /// }
    ///
    /// async fn chown(mount: &dyn nfs_rs::Mount, fh: bytes::Bytes, uid: u32, gid: u32, guard: Option<nfs_rs::Time>) -> nfs_rs::Result<()> {
    ///     mount.setattr(fh, guard, None, Some(uid), Some(gid), None, None, None).await
    /// }
    ///
    /// async fn truncate(mount: &dyn nfs_rs::Mount, fh: bytes::Bytes, size: u64, guard: Option<nfs_rs::Time>) -> nfs_rs::Result<()> {
    ///     mount.setattr(fh, guard, None, None, None, Some(size), None, None).await
    /// }
    ///
    /// async fn touch(mount: &dyn nfs_rs::Mount, fh: bytes::Bytes, now: nfs_rs::Time, guard: Option<nfs_rs::Time>) -> nfs_rs::Result<()> {
    ///     let now_clone = now.clone();
    ///     mount.setattr(fh, guard, None, None, None, None, Some(now), Some(now_clone)).await
    /// }
    /// ```
    #[allow(clippy::too_many_arguments)]
    async fn setattr(
        &self,
        fh: Bytes,
        guard_ctime: Option<Time>,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<Time>,
        mtime: Option<Time>,
    ) -> Result<()>;

    /// Same as [`Mount::setattr`] but instead of taking in a file handle, takes in a path for which file handle is
    /// obtained by performing one or more LOOKUP procedures.  Also, instead of taking in optional guard ctime, takes
    /// in a boolean which determines whether to specify guard in SETATTR procedure or not, using ctime from LOOKUP.
    ///
    /// # Examples
    ///
    /// ```
    /// async fn chmod_path(mount: &dyn nfs_rs::Mount, path: &[u8], mode: u32, guard: bool) -> nfs_rs::Result<()> {
    ///     mount.setattr_path(path, guard, Some(mode), None, None, None, None, None).await
    /// }
    ///
    /// async fn chown_path(mount: &dyn nfs_rs::Mount, path: &[u8], uid: u32, gid: u32, guard: bool) -> nfs_rs::Result<()> {
    ///     mount.setattr_path(path, guard, None, Some(uid), Some(gid), None, None, None).await
    /// }
    ///
    /// async fn truncate_path(mount: &dyn nfs_rs::Mount, path: &[u8], size: u64, guard: bool) -> nfs_rs::Result<()> {
    ///     mount.setattr_path(path, guard, None, None, None, Some(size), None, None).await
    /// }
    ///
    /// async fn touch_path(mount: &dyn nfs_rs::Mount, path: &[u8], now: nfs_rs::Time, guard: bool) -> nfs_rs::Result<()> {
    ///     let now_clone = now.clone();
    ///     mount.setattr_path(path, guard, None, None, None, None, Some(now), Some(now_clone)).await
    /// }
    /// ```
    #[allow(clippy::too_many_arguments)]
    async fn setattr_path(
        &self,
        path: &[u8],
        specify_guard: bool,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<Time>,
        mtime: Option<Time>,
    ) -> Result<()>;

    /// Procedure GETFH returns the current filehandle value.
    async fn getfh(&self) -> Bytes;

    /// Procedure LINK creates a hard link.
    ///
    /// # Example
    ///
    /// ```
    /// async fn create_link(mount: &dyn nfs_rs::Mount, src_fh: bytes::Bytes, dst_dir_fh: bytes::Bytes, dst_filename: &[u8]) -> nfs_rs::Result<nfs_rs::Attr> {
    ///     mount.link(src_fh, dst_dir_fh, dst_filename).await
    /// }
    /// ```
    async fn link(&self, src_fh: Bytes, dst_dir_fh: Bytes, dst_filename: &[u8]) -> Result<Attr>;

    /// Same as [`Mount::link`] but instead of taking in a source file handle, destination directory file handle,
    /// and destination filename, takes in a source path for which file handle is obtained by performing one or more
    /// LOOKUP procedures and destination path for which directory file handle is obtained by performing one or more
    /// LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// async fn create_link_path(mount: &dyn nfs_rs::Mount, src_path: &[u8], dst_path: &[u8]) -> nfs_rs::Result<nfs_rs::Attr> {
    ///     mount.link_path(src_path, dst_path).await
    /// }
    /// ```
    async fn link_path(&self, src_path: &[u8], dst_path: &[u8]) -> Result<Attr>;

    /// Procedure SYMLINK creates a new symbolic link.
    ///
    /// # Example
    ///
    /// ```
    /// async fn create_symlink(mount: &dyn nfs_rs::Mount, src_path: &[u8], dst_dir_fh: bytes::Bytes, dst_filename: &[u8]) -> nfs_rs::Result<nfs_rs::ObjRes> {
    ///     mount.symlink(src_path, dst_dir_fh, dst_filename).await
    /// }
    /// ```
    async fn symlink(
        &self,
        src_path: &[u8],
        dst_dir_fh: Bytes,
        dst_filename: &[u8],
    ) -> Result<ObjRes>;

    /// Same as [`Mount::symlink`] but instead of taking in a destination directory file handle and destination
    /// filename, takes in a  destination path for which directory file handle is obtained by performing one or more
    /// LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// async fn create_symlink(mount: &dyn nfs_rs::Mount, src_path: &[u8], dst_path: &[u8]) -> nfs_rs::Result<nfs_rs::ObjRes> {
    ///     mount.symlink_path(src_path, dst_path).await
    /// }
    /// ```
    async fn symlink_path(&self, src_path: &[u8], dst_path: &[u8]) -> Result<ObjRes>;

    /// Symbolic link creation with ownership / timestamps applied in the same
    /// network round trip when the backend supports it.
    ///
    /// Behaves like [`Mount::symlink`] when all attribute arguments are `None`.
    /// When any of `uid` / `gid` / `atime` / `mtime` is `Some`, implementations
    /// SHOULD bundle a SETATTR into the same NFSv4 COMPOUND, saving one RPC
    /// vs. the explicit CREATE-then-SETATTR pattern. The default implementation
    /// preserves the old behavior (two RPCs) so backends that cannot merge
    /// work without modification.
    ///
    /// On success, the symlink exists with the requested attributes applied.
    /// If the server rejects in-compound SETATTR, the implementation is
    /// expected to fall back to a separate SETATTR transparently.
    #[allow(clippy::too_many_arguments)]
    async fn symlink_with_attrs(
        &self,
        src_path: &[u8],
        dst_dir_fh: Bytes,
        dst_filename: &[u8],
        uid: Option<u32>,
        gid: Option<u32>,
        atime: Option<Time>,
        mtime: Option<Time>,
    ) -> Result<ObjRes> {
        let obj = self.symlink(src_path, dst_dir_fh, dst_filename).await?;
        if uid.is_some() || gid.is_some() || atime.is_some() || mtime.is_some() {
            self.setattr(obj.fh.clone(), None, None, uid, gid, None, atime, mtime)
                .await?;
        }
        Ok(obj)
    }

    /// Procedure READLINK returns the stored target bytes of a symbolic link.
    ///
    /// # Example
    ///
    /// ```
    /// async fn get_symlink_src_path(mount: &dyn nfs_rs::Mount, fh: bytes::Bytes) -> nfs_rs::Result<bytes::Bytes> {
    ///     mount.readlink(fh).await
    /// }
    /// ```
    async fn readlink(&self, fh: Bytes) -> Result<Bytes>;

    /// Same as [`Mount::readlink`] but instead of taking in a file handle, takes in a path for which file handle is
    /// obtained by performing one or more LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// async fn get_symlink_src_path_for_path(mount: &dyn nfs_rs::Mount, path: &[u8]) -> nfs_rs::Result<bytes::Bytes> {
    ///     mount.readlink_path(path).await
    /// }
    /// ```
    async fn readlink_path(&self, path: &[u8]) -> Result<Bytes> {
        let res = self.lookup_path(path).await?;
        self.readlink(res.fh).await
    }

    /// Procedure LOOKUP searches a directory for a specific name and returns the file handle and attributes for the
    /// corresponding file system object.
    ///
    /// # Example
    ///
    /// ```
    /// async fn is_directory(mount: &dyn nfs_rs::Mount, dir_fh: bytes::Bytes, filename: &str) -> nfs_rs::Result<bool> {
    ///     const TYPE_DIR: u32 = 2;
    ///     let res = mount.lookup(dir_fh, filename.as_bytes()).await?;
    ///     Ok(res.attr.map_or(false, |attr| attr.type_ == TYPE_DIR))
    /// }
    /// ```
    async fn lookup(&self, dir_fh: Bytes, filename: &[u8]) -> Result<ObjRes>;

    /// Same as [`Mount::lookup`] but instead of taking in a directory file handle and filename, takes in a path for
    /// which directory file handle is obtained by performing one or more LOOKUP procedures for each directory in the
    /// path, in turn.
    ///
    /// # Example
    ///
    /// ```
    /// async fn is_path_directory(mount: &dyn nfs_rs::Mount, path: &str) -> nfs_rs::Result<bool> {
    ///     const TYPE_DIR: u32 = 2;
    ///     let res = mount.lookup_path(path.as_bytes()).await?;
    ///     Ok(res.attr.map_or(false, |attr| attr.type_ == TYPE_DIR))
    /// }
    /// ```
    async fn lookup_path(&self, path: &[u8]) -> Result<ObjRes>;

    /// Resolve an export-relative path, following intermediate and final symlinks.
    /// Relative targets are interpreted from the link's directory; absolute targets
    /// and parent traversal beyond the mounted root return `OutsideMount`.
    /// At most 40 links, 4096 cumulative components and 64 KiB of cumulative path
    /// bytes are accepted. Permission/connection/stale errors propagate unchanged.
    /// This read-only observation does not guarantee later access or namespace stability.
    async fn resolve_path(&self, path: &[u8]) -> Result<crate::PathResolution> {
        crate::path_resolution::resolve(self, path).await
    }

    /// Blocking version of [`Mount::resolve_path`].
    fn sync_resolve_path(&self, path: &[u8]) -> Result<crate::PathResolution> {
        block_on_compat(self.resolve_path(path))
    }

    /// Procedure PATHCONF retrieves the pathconf information for a file or directory.
    ///
    /// # Example
    ///
    /// ```
    /// async fn chown_allowed(mount: &dyn nfs_rs::Mount, fh: bytes::Bytes) -> nfs_rs::Result<bool> {
    ///     let conf = mount.pathconf(fh).await?;
    ///     Ok(!conf.chown_restricted)
    /// }
    /// ```
    async fn pathconf(&self, fh: Bytes) -> Result<Pathconf>;

    /// Returns path configuration together with the fields that were actually
    /// available. NFSv3 reports every field because PATHCONF3 has a fixed
    /// response shape; NFSv4 reports the GETATTR response bitmap and `fsid`.
    async fn pathconf_with_support(&self, fh: Bytes) -> Result<SupportedPathconf> {
        Ok(SupportedPathconf {
            values: self.pathconf(fh).await?,
            available: PathconfSupport::all(),
            fsid: None,
        })
    }

    /// Same as [`Mount::pathconf`] but instead of taking in a file handle, takes in a path for which file handle is
    /// obtained by performing one or more LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// async fn chown_allowed_for_path(mount: &dyn nfs_rs::Mount, path: &[u8]) -> nfs_rs::Result<bool> {
    ///     let conf = mount.pathconf_path(path).await?;
    ///     Ok(!conf.chown_restricted)
    /// }
    /// ```
    async fn pathconf_path(&self, path: &[u8]) -> Result<Pathconf> {
        let res = self.lookup_path(path).await?;
        self.pathconf(res.fh).await
    }

    /// Procedure READ reads data from a file.
    ///
    /// # Example
    ///
    /// ```
    /// async fn read_exact(mount: &dyn nfs_rs::Mount, fh: bytes::Bytes, mut offset: u64, mut count: u32) -> nfs_rs::Result<bytes::Bytes> {
    ///     let mut ret = Vec::new();
    ///     loop {
    ///         let chunk = mount.read(fh.clone(), offset, count).await?;
    ///         let chunk_len = chunk.len();
    ///         count -= chunk_len as u32;
    ///         ret.extend_from_slice(&chunk);
    ///         if count == 0 {
    ///             return Ok(bytes::Bytes::from(ret));
    ///         }
    ///         offset += chunk_len as u64;
    ///     }
    /// }
    /// ```
    async fn read(&self, fh: Bytes, offset: u64, count: u32) -> Result<Bytes>;

    /// Same as [`Mount::read`] but instead of taking in a file handle, takes in a path for which file handle is
    /// obtained by performing one or more LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// async fn read_exact_from_path(mount: &dyn nfs_rs::Mount, path: &[u8], mut offset: u64, mut count: u32) -> nfs_rs::Result<bytes::Bytes> {
    ///     let mut ret = Vec::new();
    ///     loop {
    ///         let chunk = mount.read_path(path, offset, count).await?;
    ///         let chunk_len = chunk.len();
    ///         count -= chunk_len as u32;
    ///         ret.extend_from_slice(&chunk);
    ///         if count == 0 {
    ///             return Ok(bytes::Bytes::from(ret));
    ///         }
    ///         offset += chunk_len as u64;
    ///     }
    /// }
    /// ```
    async fn read_path(&self, path: &[u8], offset: u64, count: u32) -> Result<Bytes> {
        let res = self.lookup_path(path).await?;
        self.read(res.fh, offset, count).await
    }

    /// Procedure WRITE with `stable = UNSTABLE`: the server may keep the
    /// data in volatile memory, so the caller must [`Mount::commit_write_batch`] before
    /// relying on it (RFC 1813 §3.3.7 / RFC 5661 §18.32). No COMMIT is issued
    /// here; the returned [`WriteOutcome`] says how many bytes the server
    /// took, the server's full [`WriteCommitted`] level, and the write verifier to
    /// pass to [`Mount::commit_write_batch`]. Use [`crate::write_all`] for a
    /// complete write that is durable when it returns.
    ///
    /// NFSv4.1 retains admitted writes if the waiting caller is cancelled.
    /// Unclaimed errors fence later writes/commits until file verification and
    /// recovery with a new mount; CLOSE/UMOUNT still attempt protocol cleanup.
    async fn write(&self, fh: Bytes, offset: u64, data: Bytes) -> Result<WriteOutcome>;

    /// Same as [`Mount::write`] but takes a path resolved via LOOKUP.
    async fn write_path(&self, path: &[u8], offset: u64, data: Bytes) -> Result<WriteOutcome> {
        let res = self.lookup_path(path).await?;
        self.write(res.fh, offset, data).await
    }

    /// Procedure READDIR retrieves a variable number of entries, in sequence, from a directory and returns the name
    /// and file identifier for each, with information to allow the client to request additional directory entries in
    /// a subsequent READDIR request.
    ///
    /// # Example
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// async fn list_entries(mount: &dyn nfs_rs::Mount, dir_fh: bytes::Bytes) -> nfs_rs::Result<()> {
    ///     let mut stream = mount.readdir(dir_fh).await;
    ///     while let Some(entry) = stream.try_next().await? {
    ///         println!("{}", String::from_utf8_lossy(&entry.file_name));
    ///     }
    ///     Ok(())
    /// }
    /// ```
    async fn readdir(&self, dir_fh: Bytes) -> ReaddirStream<'_>;

    /// Same as [`Mount::readdir`] but instead of taking in a directory file handle, takes in a path for which
    /// directory file handle is obtained by performing one or more LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// async fn list_entries_in_path(mount: &dyn nfs_rs::Mount, dir_path: &str) -> nfs_rs::Result<()> {
    ///     let mut stream = mount.readdir_path(dir_path.as_bytes()).await?;
    ///     while let Some(entry) = stream.try_next().await? {
    ///         println!("{}", String::from_utf8_lossy(&entry.file_name));
    ///     }
    ///     Ok(())
    /// }
    /// ```
    async fn readdir_path(&self, dir_path: &[u8]) -> Result<ReaddirStream<'_>> {
        let res = self.lookup_path(dir_path).await?;
        Ok(self.readdir(res.fh).await)
    }

    /// Procedure READDIRPLUS retrieves a variable number of entries from a file system directory and returns complete
    /// information about each along with information to allow the client to request additional directory entries in a
    /// subsequent READDIRPLUS.  READDIRPLUS differs from READDIR only in the amount of information returned for each
    /// entry.  In READDIR, each entry returns the filename and the fileid.  In READDIRPLUS, each entry returns the
    /// name, the fileid, attributes (including the fileid), and file handle.
    ///
    /// Returns a [`Stream`] of [`ReaddirplusEntry`] items, yielding entries lazily page by page.
    ///
    /// # Example
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// async fn list_detailed_entries(mount: &dyn nfs_rs::Mount, dir_fh: bytes::Bytes) -> nfs_rs::Result<()> {
    ///     println!("{:>5} {:>25} {}", "mode", "size", "name");
    ///     let mut stream = mount.readdirplus(dir_fh).await;
    ///     while let Some(entry) = stream.try_next().await? {
    ///         let (mode, size) = entry.attr.map_or((String::new(), String::new()), |attr| {
    ///             (
    ///                 format!("{:o}", attr.file_mode),
    ///                 format!("{}", attr.filesize),
    ///             )
    ///         });
    ///         println!("{:>5} {:>25} {}", mode, size, String::from_utf8_lossy(&entry.file_name));
    ///     }
    ///     Ok(())
    /// }
    /// ```
    async fn readdirplus(&self, dir_fh: Bytes) -> ReaddirplusStream<'_>;

    /// Same as [`Mount::readdirplus`] but instead of taking in a directory file handle, takes in a path for which
    /// directory file handle is obtained by performing one or more LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// async fn list_detailed_entries_in_path(mount: &dyn nfs_rs::Mount, dir_path: &str) -> nfs_rs::Result<()> {
    ///     println!("{:>5} {:>25} {}", "mode", "size", "name");
    ///     let mut stream = mount.readdirplus_path(dir_path.as_bytes()).await?;
    ///     while let Some(entry) = stream.try_next().await? {
    ///         let (mode, size) = entry.attr.map_or((String::new(), String::new()), |attr| {
    ///             (
    ///                 format!("{:o}", attr.file_mode),
    ///                 format!("{}", attr.filesize),
    ///             )
    ///         });
    ///         println!("{:>5} {:>25} {}", mode, size, String::from_utf8_lossy(&entry.file_name));
    ///     }
    ///     Ok(())
    /// }
    /// ```
    async fn readdirplus_path(&self, dir_path: &[u8]) -> Result<ReaddirplusStream<'_>> {
        let res = self.lookup_path(dir_path).await?;
        Ok(self.readdirplus(res.fh).await)
    }

    /// Reads one READDIRPLUS page (NFSv3) or one READDIR page with the
    /// [`Mount::readdirplus`] attribute set (NFSv4.x) starting after `position`,
    /// using the mount's directory reply sizes: the URL's `readdir-buffer`, or
    /// without it the server's read limit at mount time.
    ///
    /// Unlike [`Mount::readdirplus`], the caller holds the position, so a listing
    /// interrupted by a transient failure can continue from the last page it
    /// received instead of restarting. Pass [`DirectoryCookie::default`] for the
    /// first page and each page's [`ReaddirplusPage::next`] for the following
    /// one, until [`ReaddirplusPage::eof`].
    ///
    /// A page that makes no progress (non-EOF without entries, or ending at the
    /// requested cookie) fails with [`NfsError::Xdr`], the same variant as a
    /// malformed reply. Detecting a cookie repeated across pages is the caller's
    /// responsibility: a server whose cookies cycle would otherwise page forever,
    /// so the example below keeps the cookies it has seen, checking EOF first
    /// because an EOF page without entries repeats the requested cookie. When
    /// the server rejects the cookie or its verifier, the error satisfies
    /// [`NfsError::is_bad_directory_cookie`] and the listing can only restart
    /// from [`DirectoryCookie::default`].
    ///
    /// Entries whose NFSv4.1 attributes cannot be decoded are returned without
    /// attributes, as in [`Mount::readdirplus`]; on NFSv4.0 a malformed entry fails
    /// the whole page. Implementations outside this crate return
    /// [`NfsError::Unsupported`] unless they override this method.
    ///
    /// # Example
    ///
    /// ```
    /// async fn count_entries(mount: &dyn nfs_rs::Mount, dir_fh: bytes::Bytes) -> nfs_rs::Result<usize> {
    ///     let mut position = nfs_rs::DirectoryCookie::default();
    ///     let mut seen = std::collections::HashSet::new();
    ///     let mut count = 0;
    ///     loop {
    ///         let page = mount.readdirplus_page(dir_fh.clone(), position).await?;
    ///         count += page.entries.len();
    ///         if page.eof {
    ///             return Ok(count);
    ///         }
    ///         if !seen.insert(page.next.cookie) {
    ///             return Err(nfs_rs::NfsError::Xdr("directory cookie repeated".into()));
    ///         }
    ///         position = page.next; // persist this to resume after a failure
    ///     }
    /// }
    /// ```
    async fn readdirplus_page(
        &self,
        dir_fh: Bytes,
        position: DirectoryCookie,
    ) -> Result<ReaddirplusPage> {
        let _ = (dir_fh, position);
        Err(NfsError::Unsupported(
            "readdirplus_page is not implemented by this Mount".into(),
        ))
    }

    /// Procedure MKDIR creates a new subdirectory.
    ///
    /// # Example
    ///
    /// ```
    /// async fn ensure_directory_exists(mount: &dyn nfs_rs::Mount, dir_fh: bytes::Bytes, dirname: &[u8]) -> nfs_rs::Result<()> {
    ///     let mode = 0o750;
    ///     let res = mount.mkdir(dir_fh, dirname, mode).await;
    ///     if res.is_err() {
    ///         let err = res.unwrap_err();
    ///         if err.to_string() != "file exists" {
    ///             return Err(err);
    ///         }
    ///     }
    ///     Ok(())
    /// }
    /// ```
    async fn mkdir(&self, dir_fh: Bytes, dirname: &[u8], mode: u32) -> Result<ObjRes>;

    /// Same as [`Mount::mkdir`] but instead of taking in directory file handle and dirname, takes in a path for which
    /// directory file handle is obtained by performing one or more LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// async fn ensure_directory_exists_for_path(mount: &dyn nfs_rs::Mount, path: &[u8]) -> nfs_rs::Result<()> {
    ///     let mode = 0o750;
    ///     let res = mount.mkdir_path(path, mode).await;
    ///     if res.is_err() {
    ///         let err = res.unwrap_err();
    ///         if err.to_string() != "file exists" {
    ///             return Err(err);
    ///         }
    ///     }
    ///     Ok(())
    /// }
    /// ```
    async fn mkdir_path(&self, path: &[u8], mode: u32) -> Result<ObjRes>;

    /// Procedure REMOVE removes (deletes) an entry from a directory.
    ///
    /// # Example
    ///
    /// ```
    /// async fn delete_file(mount: &dyn nfs_rs::Mount, dir_fh: bytes::Bytes, filename: &[u8]) -> nfs_rs::Result<()> {
    ///     mount.remove(dir_fh, filename).await
    /// }
    /// ```
    async fn remove(&self, dir_fh: Bytes, filename: &[u8]) -> Result<()>;

    /// Same as [`Mount::remove`] but instead of taking in a directory file handle and filename, takes in a path for
    /// which directory file handle is obtained by performing one or more LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// async fn delete_file_path(mount: &dyn nfs_rs::Mount, path: &[u8]) -> nfs_rs::Result<()> {
    ///     mount.remove_path(path).await
    /// }
    /// ```
    async fn remove_path(&self, path: &[u8]) -> Result<()>;

    /// Procedure RMDIR removes (deletes) a subdirectory from a directory.
    ///
    /// # Example
    ///
    /// ```
    /// async fn delete_directory(mount: &dyn nfs_rs::Mount, dir_fh: bytes::Bytes, dirname: &[u8]) -> nfs_rs::Result<()> {
    ///     mount.rmdir(dir_fh, dirname).await
    /// }
    /// ```
    async fn rmdir(&self, dir_fh: Bytes, dirname: &[u8]) -> Result<()>;

    /// Same as [`Mount::rmdir`] but instead of taking in a directory file handle and directory name, takes in a path
    /// for which directory file handle is obtained by performing one or more LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// async fn delete_directory_path(mount: &dyn nfs_rs::Mount, path: &[u8]) -> nfs_rs::Result<()> {
    ///     mount.rmdir_path(path).await
    /// }
    /// ```
    async fn rmdir_path(&self, path: &[u8]) -> Result<()>;

    // Procedure RENAME renames an entry.
    ///
    /// # Example
    ///
    /// ```
    /// async fn mv(
    ///     mount: &dyn nfs_rs::Mount,
    ///     from_dir_fh: bytes::Bytes,
    ///     from_filename: &[u8],
    ///     to_dir_fh: bytes::Bytes,
    ///     to_filename: &[u8],
    /// ) -> nfs_rs::Result<()> {
    ///     mount.rename(from_dir_fh, from_filename, to_dir_fh, to_filename).await
    /// }
    /// ```
    async fn rename(
        &self,
        from_dir_fh: Bytes,
        from_filename: &[u8],
        to_dir_fh: Bytes,
        to_filename: &[u8],
    ) -> Result<()>;

    /// Same as [`Mount::rename`] but instead of taking in a from directory file handle, from filename, to directory
    /// file handle, and to filename, takes in a from path for which directory file handle is obtained by performing
    /// one or more LOOKUP procedures and to path for which directory file handle is obtained by performing one or more
    /// LOOKUP procedures.
    ///
    /// # Example
    ///
    /// ```
    /// async fn mv_path(mount: &dyn nfs_rs::Mount, from_path: &[u8], to_path: &[u8]) -> nfs_rs::Result<()> {
    ///     mount.rename_path(from_path, to_path).await
    /// }
    /// ```
    async fn rename_path(&self, from_path: &[u8], to_path: &[u8]) -> Result<()>;

    /// Procedure UMOUNT unmounts the mount itself.
    ///
    /// # Example
    ///
    /// ```
    /// async fn unmount(mount: &dyn nfs_rs::Mount) -> nfs_rs::Result<()> {
    ///     mount.umount().await
    /// }
    /// ```
    async fn umount(&self) -> Result<()>;

    /// Return NFS version
    ///
    /// # Example
    ///
    /// ```
    /// fn list_unsupported_procedures(mount: &dyn nfs_rs::Mount) -> Option<Vec<String>> {
    ///     match mount.version() {
    ///         nfs_rs::NFSVersion::NFSv3 => Some(vec![
    ///             String::from("close"),
    ///             String::from("delegpurge"),
    ///             String::from("delegreturn"),
    ///             String::from("getfh"),
    ///         ]),
    ///         _ => None,
    ///     }
    /// }
    /// ```
    fn version(&self) -> NFSVersion;

    /// Blocking version of [`Mount::null`]
    fn sync_null(&self) -> Result<()> {
        block_on_compat(self.null())
    }

    /// Blocking version of [`Mount::access`]
    fn sync_access(&self, fh: Bytes, mode: u32) -> Result<u32> {
        block_on_compat(self.access(fh, mode))
    }

    /// Blocking version of [`Mount::access_path`]
    fn sync_access_path(&self, path: &[u8], mode: u32) -> Result<u32> {
        block_on_compat(self.access_path(path, mode))
    }

    /// Blocking version of [`Mount::open`]
    fn sync_open(&self, dir_fh: Bytes, filename: &[u8], access: u32) -> Result<ObjRes> {
        block_on_compat(self.open(dir_fh, filename, access))
    }

    /// Blocking version of [`Mount::open_path`]
    fn sync_open_path(&self, path: &[u8], access: u32) -> Result<ObjRes> {
        block_on_compat(self.open_path(path, access))
    }

    /// Blocking version of [`Mount::close`]
    fn sync_close(&self, fh: Bytes) -> Result<()> {
        block_on_compat(self.close(fh))
    }

    /// Blocking version of [`Mount::commit`]
    fn sync_commit(&self, fh: Bytes, offset: u64, count: u32) -> Result<()> {
        block_on_compat(self.commit(fh, offset, count))
    }

    /// Blocking version of [`Mount::commit_path`]
    fn sync_commit_path(&self, path: &[u8], offset: u64, count: u32) -> Result<()> {
        block_on_compat(self.commit_path(path, offset, count))
    }

    /// Blocking version of [`Mount::create`]
    fn sync_create(&self, dir_fh: Bytes, filename: &[u8], mode: Option<u32>) -> Result<ObjRes> {
        block_on_compat(self.create(dir_fh, filename, mode))
    }

    /// Blocking version of [`Mount::create_path`]
    fn sync_create_path(&self, path: &[u8], mode: Option<u32>) -> Result<ObjRes> {
        block_on_compat(self.create_path(path, mode))
    }

    /// Blocking version of [`Mount::delegpurge`]
    #[allow(deprecated)]
    fn sync_delegpurge(&self, clientid: u64) -> Result<()> {
        block_on_compat(self.delegpurge(clientid))
    }

    /// Blocking version of [`Mount::delegreturn`]
    #[allow(deprecated)]
    fn sync_delegreturn(&self, stateid: u64) -> Result<()> {
        block_on_compat(self.delegreturn(stateid))
    }

    /// Blocking version of [`Mount::fsinfo`]
    fn sync_fsinfo(&self) -> Result<FSInfo> {
        block_on_compat(self.fsinfo())
    }

    /// Blocking version of [`Mount::fsstat`]
    fn sync_fsstat(&self) -> Result<FSStat> {
        block_on_compat(self.fsstat())
    }

    /// Blocking version of [`Mount::getattr`]
    fn sync_getattr(&self, fh: Bytes) -> Result<Attr> {
        block_on_compat(self.getattr(fh))
    }

    /// Blocking version of [`Mount::getattr_path`]
    fn sync_getattr_path(&self, path: &[u8]) -> Result<Attr> {
        block_on_compat(self.getattr_path(path))
    }

    /// Blocking version of [`Mount::setattr`]
    #[allow(clippy::too_many_arguments)]
    fn sync_setattr(
        &self,
        fh: Bytes,
        guard_ctime: Option<Time>,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<Time>,
        mtime: Option<Time>,
    ) -> Result<()> {
        block_on_compat(self.setattr(fh, guard_ctime, mode, uid, gid, size, atime, mtime))
    }

    /// Blocking version of [`Mount::setattr_path`]
    #[allow(clippy::too_many_arguments)]
    fn sync_setattr_path(
        &self,
        path: &[u8],
        specify_guard: bool,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<Time>,
        mtime: Option<Time>,
    ) -> Result<()> {
        block_on_compat(self.setattr_path(path, specify_guard, mode, uid, gid, size, atime, mtime))
    }

    /// Blocking version of [`Mount::getfh`]
    fn sync_getfh(&self) -> Bytes {
        block_on_compat(self.getfh())
    }

    /// Blocking version of [`Mount::link`]
    fn sync_link(&self, src_fh: Bytes, dst_dir_fh: Bytes, dst_filename: &[u8]) -> Result<Attr> {
        block_on_compat(self.link(src_fh, dst_dir_fh, dst_filename))
    }

    /// Blocking version of [`Mount::link_path`]
    fn sync_link_path(&self, src_path: &[u8], dst_path: &[u8]) -> Result<Attr> {
        block_on_compat(self.link_path(src_path, dst_path))
    }

    /// Blocking version of [`Mount::symlink`]
    fn sync_symlink(
        &self,
        src_path: &[u8],
        dst_dir_fh: Bytes,
        dst_filename: &[u8],
    ) -> Result<ObjRes> {
        block_on_compat(self.symlink(src_path, dst_dir_fh, dst_filename))
    }

    /// Blocking version of [`Mount::symlink_path`]
    fn sync_symlink_path(&self, src_path: &[u8], dst_path: &[u8]) -> Result<ObjRes> {
        block_on_compat(self.symlink_path(src_path, dst_path))
    }

    /// Blocking version of [`Mount::readlink`]
    fn sync_readlink(&self, fh: Bytes) -> Result<Bytes> {
        block_on_compat(self.readlink(fh))
    }

    /// Blocking version of [`Mount::readlink_path`]
    fn sync_readlink_path(&self, path: &[u8]) -> Result<Bytes> {
        block_on_compat(self.readlink_path(path))
    }

    /// Blocking version of [`Mount::lookup`]
    fn sync_lookup(&self, dir_fh: Bytes, filename: &[u8]) -> Result<ObjRes> {
        block_on_compat(self.lookup(dir_fh, filename))
    }

    /// Blocking version of [`Mount::lookup_path`]
    fn sync_lookup_path(&self, path: &[u8]) -> Result<ObjRes> {
        block_on_compat(self.lookup_path(path))
    }

    /// Blocking version of [`Mount::pathconf`]
    fn sync_pathconf(&self, fh: Bytes) -> Result<Pathconf> {
        block_on_compat(self.pathconf(fh))
    }

    /// Blocking version of [`Mount::pathconf_path`]
    fn sync_pathconf_path(&self, path: &[u8]) -> Result<Pathconf> {
        block_on_compat(self.pathconf_path(path))
    }

    /// Blocking version of [`Mount::read`]
    fn sync_read(&self, fh: Bytes, offset: u64, count: u32) -> Result<Bytes> {
        block_on_compat(self.read(fh, offset, count))
    }

    /// Blocking version of [`Mount::read_path`]
    fn sync_read_path(&self, path: &[u8], offset: u64, count: u32) -> Result<Bytes> {
        block_on_compat(self.read_path(path, offset, count))
    }

    /// Blocking version of [`Mount::write`]
    fn sync_write(&self, fh: Bytes, offset: u64, data: Bytes) -> Result<WriteOutcome> {
        block_on_compat(self.write(fh, offset, data))
    }

    /// Blocking version of [`Mount::write_path`]
    fn sync_write_path(&self, path: &[u8], offset: u64, data: Bytes) -> Result<WriteOutcome> {
        block_on_compat(self.write_path(path, offset, data))
    }

    /// Blocking version of [`Mount::readdir`]
    fn sync_readdir(&self, dir_fh: Bytes) -> Result<Vec<ReaddirEntry>> {
        block_on_compat(async { self.readdir(dir_fh).await.try_collect().await })
    }

    /// Blocking version of [`Mount::readdir_path`]
    fn sync_readdir_path(&self, dir_path: &[u8]) -> Result<Vec<ReaddirEntry>> {
        block_on_compat(async { self.readdir_path(dir_path).await?.try_collect().await })
    }

    /// Blocking version of [`Mount::readdirplus`]
    fn sync_readdirplus(&self, dir_fh: Bytes) -> Result<Vec<ReaddirplusEntry>> {
        block_on_compat(async { self.readdirplus(dir_fh).await.try_collect().await })
    }

    /// Blocking version of [`Mount::readdirplus_path`]
    fn sync_readdirplus_path(&self, dir_path: &[u8]) -> Result<Vec<ReaddirplusEntry>> {
        block_on_compat(async { self.readdirplus_path(dir_path).await?.try_collect().await })
    }

    /// Blocking version of [`Mount::mkdir`]
    fn sync_mkdir(&self, dir_fh: Bytes, dirname: &[u8], mode: u32) -> Result<ObjRes> {
        block_on_compat(self.mkdir(dir_fh, dirname, mode))
    }

    /// Blocking version of [`Mount::mkdir_path`]
    fn sync_mkdir_path(&self, path: &[u8], mode: u32) -> Result<ObjRes> {
        block_on_compat(self.mkdir_path(path, mode))
    }

    /// Blocking version of [`Mount::remove`]
    fn sync_remove(&self, dir_fh: Bytes, filename: &[u8]) -> Result<()> {
        block_on_compat(self.remove(dir_fh, filename))
    }

    /// Blocking version of [`Mount::remove_path`]
    fn sync_remove_path(&self, path: &[u8]) -> Result<()> {
        block_on_compat(self.remove_path(path))
    }

    /// Blocking version of [`Mount::rmdir`]
    fn sync_rmdir(&self, dir_fh: Bytes, dirname: &[u8]) -> Result<()> {
        block_on_compat(self.rmdir(dir_fh, dirname))
    }

    /// Blocking version of [`Mount::rmdir_path`]
    fn sync_rmdir_path(&self, path: &[u8]) -> Result<()> {
        block_on_compat(self.rmdir_path(path))
    }

    /// Blocking version of [`Mount::rename`]
    fn sync_rename(
        &self,
        from_dir_fh: Bytes,
        from_filename: &[u8],
        to_dir_fh: Bytes,
        to_filename: &[u8],
    ) -> Result<()> {
        block_on_compat(self.rename(from_dir_fh, from_filename, to_dir_fh, to_filename))
    }

    /// Blocking version of [`Mount::rename_path`]
    fn sync_rename_path(&self, from_path: &[u8], to_path: &[u8]) -> Result<()> {
        block_on_compat(self.rename_path(from_path, to_path))
    }

    /// Blocking version of [`Mount::umount`]
    fn sync_umount(&self) -> Result<()> {
        block_on_compat(self.umount())
    }

    /// Procedure EXPORT returns the list of file systems exported by the server.
    ///
    /// Each entry contains the original bytes of the export path and allowed client groups or hosts.
    /// An empty `groups` list means the export is accessible by any client (world-readable).
    /// Equivalent to `showmount -e`.
    ///
    /// # Example
    ///
    /// ```
    /// async fn print_exports(mount: &dyn nfs_rs::Mount) -> nfs_rs::Result<()> {
    ///     for entry in mount.exports().await? {
    ///         println!("{:?} {:?}", entry.path, entry.groups);
    ///     }
    ///     Ok(())
    /// }
    /// ```
    async fn exports(&self) -> Result<Vec<ExportEntry>>;

    /// Blocking version of [`Mount::exports`]
    fn sync_exports(&self) -> Result<Vec<ExportEntry>> {
        block_on_compat(self.exports())
    }
}

/// A single entry returned by [`Mount::exports`]: an exported path and the list of
/// allowed client groups (empty = unrestricted / world-accessible).
#[derive(Debug, Default, PartialEq, Clone)]
pub struct ExportEntry {
    /// Export path exactly as advertised by the server.
    pub path: Bytes,
    /// Server-defined group names, in their original encoding.
    pub groups: Vec<Bytes>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NFSVersion {
    Unknown,
    NFSv3,
    NFSv4p0,
    /// Compatibility spelling retained for callers of releases before 0.5.0.
    /// URL parsing intentionally does not map the ambiguous selector `4` here.
    #[deprecated(note = "use NFSVersion::NFSv4p0 and the exact URL selector version=4.0")]
    NFSv4,
    NFSv4p1,
    /// File APIs over NFSv4.2 (RFC 7862 §2), including optional operations
    /// such as COPY, SEEK and ALLOCATE when supported by the server.
    NFSv4p2,
}

impl From<&str> for NFSVersion {
    fn from(val: &str) -> Self {
        match val {
            "3" => NFSVersion::NFSv3,
            "4.0" => NFSVersion::NFSv4p0,
            "4.1" => NFSVersion::NFSv4p1,
            "4.2" => NFSVersion::NFSv4p2,
            _ => NFSVersion::Unknown,
        }
    }
}

/// Struct describing attributes for an NFS entry.
#[derive(Debug, Default, PartialEq, Clone)]
pub struct Attr {
    /// Returned NFSv4 attribute bits 0–63, covering all fields represented here.
    /// A clear bit means its field was omitted, even if the decoded value is zero.
    /// `Some([0, 0])` represents an empty v4 attribute set; `None` is the fixed
    /// NFSv3 fattr3 layout (or an explicitly constructed synthetic attribute set).
    pub nfs4_attributes: Option<[u32; 2]>,
    pub type_: u32,
    pub file_mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub filesize: u64,
    pub used: u64,
    pub spec_data: [u32; 2],
    pub fsid: u64,
    pub fileid: u64,
    pub atime: Time,
    pub mtime: Time,
    pub ctime: Time,
    /// NFSv4 ACL decoded from FATTR4_ACL (attr #12). `None` for NFSv3 or if not requested.
    /// Ordinary observations do not request it; use [`Mount::get_acl`] for ACL reads.
    pub acl: Option<Acl>,
    /// NFSv4 raw owner string (attr #35), e.g. "root@localdomain" or "0".
    /// Empty string for NFSv3 or if not present.
    pub owner: String,
    /// NFSv4 raw owner_group string (attr #37 in NFSv4.1).
    pub owner_group: String,
    /// NFSv4.1 per-entry filehandle (FATTR4_FILEHANDLE, attr #19).
    /// Returned by READDIR when requested in the attr bitmap.
    /// Empty for NFSv3 or if not requested.
    pub filehandle: Bytes,
}

/// NFSv4 ACE type (RFC 7530 §6.2.1.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum AceType {
    AccessAllowed = 0,
    AccessDenied = 1,
    SystemAudit = 2,
    SystemAlarm = 3,
}

/// NFSv4 ACE flags bitfield (RFC 7530 §6.2.1.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AceFlags(pub u32);

impl AceFlags {
    pub const FILE_INHERIT: u32 = 0x0000_0001;
    pub const DIRECTORY_INHERIT: u32 = 0x0000_0002;
    pub const NO_PROPAGATE_INHERIT: u32 = 0x0000_0004;
    pub const INHERIT_ONLY: u32 = 0x0000_0008;
    pub const SUCCESSFUL_ACCESS: u32 = 0x0000_0010;
    pub const FAILED_ACCESS: u32 = 0x0000_0020;
    pub const IDENTIFIER_GROUP: u32 = 0x0000_0040;
    pub const INHERITED: u32 = 0x0000_0080;

    pub fn contains(self, flag: u32) -> bool {
        self.0 & flag != 0
    }
}

/// NFSv4 ACE access mask bitfield (RFC 7530 §6.2.1.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AceMask(pub u32);

impl AceMask {
    pub const READ_DATA: u32 = 0x0000_0001;
    pub const LIST_DIRECTORY: u32 = 0x0000_0001;
    pub const WRITE_DATA: u32 = 0x0000_0002;
    pub const ADD_FILE: u32 = 0x0000_0002;
    pub const APPEND_DATA: u32 = 0x0000_0004;
    pub const ADD_SUBDIRECTORY: u32 = 0x0000_0004;
    pub const READ_NAMED_ATTRS: u32 = 0x0000_0008;
    pub const WRITE_NAMED_ATTRS: u32 = 0x0000_0010;
    pub const EXECUTE: u32 = 0x0000_0020;
    pub const DELETE_CHILD: u32 = 0x0000_0040;
    pub const READ_ATTRIBUTES: u32 = 0x0000_0080;
    pub const WRITE_ATTRIBUTES: u32 = 0x0000_0100;
    pub const DELETE: u32 = 0x0001_0000;
    pub const READ_ACL: u32 = 0x0002_0000;
    pub const WRITE_ACL: u32 = 0x0004_0000;
    pub const WRITE_OWNER: u32 = 0x0008_0000;
    pub const SYNCHRONIZE: u32 = 0x0010_0000;

    pub fn contains(self, mask: u32) -> bool {
        self.0 & mask != 0
    }
}

/// A single NFSv4 Access Control Entry (RFC 7530 §6.2.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NfsAce {
    pub ace_type: AceType,
    pub flags: AceFlags,
    pub access_mask: AceMask,
    pub who: String,
}

/// NFSv4 ACL: ordered list of access control entries.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Acl {
    pub aces: Vec<NfsAce>,
}

/// NFSv4.1 ACL-wide flags carried by FATTR4_DACL and FATTR4_SACL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Acl41Flags(pub u32);

impl Acl41Flags {
    pub const AUTO_INHERIT: u32 = 0x0000_0001;
    pub const PROTECTED: u32 = 0x0000_0002;
    pub const DEFAULTED: u32 = 0x0000_0004;

    pub fn contains(self, flag: u32) -> bool {
        self.0 & flag != 0
    }
}

/// NFSv4.1 DACL/SACL value (`nfsacl41`): ACL-wide flags plus ordered ACEs.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NfsAcl41 {
    pub flags: Acl41Flags,
    pub aces: Vec<NfsAce>,
}

/// Bitmask of ACE types supported by the server (FATTR4_ACLSUPPORT, attr #13).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AclSupport(pub u32);

impl AclSupport {
    pub const ALLOW: u32 = 0x0000_0001;
    pub const DENY: u32 = 0x0000_0002;
    pub const AUDIT: u32 = 0x0000_0004;
    pub const ALARM: u32 = 0x0000_0008;

    pub fn supports(self, ace_type: u32) -> bool {
        self.0 & ace_type != 0
    }
}

/// Struct describing non-volatile file system state information.
#[derive(Debug, Default, PartialEq)]
pub struct FSInfo {
    pub attr: Option<Attr>,
    pub rtmax: u32,
    pub rtpref: u32,
    pub rtmult: u32,
    pub wtmax: u32,
    pub wtpref: u32,
    pub wtmult: u32,
    pub dtpref: u32,
    pub maxfilesize: u64,
    pub time_delta: Time,
    pub properties: u32,
}

/// Struct describing volatile file system state information.
#[derive(Debug, Default, PartialEq)]
pub struct FSStat {
    pub attr: Option<Attr>,
    pub tbytes: u64,
    pub fbytes: u64,
    pub abytes: u64,
    pub tfiles: u64,
    pub ffiles: u64,
    pub afiles: u64,
    pub invarsec: u32,
}

/// Struct describing an NFS entry response as returned by various procedures.
#[derive(Debug, Default, PartialEq, Clone)]
pub struct ObjRes {
    pub fh: Bytes,
    pub attr: Option<Attr>,
}

/// Struct describing path configuration for an NFS entry as returned by [`Mount::pathconf`] and [`Mount::pathconf_path`].
#[derive(Debug, Default, PartialEq)]
pub struct Pathconf {
    pub attr: Option<Attr>,
    pub linkmax: u32,
    pub name_max: u32,
    pub no_trunc: bool,
    pub chown_restricted: bool,
    pub case_insensitive: bool,
    pub case_preserving: bool,
}

/// Availability of the optional NFSv4 attributes represented by [`Pathconf`].
#[derive(Debug, Default, PartialEq, Eq, Clone, Copy)]
pub struct PathconfSupport {
    pub linkmax: bool,
    pub name_max: bool,
    pub no_trunc: bool,
    pub chown_restricted: bool,
    pub case_insensitive: bool,
    pub case_preserving: bool,
}

impl PathconfSupport {
    pub const fn all() -> Self {
        Self {
            linkmax: true,
            name_max: true,
            no_trunc: true,
            chown_restricted: true,
            case_insensitive: true,
            case_preserving: true,
        }
    }
}

/// PATHCONF values plus explicit availability for optional NFSv4 attributes.
///
/// When an availability field is false, the corresponding value is a
/// conservative compatibility default and must not be interpreted as a
/// server-reported value.
#[derive(Debug, Default, PartialEq)]
pub struct SupportedPathconf {
    pub values: Pathconf,
    pub available: PathconfSupport,
    /// NFSv4 filesystem identifier that scopes `supported_attrs`.
    pub fsid: Option<(u64, u64)>,
}

/// Struct describing a single NFS entry as returned by [`Mount::readdir`] and [`Mount::readdir_path`].
#[derive(Debug)]
pub struct ReaddirEntry {
    pub fileid: u64,
    pub file_name: Bytes,
}

/// Struct describing a single NFS entry as returned by [`Mount::readdirplus`] and [`Mount::readdirplus_path`].
#[derive(Debug)]
pub struct ReaddirplusEntry {
    pub fileid: u64,
    pub file_name: Bytes,
    pub attr: Option<Attr>,
    pub handle: Bytes,
}

/// Validate only acknowledgements that still require stable storage.
pub(crate) fn verify_write_batch(
    protocol: NFSVersion,
    writes: &[WriteOutcome],
    actual: Option<[u8; 8]>,
) -> Result<()> {
    for write in writes
        .iter()
        .filter(|w| w.committed != crate::WriteCommitted::FileSync)
    {
        if let Some(expected) = write.verifier
            && actual != Some(expected)
        {
            return Err(write_verifier_changed(protocol));
        }
    }
    Ok(())
}

#[cfg(test)]
mod negotiated_size_tests {
    use super::*;

    #[test]
    fn empty_read_requires_eof() {
        assert!(read_reply(Bytes::new(), false).is_err());
        assert!(read_reply(Bytes::new(), true).unwrap().is_empty());
        assert_eq!(
            read_reply(Bytes::from_static(b"short"), false).unwrap(),
            b"short"[..]
        );
    }

    #[test]
    fn automatic_sizes_respect_server_and_client_limits() {
        assert_eq!(negotiated_io_size(4096).unwrap(), 4096);
        assert_eq!(
            negotiated_io_size(2 * 1024 * 1024).unwrap(),
            2 * 1024 * 1024
        );
        assert_eq!(negotiated_io_size(u64::MAX).unwrap(), MAX_IO_SIZE);
        assert!(negotiated_io_size(0).is_err());
    }

    #[test]
    fn directory_replies_are_sized_from_the_server_unless_the_url_sets_them() {
        // An explicit `readdir-buffer` wins, whatever the server publishes.
        assert_eq!(
            directory_reply_limits(Some((2048, 4096)), Some(1 << 20)),
            (2048, 4096)
        );
        // Otherwise the negotiated read limit sizes both.
        assert_eq!(
            directory_reply_limits(None, Some(1 << 20)),
            (1 << 20, 1 << 20)
        );
        assert_eq!(directory_reply_limits(None, Some(32768)), (32768, 32768));
        // No published limit: the previous default.
        assert_eq!(
            directory_reply_limits(None, None),
            (DEFAULT_READDIR_BUFFER, DEFAULT_READDIR_BUFFER)
        );
        assert_eq!(DEFAULT_READDIR_BUFFER, 8192);
    }
}

#[cfg(test)]
mod write_committed_tests {
    use super::*;

    #[test]
    fn response_levels_are_distinct_and_invalid_wire_values_fail() {
        for (wire, expected) in [
            (0, WriteCommitted::Unstable),
            (1, WriteCommitted::DataSync),
            (2, WriteCommitted::FileSync),
        ] {
            let outcome =
                WriteOutcome::new(7, WriteCommitted::try_from(wire).unwrap(), Some([9; 8]));
            assert_eq!(outcome.committed, expected);
            assert_eq!(outcome.count, 7);
            assert_eq!(outcome.verifier, Some([9; 8]));
            let verified = verify_write_batch(NFSVersion::NFSv3, &[outcome], Some([8; 8]));
            assert_eq!(verified.is_ok(), expected == WriteCommitted::FileSync);
        }
        assert!(WriteCommitted::try_from(3).is_err());
        assert!(WriteCommitted::try_from(u32::MAX).is_err());
    }
}
