# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Rust `Mount::create_new` requires a fresh file on NFSv3 and NFSv4.
  An existing name is a conflict. Reconcile uncertain results before retrying.
  Ordinary `create`, path opens and Python modes retain their existing creation semantics.

### Changed

- Directory replies no longer share a process-wide memory budget. Retaining
  entries across pages can increase memory usage. Each RPC remains subject
  to the mount and transport limits.

### Fixed

- Cancelling a Rust NFSv4.1 guarded create now retains ownership of a late
  confirmed OPEN and releases its reference before mount teardown.
- A guarded OPEN with a missing reply can rebind an idle connection once and
  recover its original session-cached response within the existing RPC budget.

- File close errors now expose the first transport error kind and report a
  disconnect in any phase without changing the recorded operation outcome.

- Portmapper discovery now returns the last address's original error when
  every address fails, preserving transport and protocol error types.

## [0.13.2] - 2026-11-25

### Changed

- NFSv3, v4.0 and v4.1 directory listing preserves raw name bytes. Rust
  directory entries expose shared `Bytes` and lookup, stat and open paths
  take byte slices. Python exposes read-only name views, accepts byte
  paths and can scan, stat and open entries from the same mount directly.
  A process-wide budget bounds retained directory responses.
- Namespace mutations, metadata paths, and symlink resolution preserve raw
  filename bytes across NFSv3, v4.0 and v4.1. Rust `readlink` returns `Bytes`.
  Python `readlink` and the resolved path expose read-only byte views.
- Export discovery returns raw path and group bytes (`Bytes` in Rust and
  `bytes` in Python). Mount URLs preserve percent-encoded export path bytes.
- Python `NfsError.filename` and `RecoveryEvent.path` expose path bytes.

- Rust `StateidFailure` variants were renamed from `RecoverableState` and
  `StateRecoveryExhausted` to `Recoverable` and `Exhausted`. This is a source
  breaking change for callers that match the enum exhaustively; the
  `NfsError::StateRecoveryExhausted` error and the Python exception classes are
  unchanged.

### Added

- Rust `Dialer` trait, `Endpoint`, `TcpDialer`, `MountOptions`, `mount_with`
  and `list_exports_with`: every connection of a mount (portmapper, MOUNT, NFS,
  NFSACL, pNFS data servers and reconnects) can be opened by a caller-supplied
  dialer over any byte stream, with server names resolved by the dialer. The
  URL entry points keep their behavior through the default `TcpDialer`.
  Every RPC record is flushed before it counts as sent, so a buffered
  stream works, and closing a stream is bounded by a deadline.
- Python `dialer` option for `Client.connect`, `AsyncClient.connect`,
  `list_exports` and `list_exports_async`, and the `Dialer` protocol: an object
  whose `dial(host, port)` returns a connected socket opens every connection.
  The client owns the socket and the RPC records stay in native code. Only a
  plain `socket.socket` is taken, and at most 16 dial calls run at once.

### Fixed

- Updated the URL parser to 2.5.9 to address RUSTSEC-2026-0592.

- A lock that NFSv4.0 state recovery cannot reclaim no longer leaves the
  surviving open usable: `read` and `write` on that file handle fail with
  `NfsError::StateRecoveryExhausted` (operation `read`/`write`, source
  `LockDenied`) until the caller reacquires a lock that restores the lost
  protection (at least as strong, covering the lost range) or closes the handle,
  while unrelated file handles keep working. A disjoint or weaker lock on the
  same handle does not lift the gate, and I/O that was already waiting when the
  loss was recorded is rechecked before it is sent. Previously the mount resumed
  and I/O continued outside the application's critical section.
- NFSv4.2 retries `EXCHANGE_ID` once without `FENCE_OPS` after a definite
  `NFS4ERR_INVAL`, preserving the client identity and minor version.
- NFSv4.1 named-attribute requests use the RFC 5662 `OPENATTR` opcode.
- Admitted NFSv4.1 named-attribute writes finish cleanup after caller cancellation.
  Potentially completed truncating requests are fenced to their original session.
- Python opens through a directory entry verify its handle before truncation.
  Names reused by a replacement file cannot redirect writes.
- Rust ACL and xattr path helpers and Python ACL, xattr and NFSv4.2 path
  operations accept the raw names returned by directory listing.
- Python `listdir` collects names in compact blocks and releases RPC
  replies as it reads them, so small pages can be collected across large directories.
- NFSv4 namespace requests write borrowed filename bytes directly to the
  final XDR buffer. RPC sends the record prefix alongside that buffer.
- NFSv3 preserves RPC `GARBAGE_ARGS` as a definite rejection in Rust and
  Python, including when Linux nfsd rejects an oversized lookup component.
- NFSv4.0 path lookup resolves `.` locally, avoiding `NFS4ERR_BADNAME` when
  Rust or Python uses `.` to list or stat the mounted root.
- NFSv3 path lookup on Unix preserves a literal backslash filename component
  instead of silently returning or resolving from its parent directory.
- NFSv4.0 `read` no longer falls back to an anonymous-stateid READ while the
  mount is not `Ready`: after state loss its locks are gone and the handle has
  no open lane to gate at dispatch, so that read could run outside a byte-range
  lock another client may hold (servers enforce only share reservations and
  mandatory locks) while `write` already failed. A zero-length read still
  returns an empty buffer without reaching the server. A size-changing SETATTR
  is refused the same way, with or without an open lane, while metadata-only
  SETATTR keeps using the anonymous stateid.

## [0.12.0] - 2026-11-09

### Changed

- Rust callers constructing exhaustive `Attr` struct literals must initialize
  the new `nfs4_attributes` field or use `..Attr::default()`. The Python
  `FileInfo` shape is unchanged.

### Added

- Rust `Mount::resolve_path` / `sync_resolve_path` and Python `Client.resolve` /
  `AsyncClient.resolve` follow symbolic links within the mounted namespace.
  `PathResolution` returns final path/metadata and distinguishes missing targets,
  non-directory components, mount-boundary limitations and the 40-link limit.
  Permission, connection and stale-handle failures remain typed errors.

### Fixed

- READLINK rejects non-UTF-8 targets with a typed encoding error instead of
  replacing bytes and potentially resolving a different file. This applies to
  the String-based Rust and Python interfaces across all supported protocols.

- Ordinary NFSv4 attribute queries no longer request ACLs implicitly. Callers
  use the existing `Mount::get_acl` for required ACL metadata, avoiding repeated
  reads and unrelated ACL permission failures in LOOKUP/GETATTR/READDIR.
- Common Rust `Attr` retains the returned NFSv4 attribute mask in
  `nfs4_attributes`, distinguishing omitted metadata from valid zero values.
- NFSv4.1/v4.2 CREATE, REMOVE, RENAME and LINK retain an uncertain outcome
  when their session/replay identity is lost. They no longer establish a fresh
  session and repeat a possibly completed namespace mutation automatically.
- NFSv4.1/v4.2 read-only MDS and data-server requests requery once with a
  fresh sequence when a lost reply was not cached. The existing operation
  deadline is retained; repeated failures remain typed errors and modifying
  requests retain their uncertain outcome without being reissued.

## [0.11.3] - 2026-11-04

### Changed

- pNFS READ reuses a single owned data-server response, allocating stripe and
  final assembly buffers only when multiple nonempty pieces need joining.
  Short reads, EOF prefixes, layout generations and fallback semantics remain
  unchanged; this reduces copying without changing session replay protection.

### Added

- Nightly AFX acceptance for one WRITE spanning independent pNFS data servers,
  requiring actual partial mutation, uncertain-outcome reporting, restored
  connectivity, reopen/resume and full-file verification with owned cleanup.

## [0.11.2] - 2026-11-03

### Fixed

- Fence Python async completion notifications before resuming awaiters, so
  interpreter shutdown cannot race a bridge thread still returning from
  `call_soon_threadsafe`. The fence releases the GIL while draining and also
  handles cancelled futures after their cancellation callback runs.

### Changed

- Rust `BufferedFile::read_at` reuses a single owned READ response instead of
  copying its payload. Multiple responses and short reads still produce ordered,
  contiguous output with the same EOF and error semantics.

- Python creating opens reuse the resolved parent directory. Built-in NFS
  engines use guarded creation, omit size-zero SETATTR only after confirmed
  fresh creation, and send NFSv4 creation permissions with OPEN when supported.
  Existing and concurrently created files retain their permissions and still
  truncate for `wb`/`w+b`; append modes preserve contents.

- Python sync and async `listdir` use name-only READDIR rather than
  `scandir`/READDIRPLUS. They no longer require full directory-entry attributes;
  use `scandir` when metadata or file handles are needed.

### Added

- Opt-in Linux memory benchmark with shared protocol-independent pattern data,
  separate WRITE/READ measurements, repeated reads, synchronized reader processes,
  and checks for retained large allocations. These diagnostics do not replace
  the accepted per-environment release performance baselines.

- Rust `OpenOptions` and `Mount::open_path_with_options` express access,
  optional creation permissions, and truncation through one stateful API.
  Close the returned resource with `Mount::close_stateful`.

## [0.11.1] - 2026-11-02

### Fixed

- Preserve the initial typed disconnect when a connection reset during NFSv4.1
  binding leaves the replacement transport unready. Its later admission error
  must not replace the logical request's network cause or cumulative send evidence.
  Waiting callers also receive typed `NotConnected` for an unusable rebound
  connection instead of an unclassified RPC error.

## [0.11.0] - 2026-11-02

### Changed

- Definite transport loss now uses a short default recovery policy, without a
  URL switch: at most four reconnects in a shared 500 ms budget, subject to the
  original request's replay permission and deadline. Backoff, TCP setup, NFSv4.1
  connection binding and replay all count. Exhaustion preserves the first typed
  disconnect and sent/uncertain outcome evidence. Ordinary response deadlines and
  server-busy retry policies remain separate. The `fail_fast` URL setting is removed.

## [0.10.1] - 2026-11-02

### Added

- Opt-in `fail_fast=true` URL policy for scanners that own recovery. Definite
  transport loss returns immediately without reconnecting or replaying an RPC
  on NFSv3, v4.0, v4.1 and v4.2. The default recovery policy is unchanged.
- Rust `NfsError::transport_error_kind()` and `is_connection_lost()` preserve
  typed transport evidence through uncertain-operation wrappers. A deadline
  remains distinct from definite connection loss.

### Fixed

- Reject requests admitted after their RPC reader stopped, instead of waiting
  for a response from a dead reader. Keep the original I/O error kind when
  failing requests already in flight, and retain transmission/uncertainty evidence.

## [0.10.0] - 2026-11-02

### Changed

- Rust `NfsError` gains the public `ServerBusy` variant and retry metadata.
  Downstream exhaustive matches must handle the new variant. Python adds
  `NfsServerBusyError` under `NfsRetryableError`.

### Added

- NFSv4.2 support for the existing Rust/Python file APIs through exact
  `version=4.2`, ordered fallback lists, and Python `Version.NFS_V4_2`.
  Sessions, recovery, lease renewal, callbacks and teardown retain the selected
  minor version; pNFS data servers independently negotiate v4.2/v4.1.
  Optional synchronous intra-server COPY, CLONE, SEEK, ALLOCATE/DEALLOCATE,
  READ_PLUS and RFC 8276 extended attributes are exposed in Rust and Python.
  Server rejections remain explicit; no client-side or async-copy fallback is
  implicit. Mutations retain OPENs/barriers through cancellation and COPY
  commits its returned verifier before reporting durable bytes.
- NFSv4.2 xattrs use the separate RFC 8276 namespace, including atomic
  create/replace policy and bounded cookie-checked LISTXATTRS pagination.
  v4.0/v4.1 retain OPENATTR named attributes. Missing RFC 8276 keys preserve
  NOXATTR (mapped to Python FileNotFoundError); XATTR2BIG maps to E2BIG.
- NFSv4.2 ACL calls distinguish per-filesystem unsupported attributes from
  malformed XDR responses.
- Isolated AFX NFSv4.2 lab runner covering all four data LIFs, with shared
  locking, kernel-client preparation and unconditional cleanup.
  Enabled-feature validation covers ordinary ACLs, xattrs, ALLOCATE, SEEK and
  whole-file DEALLOCATE. Partial DEALLOCATE remains an explicit server IO
  failure; COPY/CLONE/READ_PLUS remain unsupported on the tested AFX export.

### Fixed

- Apply one fixed bounded server-busy retry policy to NFSv3 JUKEBOX and safe
  NFSv4.0/v4.1/v4.2 DELAY/GRACE reissues, including independent pNFS DS calls.
  Share 16 busy retries and a 60 s budget across nested calls, using equal-jitter
  exponential backoff (200 ms base, 5 s cap), without a disabled mode. Preserve
  SEQUENCE identities correctly, never replay completed mutations, and avoid
  restarting exhausted backpressure through pNFS layout refresh. Rust ServerBusy
  and Python NfsServerBusyError retain the original status and retry metadata.

- NFSv4.2 mutations retain uncertain results when cancellation happens after
  result readiness, and publish task failure before releasing file barriers.
  Python retains nested operation/CLOSE recovery failures and identifies the
  COPY/CLONE destination as the file requiring verification.
- NFSv4.1/v4.2 resolve `.` path components locally, allowing default mount-root
  attribute queries without sending an invalid LOOKUP name.

- NFSv4.1 retains admitted WRITE tasks after caller cancellation, settles
  unclaimed successful receipts, and preserves unclaimed uncertain outcomes
  independently of layout-cache/session invalidation. CLOSE and COMMIT wait for
  owned writes; uncertain files require verification and a fresh mount.
- NFSv4.1 UMOUNT drains admitted operations and attempts OPEN/session/transport
  cleanup after layout-return errors, including when its waiting caller is
  cancelled. Structured uncertainty remains discoverable in close error reports.
- NFSv4.1 directory page requests participate in shutdown draining independently
  of iterator polling; cancelled waits on retained streams cannot stall UMOUNT.
- Validate bare MDS session/client destruction responses instead of treating a
  successful RPC exchange as successful protocol cleanup.

## [0.9.1] - 2026-10-28

### Testing

- Correct the real NFSv3 acceptance check to distinguish native POSIX ACL
  support from NFSv4 stateful capabilities. Servers advertising the optional
  NFSACL extension must pass the same namespace and data-integrity checks.
- Version 0.9.0 was tagged but not published: its release gate caught the stale
  capability assertion. This release retains the native POSIX ACL API and 0.9
  source compatibility boundary documented below.

## [0.9.0] - 2026-10-28

### Added

- Rust `Mount::get_posix_acl` and `Mount::set_posix_acl` read and replace complete
  native POSIX access/default ACLs over the optional NFSACL v3 extension, with
  matching `get_posix_acl_path` and `set_posix_acl_path` convenience methods. Raw
  permissions and masks are preserved, and an empty default list explicitly
  clears the destination default ACL. GETACL responses require complete masks
  and bounded arrays; SETACL is sent once and preserves uncertain outcomes.
- `PosixAcl`, `PosixAclEntry`, and `MountCapabilities::posix_acl` expose the native
  POSIX ACL model separately from NFSv4 `acl` support. NFSv3 mounts probe the
  extension, including a discovered dedicated port when needed; failure of the
  optional probe does not prevent ordinary NFS operations. Existing struct
  literals for `MountCapabilities` must supply the new field or use `Default`.

### Changed

- This release advances the Cargo SemVer compatibility boundary to 0.9 because
  adding the public `MountCapabilities::posix_acl` field breaks exhaustive struct
  literals used by 0.8 callers. Supply the new field or use `..Default::default()`.
- Authoritative RPC program, version and procedure unavailability is reported as
  `NfsError::Unsupported`. Authentication, malformed arguments and server failures
  remain RPC errors. Per-object ACL rejection does not disable the extension for
  the rest of the mount.

## [0.8.8] - 2026-10-27

### Fixed

- NFS export URL path segments are percent-decoded once before mounting. Raw
  UTF-8 and encoded names now address the same export; invalid UTF-8, encoded
  separators, and NUL are rejected before an RPC is sent. This applies to both
  the Rust and Python connection APIs.

## [0.8.7] - 2026-10-22

### Changed

- Legacy NetApp lab acceptance explicitly requires ordinary NFSv4.1 integrity,
  not pNFS on a cluster that does not support it. Full read-back and sparse-file
  checks remain mandatory; DS evidence and unavailable physical pNFS fault
  scenarios are reported separately. The standalone pNFS runner remains strict
  by default, and per-environment performance baselines are unchanged.

### Fixed

- A single pNFS file now uses the full server-provided stripe table even when
  all data servers share one filehandle. Sparse layouts use the OPEN, shared,
  or per-physical-DS filehandle as specified by RFC 8881; dense layouts use
  per-stripe filehandles, including repeated DS entries. Invalid mappings are
  rejected before data I/O. Nonzero pattern offsets preserve sparse logical
  offsets and split requests at the correct relative stripe boundaries.

- pNFS layout/device refresh is now driven by uncovered file ranges, device
  notifications, and definite DS rejection rather than synchronous 1 GiB
  write barriers. Concurrent cache misses share control RPCs. A batch wholly
  rejected with `NFS4ERR_STALE` refreshes its mapping and retries once on the
  DS before safe MDS fallback; partial, short-write, and transport-uncertain
  outcomes remain non-replayable. Dirty receipts retain their original DS
  identities and must commit before an obsolete mapping is replaced.

- A layout-cache waiter from an old session generation cannot issue a new-session
  LAYOUTGET through its obsolete singleflight gate after recovery.

- An NFSv3 or MOUNT reply that ends inside the XDR padding after a name, file
  handle or other opaque (RFC 4506 §4.10) is now a decode error
  (`NfsError::Xdr`, wrapped in `NfsError::OperationOutcome` for NFS
  operations) instead of a panic. The decoder header generated by
  fastxdr 1.0.2 checked that the opaque's data was present but advanced past
  its padding unchecked (`Bytes::advance`); `build.rs` now adds the check to
  the generated code and fails the build if that code changes shape. NFSv4.x
  replies are decoded by hand and already checked their padding.

## [0.8.6] - 2026-09-27

### Changed

- Without a `readdir-buffer` URL parameter (Python `readdir_buffer`), READDIR
  and READDIRPLUS `dircount` and `maxcount` now come from the server's published
  read limit at mount time instead of a fixed 8192 bytes: NFSv3 FSINFO `rtmax`,
  NFSv4.0 `maxread`, NFSv4.1 `maxread` bounded by the session's maximum
  response size — the same limit READ uses, bounded by the 4 MiB client
  payload ceiling. `dircount` equals `maxcount`: it bounds only a subset of the
  reply, and `dtpref` is not used (Linux knfsd reports one page there). An
  NFSv4.0 server that publishes no `maxread` keeps 8192. Both the page
  interface and the streaming `readdirplus` use the new sizes; an explicit
  `readdir-buffer` is unchanged. Measured on a 50,000-file directory: ONTAP
  caps replies at its 32 KiB `dtpref` itself (NFSv3 41 → 175 entries per
  reply, NFSv4.x 23 → 95; listing 2.2–2.5× faster); a DXN-2 server answers
  the full 1 MiB (NFSv3 45 → about 5,600 entries per reply, NFSv4.0 39 →
  5,000), so one reply is about 1 MiB and the first page arrives later
  (milliseconds → a few hundred milliseconds) while the whole listing is
  faster. Callers that hold several pages at once hold correspondingly more
  memory; set `readdir-buffer` to keep the previous size.
- READDIR and READDIRPLUS requests get the deadline a READ of their `maxcount`
  gets (a fixed 5 s on NFSv3 and NFSv4.1, 10 s on NFSv4.0 before), since a
  reply can now be up to the read limit.
- The file handle of each directory entry is a copy, not a slice of the reply,
  so keeping a handle no longer keeps the whole reply in memory.

### Fixed

- NFSv3 READDIR and READDIRPLUS replies are decoded one entry after another
  instead of recursively along the XDR entry list, and are no longer held as a
  boxed linked list. A reply with thousands of entries (about 6,000 READDIRPLUS
  entries per MiB) overflowed the stack of a debug build; dropping such a list
  was recursive too.

## [0.8.5] - 2026-09-27

### Added

- `Mount::readdirplus_page` reads one READDIRPLUS (NFSv3) or READDIR (NFSv4.0,
  NFSv4.1) page from a caller-held `DirectoryCookie` (cookie and cookie
  verifier) and returns a `ReaddirplusPage` with the entries, the position
  after them and the EOF flag. A listing interrupted by a transient failure can
  continue from the last page received, also on a new mount, instead of
  restarting. Pages that make no progress are rejected. The existing
  `readdirplus` streams are unchanged; implementations of `Mount` outside this
  crate inherit a default that returns `NfsError::Unsupported`.
- `NfsError::is_bad_directory_cookie` identifies a rejected listing position
  (`NFS3ERR_BAD_COOKIE`, `NFS4ERR_BAD_COOKIE`, `NFS4ERR_NOT_SAME`), after which
  only a restart from the beginning is possible.
- Python `Client.scandir_page` and `AsyncClient.scandir_page` expose the page
  interface with the `DirectoryCookie` and `DirectoryPage` types. A page that
  makes no progress raises `NfsEncodingError`.

### Changed

- Python raises the new `NfsBadCookieError` for `NFS3ERR_BAD_COOKIE`,
  `NFS4ERR_BAD_COOKIE` and `NFS4ERR_NOT_SAME`. It subclasses
  `NfsProtocolError`, which these statuses raised before.
- The `NFS4ERR_NOT_SAME` error text is now "verifier or attribute mismatch"
  (previously "verify/nverify mismatch"), since READDIR also returns it.
- The user guide links to the API reference of this release.

### Known limitations

- Detecting a cookie repeated across pages is the caller's responsibility.
- Stale positions are only reported when the server checks them. NetApp ONTAP
  (NFSv3, NFSv4.0, NFSv4.1) rejects a garbage cookie verifier with
  `BAD_COOKIE`; the DXN-2 NFS server (NFSv3, NFSv4.0) accepts both a garbage
  cookie and a garbage verifier, and both servers answer an unknown cookie
  with an empty EOF page instead of an error. A resumed listing on such
  servers can silently miss or repeat entries if the directory changed.

## [0.8.4] - 2026-09-11

### Fixed

- NFSv3 `READDIR` and `READDIRPLUS` omit the server-provided `.` and `..`
  entries while preserving cookie-based pagination.

## [0.8.3] - 2026-09-11

### Fixed

- pNFS data-server connection and session initialization now time out after one
  second instead of five, reducing pre-WRITE fallback latency while retaining
  unreachable-server caching. The budget covers TCP connection, EXCHANGE_ID and
  CREATE_SESSION; WRITE and teardown deadlines are unchanged.

## [0.8.2] - 2026-09-09

### Fixed

- NFSv4.1 named attributes replace shorter/empty values correctly, complete short
  reads and writes without a fixed complete-value size cap, and preserve
  write/CLOSE failures. A successful truncating OPEN followed by GETFH failure
  now reports an uncertain outcome with verification guidance, without replaying
  the truncation on a later DELAY/GRACE response.
  Attribute listings now handle NOENT and echo directory cookie verifiers.
- RPC deadlines include admission and sending; interrupted partial frames close
  their connection. GETPORT validates payload length and port range without panic.
- NFSv3/v4.1 directory scans reject non-EOF empty pages and repeated page cookies.
  NFSv4.1 honors `readdir-buffer` within session capacity and preserves mount errors.
- Rust `BufferedFile` makes successful close idempotent and fences subsequent I/O.
- Reliability mappings are checked against executed tests; the production panic
  helper scan parses Rust syntax instead of truncating at a test-only import.
  CI now executes Rust documentation tests.

## [0.8.1] - 2026-09-09

- Ship the complete Python API reference and user guide inside both the wheel and source distribution, with links from the PyPI description.
- Check documentation coverage against every exported Python symbol, method, property, data field, and enum member; validate packaged documentation bytes.
- Include the concurrent read and API cleanup changes from 0.8.0, whose registry publication was cancelled to include documentation in this release.

## [0.8.0] - 2026-09-09

- Remove Python `Client.read_bytes` and `Client.write_bytes`, including async variants. Use `client.open()` and File methods instead.
- Preserve all four Python File read methods. `read` and `read_at` now use negotiated chunks with up to eight concurrent requests, complete short reads, and stop at EOF.
- Assemble returned Python bytes directly from owned response buffers, eliminating the intermediate payload copy. `readinto` continues filling caller-owned buffers.
- Update API stubs, examples, real-protocol validation scripts, and regression coverage.

## [0.7.1] - 2026-09-09

### Documentation

- Update the PyPI README with file-handle directory scanning, reusable 40 MiB
  read buffers, durable writes, async examples, negotiated chunk limits, and
  nanosecond timestamp fields. Clarify that write input is snapshotted and that
  acknowledged byte counts are not safe resume offsets.
- No runtime or public API changes from 0.7.0.

## [0.7.0] - 2026-09-08

### Fixed

- Concurrent write failures preserve uncertainty from every failed chunk even
  when the selected lowest-offset error is definite and no bytes were acknowledged.
- Python `flush` waits for active writes and their commits, including owned
  operations settling after caller cancellation or timeout.
- In-progress pNFS commits are no longer marked failed. Failed or cancelled
  commits retain failure state; incoming writes check it after the file I/O gate.

### Added

- **Breaking:** `WriteOutcome.stable` is replaced by `committed: WriteCommitted`
  (`Unstable`, `DataSync`, `FileSync`), preserving the server's full WRITE
  commitment response. `WriteOutcome::new` takes this enum instead of a bool.
  pNFS reports the weakest level across the contributing DS replies and retains
  individual verifiers and routing information for batch commit.

- **Breaking:** Python `FileInfo.atime_ns`, `mtime_ns`, and `ctime_ns` are
  renamed to `atime`, `mtime`, and `ctime`. Values remain integer nanoseconds
  since Unix epoch; units are documented in field comments and the API guide.

- Python `scandir` accepts `DirectoryRef(path, fh=None)` and `DirEntry`.
  Supplied handles go directly to `readdirplus`; only absent handles require
  path lookup. Returned `DirEntry.fh` enables handle reuse during recursive scans.

- Python sync/async directory scans transfer bounded batches of up to 128
  entries across the native boundary, avoiding per-entry producer GIL handoffs
  and runtime waits while retaining public per-entry iteration.

- **Breaking:** URL and Python `rsize`/`wsize` options are removed. Mounts automatically derive I/O sizes from server limits and client/session capacities; pNFS also respects each DS session capacity.

- **Breaking:** Remove `readahead`, `IoOptions`, and `Mount::io_options`.
  `BufferedFile::new` now takes only mount and file handle. Reads cover only the
  requested range, with bounded concurrency and no retained read cache.
- Python `readinto` / `readinto_at` fill the entire writable caller buffer via
  up to 8 concurrent negotiated-size reads, continue short responses, and
  return the contiguous byte count. RPC payloads copy directly into the target
  without intermediate Python bytes. Cancellation and timeout prevent late
  buffer writes.
- **Breaking:** `Mount::write` / `write_path` (and their blocking variants)
  request UNSTABLE and return `WriteOutcome`. `write_stable` and
  `write_stable_path` have been removed. Use `write_all` for complete durable
  writes, or retain acknowledgements and call `Mount::commit_write_batch`.
- Python `write` / `write_at` and Rust `write_all` now use at most 8 concurrent
  UNSTABLE chunks, each bounded by negotiated `max_write`. Short writes are
  completed within each chunk; failures stop new chunks and settle active work.
  Successful calls finish their
  batch commit before returning successfully, across NFSv3, v4.0, and v4.1.
  The `writeback` option and 16 MiB commit threshold have been removed.
- pNFS writes request UNSTABLE on data servers. Batch commit groups requests
  by DS filehandle or routes them through the MDS as required by the layout,
  validates verifiers, and completes necessary LAYOUTCOMMITs before success.
  Payloads are retained for bounded recovery; recall/close settle pending DS
  writes before returning a layout.
- `flush` waits for active writes and `close` releases file state; neither
  postpones durability or errors from successful Python writes.

### Changed

- Storage benchmark reports durable `write_ms` and its `batch_commit_ms`
  component. The historical `commit_ms` remains an independent COMMIT RPC
  latency probe after durable writes, preserving the baseline metric meaning.
  This diagnostic probe is separate from production batch settlement, which
  skips extra COMMIT RPCs for all-FILE_SYNC batches.

### Fixed

- NFSv4.1 file layouts: `nfl_util` flags are decoded per RFC 5661 §13.3
  (`NFL4_UFLG_DENSE` = 0x1, `NFL4_UFLG_COMMIT_THRU_MDS` = 0x2, stripe unit in
  the upper 26 bits); the decoder previously read bit 30 as the dense flag.

## [0.6.1] - 2026-09-03

### Fixed

- Prevent NFSv4.0 create rollback from deleting a concurrently created file
  after an unchecked OPEN and failed SETATTR.
- Preserve failed NFSv4.1 CLOSE state for cleanup retry and surface the
  terminal cleanup error to Python callers.
- Enforce configured operation and connection deadlines consistently across
  synchronous and asynchronous Python clients.
- Preserve write-only share access during NFSv4 file creation and reject
  unknown NFS URL query options before connecting.

### Testing

- Gate release validation on Python 3.14 in addition to the supported lower
  and intermediate Python versions.

## [0.6.0] - 2026-08-30

### Added

- Add NFSv4.1 `dacl` and `sacl` GET and full-replacement SET protocol
  primitives for file handles and paths.
- Expose immutable DACL/SACL values and matching synchronous and asyncio
  operations through the typed Python API.

### Testing

- Validate file and directory DACL/SACL capability behavior against Linux
  knfsd and FAS2750 NFSv4.1 exports.
- Add an ACL-faithful migration matrix spanning NFSv4.0/NFSv4.1 and
  Linux/FAS2750, including ordered ACE fidelity and descendant inheritance.

### Known limitations

- The current Linux knfsd and FAS2750 validation exports omit NFSv4.1 DACL and
  SACL attributes and reject SET with `NFS4ERR_ATTRNOTSUPP`; callers receive a
  structured unsupported error. Ordinary NFSv4 ACL primitives remain usable.

## [0.5.8] - 2026-08-29

### Fixed

- Give the PyPI distribution a Python-specific README with verified sync,
  asyncio, metadata, xattr, protocol-selection, and recovery examples.
- Expand the Python user guide and state the tested NFSv3, experimental
  NFSv4.0, NFSv4.1, and x86_64 support boundaries precisely.
- Set the Python minimum to CPython 3.11 and publish a matching `abi3-py311`
  wheel instead of advertising Python 3.10 support.

## [0.5.7] - 2026-08-29

### Fixed

- Apply the release policy of three independent supplemental attempts to each
  Python artifact RSS plateau failure, accepting any successful retest while
  preserving failed-attempt evidence.

## [0.5.6] - 2026-08-29

### Security

- Upgrade `bytes`, `crossbeam-epoch`, and PyO3 dependencies to versions that
  address the current RustSec advisories enforced by the release gate.

## [0.5.5] - 2026-08-29

### Fixed

- Flatten immutable release artifacts before upload so audit and registry
  publication consume the exact validated wheel, sdist, and crate files.

## [0.5.4] - 2026-08-29

### Fixed

- Run release metadata validation with Python 3.11 for standard-library TOML
  support, then restore Python 3.10 for minimum-version artifact validation.

## [0.5.3] - 2026-08-29

### Fixed

- Bootstrap Python before validating release tag/version coupling on the
  self-hosted release runner.

## [0.5.2] - 2026-08-29

### Added

- Add typed synchronous and asyncio Python clients for NFSv3, experimental
  NFSv4.0, and NFSv4.1, including files, directories, namespace mutations,
  metadata, ACLs, xattrs, recovery events, and structured operation outcomes.
- Add an `abi3-py310` Linux x86_64 wheel and tested source distribution with
  complete stubs and a `py.typed` marker.
- Negotiate NFSv4 ACL capability from server-supported attributes.

### Changed

- Refresh the DXN NFSv4.0 performance baseline from nine independent capture
  windows and keep the repository storage gate as the sole release-blocking
  performance decision.
- Restrict the first Python artifact release to Linux x86_64.

### Testing

- Validate the final wheel and the wheel rebuilt from the source distribution
  across real NFSv3, NFSv4.0, NFSv4.1, and NetApp pNFS environments.
- Add deterministic Python contract, typing, concurrency, cancellation,
  lifecycle, memory-bound, fault, and packaging coverage.
- Run performance baseline capture every 20 minutes during bootstrap, reducing
  the expected nine-window collection period from about 18 hours to 160 minutes.

### Fixed

- Accept NFSv4 PATHCONF responses that omit RECOMMENDED attributes, expose
  per-field availability and filesystem scope, and retain one-RPC discovery.

## [0.5.1] - 2026-08-19

### Testing

- Add fail-closed nightly NFSv4.0 validation against the DXN
  `10.131.7.201:/jay_nfs` fixture, including negotiated I/O limits,
  self-contained namespace and data integrity checks, and concurrent I/O.
- Add independent cross-environment performance baselines for every real
  Linux, DXN, FAS2750, and NetApp pNFS endpoint/protocol combination, with
  scheduled multi-window capture, candidate release-gate tooling, and
  JSON/Markdown reports.

## [0.5.0] - 2026-08-14

### Added

- Add experimental AUTH_SYS NFSv4.0 support through the common `Mount` API,
  including namespace, metadata, ACL, stateful I/O, locks, lease recovery and
  opt-in automatic delegation callbacks.
- Add deterministic RFC/scripted coverage and physical FAS2750 validation
  through both reference data LIFs.

### Changed

- Accept exact `version=4.0` and ordered fallback lists while continuing to
  reject ambiguous `version=4`; NFSv3 remains the default.

### Known limitations

- RPCSEC_GSS is not included. NFSv4.0 remains experimental, and real server
  restart grace/reclaim evidence requires a dedicated fixture or maintenance
  window.

## [0.4.0] - 2026-08-13

### Added

- Add NFSv4.1 pNFS file-layout I/O with multi-file distribution, striped
  writes, incremental layout acquisition, and proactive layout refresh during
  large writes.
- Add explicit uncertain-outcome reporting for operations whose completion
  cannot be determined safely after a transport failure.

### Fixed

- Harden NFSv4.1 session, slot, lease, callback, reconnect, layout recall,
  dirty-range, and partial pNFS data-server failure handling.
- Singleflight concurrent cold connections to the same pNFS data server and
  fence cached reachability by session generation.
- Retry concurrent reserved-source-port tuple collisions for NFSv3 and
  NFSv4.1 connections while preserving the final concrete endpoint error.

### Testing

- Add scripted reliability coverage and physical NetApp NFSv4.1/pNFS nightly
  validation.

## [0.3.1] - 2026-07-30

### Fixed

- Limit the effective NFSv4.1 write size by the negotiated session request
  size, reserving protocol framing space to prevent `NFS4ERR_REQ_TOO_BIG`.

### Testing

- Exercise the full negotiated NFSv4.1 write size against the physical
  integration lab.

## [0.3.0] - 2026-07-29

### Added

- Asynchronous NFSv3 and NFSv4.1 client support over TCP.
- File, directory, metadata, link, ACL, and filesystem operations through the
  shared `Mount` interface.
- Configurable privileged or ephemeral source-port behavior.
- Physical-lab end-to-end coverage for NFSv3 and NFSv4.1.

[Unreleased]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.10.1...HEAD
[0.10.1]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.10.0...v0.10.1
[0.10.0]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.9.1...v0.10.0
[0.9.1]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.9.0...v0.9.1
[0.9.0]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.8.8...v0.9.0
[0.8.8]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.8.7...v0.8.8
[0.8.7]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.8.6...v0.8.7
[0.8.6]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.8.5...v0.8.6
[0.8.5]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.8.4...v0.8.5
[0.8.4]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.8.3...v0.8.4
[0.8.3]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.8.2...v0.8.3
[0.7.1]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.6.1...v0.7.0
[0.6.1]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.5.8...v0.6.0
[0.5.8]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.5.7...v0.5.8
[0.5.7]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.5.6...v0.5.7
[0.5.6]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.5.5...v0.5.6
[0.5.5]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.5.4...v0.5.5
[0.5.4]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.5.3...v0.5.4
[0.5.3]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.5.2...v0.5.3
[0.5.2]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.5.1...v0.5.2
[0.5.1]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/JayTsu-sh/nfs-rs/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/JayTsu-sh/nfs-rs/releases/tag/v0.3.0
