# Terrasync integration lab

The lab is shared by `nfs-rs`, `data-mover-rs`, and `terrasync-rs`.

| Role | Management | Data | Services |
|---|---|---|---|
| Controller | 10.131.9.11 | 10.10.1.11 | GitHub Actions Runner |
| Source | 10.131.9.12 | 10.10.1.12 | NFSv3, NFSv4.0, NFSv4.1, RustFS |
| Destination | 10.131.9.13 | 10.10.1.13 | NFSv3, NFSv4.0, NFSv4.1, RustFS |
| Worker | 10.131.9.14 | 10.10.1.14 | RustFS, fault injection |
| FAS2750 nightly LIFs | 10.128.58.40 | 10.128.61.102, 10.128.61.103 | SVM `usmp_test`; dedicated `/nfsrs_v40_test`, `/nfsrs_pnfs_a`, `/nfsrs_pnfs_b`; NFSv4 ACL and delegation enabled, pNFS disabled; nightly runner `10.131.9.11` and controller `10.131.9.10` only |
| Legacy NetApp primary LIF | 10.128.61.20 (management) | 10.128.56.160 | retired; SVM `Test-y` no longer available |
| Legacy NetApp secondary LIF | — | 10.128.56.161 | retired; historical endpoint, not proof of DS routing |
| OTS pNFS MDS LIF | — | 10.30.3.154 | ONTAP; pNFS advertised (verified 2026-11-24); dedicated export `/nfsrs_pnfs_a`; data network unreachable from the runner, reached through 10.128.134.90 -> 10.128.135.141 |
| OTS pNFS DS LIF | — | 10.30.3.155 | ONTAP; pNFS advertised (verified 2026-11-24); dedicated export `/nfsrs_pnfs_b` |
| DXN NFSv4.0 | — | 10.131.7.201 | Nightly NFSv4.0 export `/nfsrs_nightly` (10 GiB quota); `/jay_nfs` is a separate historical shared fixture |

The FAS2750 fixture is a new environment; historical `lizy` performance baselines
are not comparable. The two `nfs-rs-small.bin` and `nfs-rs-large.bin` files on
`/nfsrs_v40_test` are persistent test fixtures. The runner's installed
`nfsrs-lab-v40-fault` helper must include the new LIFs before running faults.

Every run must call `prepare-run.sh` with a unique `nightly-*` or `release-*`
identifier and call `cleanup-run.sh` from an `always()` step.

Management traffic uses `10.131.9.0/20`. Test data uses `10.10.1.0/24`.
Credentials are provisioned on the self-hosted runner and must not be committed.

The nightly NetApp fixture uses `/nfsrs_pnfs_a` and `/nfsrs_pnfs_b`, both dedicated
FlexVol exports accessed using NFSv4.1. `run-netapp-v41-e2e.sh` first runs the ordinary
NFSv4.1 compatibility suite against both exports without requiring pNFS path
evidence. `run-pnfs-e2e.sh` then mounts the second export through the `.102`
LIF, performs an 8 MiB+ multi-chunk write through `nfs-rs`, closes/reopens and
checks the full payload, and verifies sparse files. By default it also requires
a new established connection to the `.103` data LIF; a preexisting connection is
not sufficient. Missing or failed connection-observation tools fail closed.

The previous legacy physical cluster did not support pNFS: both `nfs-rs` and Linux
returned `NFS4ERR_LAYOUTUNAVAILABLE` for the same file's LAYOUTGET while ordinary
NFSv4.1 read/write verification succeeded. Release and nightly explicitly set
`LAB_PNFS_REQUIRE_INDEPENDENT_DS=0` for this environment only. This accepts
ordinary NFS integrity, not a pNFS pass. Logs, uploaded evidence, and the job
summary distinguish `NOT_OBSERVED` from `OBSERVED`; nightly reports DS-dependent
fault scenarios as skipped when no independent DS was observed. I/O and checksum
failures remain failures in either mode; unconditional run cleanup is still
required. ONTAP management credentials are not needed by nightly.

The `192.168.9.101:/pnfs_test2` multi-DS test export belongs to a different
physical cluster. Its single-file multi-DS and concurrent READ packet evidence
is supplemental validation, not a replacement for the legacy environment's
accepted performance baselines or an automated physical fault test.

Nightly uses `10.131.7.201:/nfsrs_nightly` with an exact NFSv4.0 client URL. Other workflows retain the historical `/jay_nfs` default.
Nightly fails closed if TCP/2049 is unavailable, then exercises server I/O
limits, writable namespace and metadata semantics, chunked read/write/commit,
and concurrent I/O through one OPEN state. NetApp-specific dual-LIF,
delegation, and fault-injection assumptions are intentionally not applied to
DXN.

`fas2750-storage-check` is an independent NFSv4.0 storage-path diagnostic. It
does not invoke the lab test harness. For each FAS2750 LIF it samples CREATE,
WRITE, COMMIT, READ, and REMOVE, verifies the complete read-back payload, and
prints JSON. Thresholds are explicit so a diagnostic run cannot silently
redefine the accepted release baseline:

```bash
cargo run --release --locked --bin fas2750-storage-check -- \
  --url 'nfs://10.128.61.200/nfsrs_v40_test?version=4.0&noresvport=true&uid=0&gid=0' \
  --url 'nfs://10.128.61.201/nfsrs_v40_test?version=4.0&noresvport=true&uid=0&gid=0' \
  --samples 20 --payload-mib 4 \
  --max-metadata-p95-ms 10 --max-commit-p95-ms 10 \
  --min-write-mib-s 20 --min-read-mib-s 20
```

Exit status `0` means all requested thresholds and integrity checks passed,
`2` means a measurement crossed a threshold, and `1` means the probe itself
failed.

## Cross-environment performance baselines

`tests/benchmarks/baselines/manifest.json` is the authoritative list of every
real storage endpoint and protocol. Each entry owns a distinct baseline file;
sharing a baseline across LIFs, servers, or protocol versions is forbidden.
With accepted baselines committed, the scheduled `Performance baseline
capture` workflow runs at 02:00, 10:00, and 18:00 UTC, records five independent
captures per environment, and uploads the raw JSON and generated report.
Environments marked `executor: ots-dxn-node` in the manifest are acquired via
the DXN executor for capture, release validation, and supplemental measurements.
An OTS baseline that is still collecting samples reports `executor_pending`.
Once accepted, it requires at least four valid measurements from the current
release gate, including when executor credentials are unavailable.
The reduced cadence monitors drift without retaining the temporary
20-minute bootstrap schedule.

Build candidate baselines from downloaded capture artifacts with:

```bash
python3 tests/benchmarks/build-performance-baselines.py \
  --manifest tests/benchmarks/baselines/manifest.json \
  --captures-root captures \
  --output-dir candidate-baselines
```

The release-validation performance gate runs five measurements per environment
and requires at least four valid runs. A missing, under-sampled, or regressed
baseline fails closed. Metadata and mount-control p95 latency use the greater
of the baseline-relative limit and a committed 10 ms absolute floor, avoiding
false regressions from sub-millisecond jitter. Data-path latency and throughput
retain their baseline-relative limits. This cross-environment gate is the sole
release performance acceptance decision. The NetApp NFSv4.0 release matrix
still records its four workload quadrants as liveness and diagnostic evidence,
but does not apply the legacy single-run performance baseline a second time.
To absorb bounded lab jitter, a numeric result outside its hard limit is
accepted with a `warning` only when throughput remains at least 90% of that
limit or latency remains at most 110% of it. Reports preserve the actual value,
hard limit, soft limit, and deviation. Results beyond the soft limit still fail;
sample completeness, data integrity, and capability checks are never softened.
When an environment still fails only numeric limits, the release gate performs
three consecutive supplemental five-run tests for that environment alone. A
passing or warning result in any round becomes the final decision while all
three rounds and the initial failure remain
in JSON, Markdown, and HTML evidence. Non-numeric failures are never retried,
and unaffected environments are not sampled again.
`tests/benchmarks/report/performance-baselines.{json,md,html}` is the generated
machine-readable and human-readable baseline status report. All three formats
include the data-derived baseline analysis summary.

`capability-report.sh` performs read-only discovery of the NFS implementation,
pNFS configuration, installed fault tools, repository-owned lab commands, and
the `ci-runner` sudo allow-list. Nightly uploads its output as an artifact. It
must not change service or network state.

The pNFS runner also creates 16 sparse files with writes at offset 0 and 1 GiB.
This validates per-file high-offset integrity and cleanup, including
LAYOUTCOMMIT/LAYOUTRETURN when layouts are available. It does not prove that
the server supplies or changes layouts or DS endpoints.
Layouts are fetched on range misses and definite rejection, not periodically
at 1 GiB boundaries. `examples/pnfs_large_file.rs` provides the 20 GiB AFX
diagnostic workload; use a unique `release-*` filename, shared lab locks, and
packet evidence to verify actual DS remapping separately from throughput.

`run-e2e.sh` mounts the isolated run directory on both source and destination
over NFSv3 and NFSv4.1. For each endpoint it exercises server discovery,
directory and file creation, chunked write/commit/read, attributes, READDIR,
READDIRPLUS, rename, hard links, symbolic links, removal, and unmount.

`run-kernel-v40-e2e.sh` mounts each Linux knfsd export twice with the kernel
client and exact `vers=4.0`. It verifies independent local-oracle checksums for
small, large, and concurrent files, cross-mount metadata and namespace
visibility, and cross-mount lock exclusion. The audited privileged entry point
is `admin/nfsrs-lab-kernel-v40-mount`; the runner sudo allow-list must expose
only its installed `/usr/local/sbin/nfsrs-lab-kernel-v40-mount` copy.

The Rust integration test is ignored by default and requires both
`NFS_RS_LAB_E2E=1` and a whitespace-separated `NFS_RS_LAB_URLS` value. This
keeps normal CI from accidentally accessing the private lab.

The NFSv4.0 lease fault case uses `nfsrs-lab-v40-fault` on the runner. The
helper accepts only `.200` or `.201`, drops only runner-originated destination
TCP/2049 traffic, owns the fault by run ID, and is restored by both a shell trap
and an unconditional nightly cleanup step. The below-lease case preserves the
generation after reconnect; the above-lease case requires `LostState` and
rejection of the old state token. It never changes ONTAP LIF or SVM state.

The NFSv4.0 callback fault uses the same run-owned helper, but drops only new
inbound TCP connections whose source is the selected `.200` or `.201` LIF. It
arms after OPEN exposes the typed grant/no-grant outcome, verifies ordinary
public-API I/O, and restores with a shell trap before cross-LIF checksum checks.

### Local investigation artifacts

Keep raw probe scripts, RPC/pcap captures, credentials, command transcripts and
machine-local JSON dumps outside the checkout (for example in a private local
evidence directory or `$RUNNER_TEMP`). They are not repository changes or release
acceptance baselines. Commit only reusable tests and deliberately redacted,
reviewed documentation; retain raw investigation data locally for reproduction.


## AFX NFSv4.2 (environment retired)

> **Status 2026-11-24:** the AFX environment (jump `10.128.56.17`, svm2 data
> network `192.168.9.x`) is decommissioned, so `run-afx-v42-e2e.sh` cannot run
> until an AFX replacement is provisioned. The script is retained for manual
> re-activation on a compatible v4.2 fixture. The current pNFS storage is OTS
> (see the OTS executor notes in `common.sh`); OTS is exercised through the
> DXN executor node `10.128.135.141` (data `10.30.3.x`) via jump
> `10.128.134.90`.

Run `run-afx-v42-e2e.sh` on the AFX data-network executor, with a unique
`nightly-*` or `release-*` ID. This profile uses `svm2`'s existing `/pnfs_test2`
export and four LIFs `192.168.9.101`–`.104`. It does not contact the unrelated
Terrasync `.12`/`.13`/`.14` hosts. Credentials remain in the local CICD notes.

Build the Rust lab test binary from the current checkout (a static musl
binary works on the AFX executor's glibc 2.34 host). Build a separate ordinary
Python wheel **without** `python-test-support`, compatible with the executor,
and install it in a dedicated CPython 3.11+ virtual environment. The runner
rejects test-support wheels because their metadata/directory fixtures are
unsuitable for physical validation. Test-support wheels are only for the
local installed-adapter unit suite and must never be published.

```bash
NFS_RS_LAB_TEST_BINARY=/path/to/lab_e2e \
NFS_RS_LAB_PYTHON=/path/to/venv/bin/python \
NFS_RS_LAB_EVIDENCE_DIR=/path/outside/checkout/evidence \
  tests/lab/run-afx-v42-e2e.sh nightly-v42-unique-id
```

The runner holds `/tmp/nfsrs-svm2-issue40.lock`, calls `prepare-run.sh` with
`LAB_PROFILE=afx`, tests exact v4.2 on every LIF, and unconditionally calls
`cleanup-run.sh` for its successfully prepared directory. Preparation fails
on an existing run ID; that failure never authorizes deleting the directory.
Preparation/cleanup use a temporary kernel NFSv4.2 mount as an independent
oracle and only mutate the run's own leaf. `LAB_AFX_DATA`, `LAB_AFX_EXPORT`
and whitespace-separated `LAB_AFX_LIFS` can select a different AFX fixture.

Rust covers file/namespace operations, full read-back integrity, stateful
locks, directory enumeration and negotiated I/O limits. Unsupported ACL
capability is reported explicitly. With `NFS_RS_LAB_PYTHON` supplied, the
runner also executes both installed-wheel Python validators, including sync
and async public APIs, capability errors and repeated payload integrity
checks. Omitting it prints a Python skip. These are functional/capability
checks, not release performance acceptance or proof of physical multi-DS
routing, callback recall, or fault recovery.


The AFX runner also writes `rust-v42-operations.json`, separately recording
COPY, CLONE, SEEK DATA/HOLE, ALLOCATE, DEALLOCATE, READ_PLUS, ACL attributes and
RFC 8276 xattrs on every LIF. Xattr validation includes files and directories,
binary/empty values, CREATE/REPLACE semantics, NOXATTR and listing 49 keys
across the 4096-byte page budget. Unsupported operations are explicit JSON
outcomes, not successful feature checks. The Python validator invokes the new
APIs on sync and async clients and records their optional rejections. No SVM
feature switch is changed by this runner; inspect current configuration and
wire outcomes before claiming positive physical support.

## AFX T15 same-WRITE partial failure (retired)

The AFX environment (jump `10.128.56.17`, svm2 data network `192.168.9.x`) was
decommissioned on 2026-11-24. `run-afx-t15-e2e.sh` was removed from the
repository and its nightly workflow steps were deleted. The T15 nightly
mapping is now recorded as
`blocked-capability:ots-independent-ds-partial-failure-executor-pending` in
`tests/nfs41-reliability-coverage.json`; the in-tree controller contracts
(`afx_t15.py`, `afx_t15_wire.py`, `test_afx_t15.py`) are retained as CI unit
coverage. The current pNFS storage is OTS, which is exercised through the
DXN executor node (`10.128.135.141` via jump `10.128.134.90`, both hops with
the workflow-provisioned `LAB_OTS_SSH_KEY`); an OTS fault-injection helper
for the independent-DS partial-failure scenario is the follow-up that
re-enables physical T15 coverage.
