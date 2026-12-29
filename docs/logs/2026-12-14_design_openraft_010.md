# openraft 0.9 → 0.10 — design

Process: `nlnr/docs/iaic.md`. Decisions D1–D12 are in `2026-12-14_log_openraft_010.md`; this
document is the spec. Status: **draft, awaiting sign-off** (no code written).
Branch `ccr-cdaf8373-wlk2al-openraft-010`, base `b3dd6e1` (kompakt#34).

Reading order: §1 is the whole idea. §2–§3 state where we start and what binds us. §4 draws the
boundaries. §5 (storage) and §6 (network) carry the substance. §7–§8 are the facade and the
mechanical sweep. §9–§13 cover complexity, edge cases, alternatives, tests, operations. §14 is the
implementation order.

---

## 1. The idea

kompakt's raft stack is one engine (openraft) behind one facade crate (`raft-kit`), one store
below it and one transport in front of it. openraft 0.10 cuts the store contract in two (log /
state machine), turns "return a response list" into "send a response through a responder after the
effects are durable", and replaces chunked snapshot streaming with one `full_snapshot` call. We
follow that contract exactly. We do **not** wrap the 0.9 shapes (D1: nothing to keep, no
`openraft-legacy`, no `Adaptor`).

```text
  RaftNode<SM>  (zslg-raft-node)               ── what the rest of kompakt talks to
        │
  Raft<TypeConfig, SM>   (openraft 0.10)
        ├── log side      RaftLogStorage + RaftLogReader ┐  ONE handle: RocksRaftStorage (D2)
        ├── state side    RaftStateMachine + SnapshotBuilder ┘  one RocksDB, two column families
        └── network       RaftNetworkV2   (zslg-raft-rpc)
                              └ RaftTransport ── wire frames ── client / server / router / fake
```

What survives unchanged is the interesting part: the **fence** (a stale or illegal write applies as
a *value*, never as an `Err`), the **atomic meta batch** (`last_applied` + membership + snapshot in
one write, then fsync), our **own replay at open**, and the **refusal to answer an empty read** for
a purged range. The port moves these onto the new traits; it does not redesign them.

### 1.1 Goals, non-goals, success criteria

Goals: workspace on `openraft 0.10.2` with the idiomatic 0.10 traits; all 0.9 behaviours above
preserved; every piece of code the port makes dead is deleted (D7); more tests than before — the
upstream storage suites plus fault tests (D10).

Non-goals: new openraft features (pre-vote, leadership transfer, `ReadPolicy`, streaming append —
all stay at trait defaults, D7); any compatibility with 0.9 state or 0.9 peers (D1, D11); a second
storage driver (D9); a change to fence rules or the replicated-state model; the nlnr pin bump
(separate follow-up PR).

Success: `cargo clippy --workspace --all-targets` and the workspace tests are green, including
`Suite`, `ApplicationSuite`, the cluster tests and the fault tests of §12; no reference to a removed
0.9 type remains; Dependabot's openraft 0.10 bump merges green; `…_post_openraft_010.md` written.

---

## 2. Current state

Only `raft-kit` depends on `openraft` (workspace requirement `0.9`, feature `serde`); everything
else imports through it. Eleven files in five crates name a removed type.

```text
  raft-kit                 re-exports engine types, incl. RaftStorage, RaftNetwork, StorageError…
  zslg-raft-types          TypeConfig (declare_raft_types!), FencedStateWrite, NodeInfo(Option<PeerAddr>)
  zslg-raft-storage        RocksRaftStorage: one v1 RaftStorage; split into v2 halves by Adaptor
  zslg-raft-rpc            Network: v1 RaftNetwork (append_entries / install_snapshot / vote)
  zslg-raft / -net-*       RaftTransport + wire frames carry v1 request/response shapes
  zslg-raft-node/-setup    RaftNode wraps Raft<TypeConfig>; setup wires Raft::new
```

`RocksRaftStorage` keeps the replicated raft state in memory (`RaftStateHandle`), persists only
`last_applied`/membership per apply, and persists the state itself only inside the snapshot blob
(postcard `SnapshotPayload`, a few KB of cluster metadata). `open()` rebuilds the state by
replaying the log slice after the blob. Release builds use `panic = "abort"`, which is why a wrong
answer from the log reader used to be a whole-node crash.

---

## 3. Constraints and assumptions

- **No compatibility (D1, D11).** State is reset, formats change in place, no 0.9 test, no marker.
- **Layering (crate-split design).** Implementation crates are siblings with no edges between them;
  only assemblies (`zslg-raft-setup`) depend on several. This is what forces D12.
- **0.10 contract we rely on, verified in the 0.10.2 source:**
  - `apply()` responds only after effects are durable *and* published to readers.
  - `applied_state()` must match the durable state after recovery; startup installs the current
    snapshot only if it is *ahead* of `applied_state()`.
  - `limited_get_log_entries` must not return empty for a non-empty range; an empty answer is a
    10 ms-sleep heartbeat that never reaches a snapshot, an `Err` ends the replication session.
  - Startup checks: `last_applied >= last_purged`; a hole (`last_log_id < last_applied`) is cleaned
    by purging to `last_applied` and rebuilding the snapshot via `try_create_snapshot_builder(true)`.
  - `save_committed` is optional when `applied_state()` is truthful.
- **Toolchain:** 0.10 needs Rust 1.88+ and edition 2024; confirmed against the workspace in step 1
  of §14 (CI already tracks latest stable).

---

## 4. Architecture and component boundaries

### 4.1 One handle, four traits (D2)

`RocksRaftStorage` stays one cheap-to-clone handle over `Arc<Mutex<Inner>>` and the shared
`Arc<Storage>`. It implements `RaftLogStorage`, `RaftLogReader`, `RaftStateMachine` and
`RaftSnapshotBuilder`. Source files split by concern, not by type:

```text
  store.rs            handle, Inner, open() + replay, SnapshotPayload
  store/log_storage.rs    RaftLogStorage       (was raft_storage.rs, log half)
  store/log_reader.rs     RaftLogReader        (try_get / limited_get / read_vote)
  store/state_machine.rs  RaftStateMachine     (was raft_storage.rs, apply + snapshot half)
  store/snapshot_builder.rs RaftSnapshotBuilder
  store/fence.rs      evaluate_fence, apply_normal_fenced   (unchanged)
  store/{keys,meta,log_scan}.rs                              (keys: two slots deleted)
```

Why one DB, not upstream's two: purge is guarded by `last_applied`, and the atomic meta batch spans
both halves. Two stores would reopen the cross-store consistency gap openraft's startup checks probe.

### 4.2 Dependency direction (D12)

```text
  zslg-raft-types ── TypeConfig, NodeInfo, FencedStateWrite
  zslg-raft (ports) ─ RaftTransport, RaftConsensus, RaftMetricsSource
        ▲                 ▲                    ▲
  zslg-raft-node     zslg-raft-storage    zslg-raft-rpc     ← siblings, no edges
  RaftNode<SM>       RocksRaftStorage     Network (V2)
        ▲                 ▲                    ▲
        └────────── zslg-raft-setup (assembly) ┘
                    pub type Raft     = raft_kit::Raft<TypeConfig, RocksRaftStorage>
                    pub type RaftNode = zslg_raft_node::RaftNode<RocksRaftStorage>
```

`RaftNode<SM>` is generic only so that the node crate does not have to name the storage crate. No
caller sees the parameter: they import the assembly's alias. There is no second driver and no
`dyn` (D9, D12).

---

## 5. Storage (`zslg-raft-storage`)

### 5.1 Trait map

```text
  0.9 RaftStorage / RaftLogReader (v1)        0.10 home
  ─────────────────────────────────────────────────────────────────────────
  save_vote                                    RaftLogStorage::save_vote
  read_vote                                    RaftLogReader::read_vote
  save_committed / read_committed              deleted (D6): trait defaults
  get_log_state, get_log_reader                RaftLogStorage
  append_to_log(&[Entry])                      RaftLogStorage::append(entries, IOFlushed)
  delete_conflict_logs_since(LogId)            RaftLogStorage::truncate_after(Option<LogId>)
  purge_logs_upto(LogId)                       RaftLogStorage::purge(LogId)
  try_get / limited_get_log_entries            RaftLogReader (same names)
  last_applied_state                           RaftStateMachine::applied_state
  apply_to_state_machine(&[Entry]) -> Vec<R>   RaftStateMachine::apply(stream of (Entry, Responder))
  get_snapshot_builder                         try_create_snapshot_builder(force) (+ required get_…)
  begin_receiving_snapshot                     deleted (full snapshot arrives whole)
  install_snapshot(meta, Box<Cursor<Vec<u8>>>) RaftStateMachine::install_snapshot(meta, Vec<u8>)
  get_current_snapshot                         RaftStateMachine::get_current_snapshot
  every StorageError<NodeId> / StorageIOError  std::io::Error
```

### 5.2 On-disk layout (D11)

Column families `RAFT_LOG_CF` and `RAFT_META_CF` and the log key format are unchanged. Meta slots:

```text
  byte  slot            status
  0     Vote            kept
  1     Committed       deleted, byte reserved
  2     LastApplied     kept
  3     LastPurged      kept
  4     LastMembership  kept
  5     SnapshotIndex   deleted, byte reserved (only fed the snapshot_id 0.10 drops)
  6     SnapshotBlob    kept
```

Value encodings (`Entry`, `Vote`, `LogId`, membership) change with the 0.10 types; nothing reads
old bytes. `has_durable_state()` stays (vote or log entry present) for the bootstrap decision.

### 5.3 Log side

`append(entries, callback)` runs today's blocking write + fsync inside `spawn_blocking` and calls
`callback.io_completed(Ok(()))` before returning. The trait allows "before or after return"; this
keeps the code in its current shape with no background flusher, at the ≤100 writes/s target.
`truncate_after(last)` deletes entries with index `> last.index` (`None` deletes the whole log);
note the off-by-one against 0.9's "since" semantics. `purge(id)` is one batch that deletes the
prefix and writes `LastPurged`, as today. `save_vote` is write + fsync.

The reader keeps both read paths. `try_get_log_entries` answers empty for a wholly purged range
(counted by `raft_log_read_empty_range`). `limited_get_log_entries` refuses a wholly-purged
non-empty range with an `io::Error` (D6): in 0.10 an empty answer is a livelock and an `Err` ends
that replication session, which re-plans against the new purge floor. `entries_stream` and
`get_key_log_ids` use openraft's defaults.

```text
  leader plans [a,b) ─▶ purge lands ─▶ limited_get_log_entries([a,b))
        empty  ─▶ heartbeat every 10 ms, never snapshots          (livelock; rejected)
        Err    ─▶ session closes ─▶ re-plan vs new purge floor ─▶ snapshot  (proved by test, §12)
```

The old comment "openraft re-syncs from a snapshot" is not carried over until that test passes.

### 5.4 State side: one `apply` call (D5)

`apply(stream)` drains the whole `(entry, responder)` stream into a `Vec`, then runs today's single
blocking section, then publishes, then responds.

```text
  drain stream ─▶ [spawn_blocking, under Inner lock]
                    for each entry:  Blank→Applied | Membership→remember | Normal→evaluate_fence
                    stage accepted (state, generation) pairs
                    ONE meta batch: LastApplied (+ LastMembership) ─▶ fsync fence
               ─▶ raft_state.apply_replicated(staged…)     (readers now see the entries)
               ─▶ responder.send(response) for every entry
  any failure after the batch:  return io::Error (fatal), responders dropped unsent
```

A fenced rejection (`RejectedStaleGeneration`, `RejectedInvalidState`) is a *successful* apply: its
responder receives the rejection value. Only I/O failure and post-durable publish failure
(`StateRegression`) are `Err`. After such a fatal error, restart replays through the fence (§5.5) so
memory matches disk; clients see an error or timeout and retry. Invariant for tests: after a write
is acknowledged, a read on that node already sees it.

### 5.5 Open and replay (D4)

`open()` is unchanged in shape and runs before `Raft::new`: load the snapshot blob into
`RaftStateHandle`, then replay log entries `blob.last_applied+1 ..= last_applied` through
`apply_normal_fenced`, the same function the live path uses. `applied_state()` returns the persisted
`last_applied` and membership, which are therefore ≥ the snapshot. Consequence: openraft's
`restore_from_snapshot` (installs the snapshot only if it is ahead) never fires in normal restarts,
and nothing is "re-applied" by openraft (`committed` is not persisted, so it starts at
`last_applied`). The state is complete before the node exists: no readiness window, no gate.

### 5.6 Snapshots (D3)

`SnapshotData = Vec<u8>` on `RaftStateMachine`, `RaftSnapshotBuilder` and the network. The blob is
the postcard `SnapshotPayload { last_applied, last_membership, apply, generation }`.

- `build_snapshot` clones the payload under the `Inner` lock (consistent with `last_applied`) and
  returns `Snapshot { meta: { last_log_id, last_membership }, snapshot: bytes }`. 0.10 `SnapshotMeta`
  has no `snapshot_id`, so the `snapshot_index` counter and its slot are gone.
- `try_create_snapshot_builder(force)` always returns `Some` (we can always build); the required
  deprecated `get_snapshot_builder` returns the same handle.
- `install_snapshot(meta, bytes)` decodes, writes `LastApplied` + `LastMembership` + `SnapshotBlob`
  in one batch, fsyncs, then replaces the in-memory state.
- `get_current_snapshot` returns the stored blob. A corrupt blob at `open()` stays fatal ("wipe
  state and rejoin"), now without `snapshot_id` in the message.

### 5.7 Errors

All trait methods return `std::io::Error` (`io::Error::other(...)` around our `Error`). The
`storage_io_read` / `storage_io_write` helpers and `StorageIOError` imports are deleted. The fence
still never returns `Err` for a rejected value: an `Err` from `apply` is fatal to the node.

---

## 6. Network (`zslg-raft-rpc` and the stack below it, D7)

### 6.1 Mirror V2 in every layer

```text
  Network: RaftNetworkV2          append_entries(req)        -> AppendResult
   (zslg-raft-rpc)                vote(req)                  -> VoteResponse
                                  full_snapshot(vote, snap, cancel) -> SnapshotResponse
                                  pre_vote / transfer_leader / stream_append: trait defaults
  RaftTransport (zslg-raft)       append_entries · vote · full_snapshot   (same three)
  RpcRaftRequest/Frame (net-wire) AppendEntries · Vote · FullSnapshot{vote, meta, data}
  server handlers (net-server)    raft.append_entries / .vote / .install_full_snapshot
  router, client, fakes           follow the trait
```

The transport keeps its two-level result shape: outer error = transport failure (→
`RPCError::Unreachable`), inner error = remote raft error (→ `RemoteError`). `AppendResult` is
carried verbatim as a serde value. The chunked `InstallSnapshotRequest/Response/Error` and the
one-chunk-offset-0 pattern are deleted everywhere, not translated.

### 6.2 Full snapshot

`full_snapshot` sends the whole `Snapshot { meta, Vec<u8> }` as one `FullSnapshot` frame, bounded by
the existing 8 MiB `MAX_FRAME_LEN` (rejected before any allocation on read). The `cancel` future is
raced against the send; on cancel the call returns the streaming error openraft expects. The server
side hands the decoded snapshot to `Raft::install_full_snapshot(vote, snapshot)`. `pre_vote`
grants and `transfer_leader` reports unreachable by default, which is today's behaviour.

---

## 7. Types and facade

### 7.1 `raft-kit`

Still the only crate naming `openraft`. Re-exports drop `RaftStorage`, `RaftNetwork`,
`StorageError`, `StorageIOError`, `Adaptor`, and the chunked snapshot request/response/error types;
they gain `RaftLogStorage`, `RaftStateMachine`, `RaftNetworkV2`, `IOFlushed`, `EntryResponder`,
`AppendResult`, `SnapshotResponse`, `WatchReceiver` and the moved paths (`RaftLogId` from
`openraft::log_id`, leader-id types from their new modules). Its header comment keeps saying that an
engine upgrade touches this crate and the adapters implementing its traits.

### 7.2 `TypeConfig` (D8)

`SnapshotData` leaves `declare_raft_types!`. `FencedStateWrite` gains a compact `Display` (expected
generation + short state summary, never the manifest). `NodeInfo(Option<PeerAddr>)` becomes
`NodeInfo(PeerAddr)`: the `Option`, `Default`, the `Deref` `expect` and its lint allow go; the one
constructor site is in `zslg-raft-fake`. New parameters (term, leader id, vote, entry, responder,
batch) stay at defaults; the default `leader_id_adv` equals the 0.9 default. Under the existing
`testing` feature only, `NodeInfo: Default` (placeholder address) and `From<u64> for NodeId` exist
so the upstream `Suite` compiles (D10).

### 7.3 `RaftNode<SM>` and metrics (D12, D9)

`RaftNode<SM>` wraps `raft_kit::Raft<TypeConfig, SM>` with `SM: RaftStateMachine<TypeConfig,
SnapshotData = Vec<u8>>`; `zslg-raft-setup` re-exports the concrete alias. `Raft::metrics()` returns
openraft's `WatchReceiver` (the tokio receiver inside is private), so `RaftMetricsSource::metrics`
returns that type and all consumers change `.borrow()` to `.borrow_watched()` and keep `.changed()`.
No pump task re-wraps it as a tokio channel. `Config` is built with `..Default::default()`.

---

## 8. Call-site sweep

Mechanical, no decisions left. Crates and what changes:

| crate | change |
|---|---|
| `raft-kit` | dependency `0.10`, re-export list (§7.1) |
| `zslg-raft-types` | `TypeConfig`, `NodeInfo`, `Display`, drop `Raft` alias |
| `zslg-raft-storage` | §5; `testing.rs` builds `Raft<TypeConfig, RocksRaftStorage>` directly |
| `zslg-raft` | `RaftTransport`, `RaftConsensus`, `RaftMetricsSource` signatures |
| `zslg-net-wire` | `FullSnapshot` frame replaces `InstallSnapshot` |
| `zslg-net-client`, `-server`, `-router`, `-fake` | follow the transport trait |
| `zslg-raft-rpc` | `Network: RaftNetworkV2`; `peer_registration` metrics switch |
| `zslg-raft-node` | `RaftNode<SM>`; `change_membership`, `add_learner`, metrics reads |
| `zslg-raft-state`, `-startup` | metrics switch (`borrow_watched`) |
| `zslg-raft-setup` | aliases, `Raft::new(log_store, sm)` with the one handle cloned |
| `zslg-raft-fake`, `zslg-leader` tests | `NodeInfo(PeerAddr)`, `RaftNode` alias, metrics |
| `docs/crate_inventory.md` | regenerate if a dependency edge changed |

---

## 9. Complexity

Essential: the fence + atomic batch + own replay interplay (D4/D5), and the purged-range race (D6).
These are concentrated in `state_machine.rs`, `open()` and `limited_get_log_entries`, each with a
header comment stating the rule.

Accidental we accept: a drain-into-`Vec` per `apply` call (one allocation, bounded by openraft's
batch size); `RaftNode<SM>` generic parameter inside one crate. Accidental we remove: the `Adaptor`
and its `RwLock`, `Cursor` plumbing, the chunk protocol, `Option<PeerAddr>`, two meta slots, the
`StorageError` conversion helpers.

---

## 10. Edge cases

- **Crash after the meta batch, before publish.** Restart replays the slice through the fence;
  state equals the live result (test D4).
- **Hole after crash** (`last_log_id < last_applied` because the log tail was unsynced): openraft
  purges to `last_applied` and rebuilds the snapshot with `try_create_snapshot_builder(true)`;
  our builder must return `Some` under `force`.
- **Fatal after durable write:** `io::Error`, responders dropped; clients retry.
- **Batch of several membership entries / several accepted writes:** validated step by step against
  the previous entry's state, as today (`next_replica`, `next_cutoff`).
- **Empty `apply` stream:** no batch, no fsync, `Ok(())`.
- **`truncate_after(None)`:** deletes the whole log; interplay with the purge floor is covered by
  `Suite`.
- **Snapshot over 8 MiB or corrupt bytes:** rejected at the frame (before allocation) or at decode;
  never reaches storage.
- **`spawn_blocking` panic:** mapped to `io::Error` as today; release `panic = "abort"` still
  applies to real panics.
- **Concurrent build and apply:** both take the `Inner` lock; a snapshot is always consistent with
  one `last_applied`.

---

## 11. Alternatives considered

| decision | rejected | why |
|---|---|---|
| D1 no compat | `openraft-legacy` v1 network, 0.9 reader | user: blank state, "proper 0.10.x as intended" |
| D2 one handle | upstream two-store split | atomic batch and purge guard span both halves |
| D3 `Vec<u8>` blob | RocksDB checkpoint directories | cleanup/swap/recovery cost for a few KB |
| D4 own replay | openraft transient replay via `save_committed` | readiness window, silent-loss failure mode, more contract coupling |
| D5 drain-then-batch | per-entry apply | one fsync per entry; partial durable prefix on error |
| D6 refusal as `Err` | empty answer; retention constant | livelock; moves the race |
| D7 V2 end to end | keep v1 transport, translate at the top | fake chunk protocol in the middle |
| D8 `NodeInfo(PeerAddr)` | keep `Option` for `Default` | nobody needs it outside tests |
| D9/D12 `RaftNode<SM>` + assembly alias | node → storage edge; alias crate; `Arc<dyn …>` | layering; same edge; trait is not dyn-compatible |
| D11 no marker | per-value version byte | audience of zero; if ever needed, per column family |

---

## 12. Testing strategy (D10 and what follows)

- **Upstream suites in `zslg-raft-storage`:** `Suite::test_all` and `ApplicationSuite::test_all`
  through a `StoreBuilder` over a tempdir RocksDB. If `Suite` needs more bounds than the two
  test-only shims, stop and ask before adding more.
- **Our own storage tests, ported:** the ~40 existing tests keep their intent. The test
  `purged_range_read_returns_empty_which_openraft_unwraps` is rewritten to the 0.10 contract.
- **D4:** reopen + replay yields the same state as the live run (`reopen_replays_fence_verdicts_…`
  extended); an `applied_state()` ≥ snapshot assertion.
- **D5:** an acknowledged write is visible to a read on that node; fault test: failure injected
  after the durable batch ⇒ `io::Error`, no response sent, restart converges.
- **D6:** purge past a lagging follower mid-replication ⇒ snapshot catch-up, no abort, no stuck
  loop. If it fails, D6 is reopened before more code is written.
- **D3:** snapshot over `MAX_FRAME_LEN` fails cleanly at the wire; corrupt blob fails at `open()`.
- **D7:** wire round-trip tests for `FullSnapshot`; V2 cluster tests (`cluster_tcp_test`,
  `partition`, `replicated_state`, leader churn, eviction, snapshot lifecycle) on the new stack.
- **Workbench:** a single-node and a three-node in-process cluster from `zslg-raft-setup` tests is
  the end-to-end harness used while implementing; it is kept as a regular test afterwards.

---

## 13. Operational concerns

- **Wipe on upgrade (D11).** The post doc and the PR description state: wipe the data directory
  (raft meta + log families) before running this version. No marker, no migration.
- **Metrics.** `raft_apply_probe`, `raft_install_snapshot_probe`, `raft_applied_log_index`,
  `raft_log_read_empty_range` keep their names; the snapshot-id based log fields disappear.
- **Logging.** The purged-range warning keeps its text minus the unproven snapshot claim.
- **Rollout.** One PR from this branch, commits following §14, raised only after the work is done.
  Dependabot's grouped PR then carries the same openraft bump and goes green. The nlnr kompakt pin
  bump (jiff / metrics 0.25 follow-up) is a separate PR after this one lands.

---

## 14. Implementation order

Commit-level green means `cargo check -p <crate>` at each crate checkpoint; the workspace is red
between steps 1 and 7 because the types move first (accepted: the ripple is the work).

1. **Deps and facade.** Bump `openraft` to 0.10 (check Rust/edition), `raft-kit` re-exports,
   `zslg-raft-types` (§7.2, with the `testing`-only shims).
2. **Storage, log side.** `keys.rs` slot cleanup, `RaftLogStorage`, `RaftLogReader`; `Suite` log
   tests green. *Checkpoint: crate compiles for the log half.*
3. **Storage, state side.** `RaftStateMachine`, snapshot builder, `open()` replay,
   `applied_state`; `ApplicationSuite`, ported fence/reopen tests, D4/D5 tests green.
   *Checkpoint: `cargo test -p zslg-raft-storage` fully green — the first thin slice.*
4. **Ports and wire.** `zslg-raft` transport/consensus/metrics traits, `zslg-net-wire` frame,
   client/server/router/fake; wire round-trip and frame-cap tests.
5. **Network and node.** `zslg-raft-rpc` V2, `RaftNode<SM>`, `zslg-raft-setup` aliases + wiring,
   metrics switch in `-state`/`-startup`/`-rpc`. *Checkpoint: workspace builds.*
6. **Clusters.** Single-node then three-node in-process cluster; the existing cluster, partition,
   churn, eviction and snapshot-lifecycle tests; then the D6 purge-race test and the D5 post-durable
   fault test.
7. **Sweep and docs.** Delete leftovers (grep for removed types), `docs/crate_inventory.md`,
   comment headers per the style guide, `…_post_openraft_010.md`.
