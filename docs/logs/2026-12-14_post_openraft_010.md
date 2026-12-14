# Post: openraft 0.9 → 0.10

Implementation of `2026-12-14_design_openraft_010.md` (decisions D1–D12 in the log). Branch
`ccr-cdaf8373-wlk2al-openraft-010`. The workspace builds, `cargo test --workspace --all-features`
passes, clippy and fmt are clean.

## What changed, section by section

| Design § | Result |
|---|---|
| Storage (D2, D4, D5, D6, D11) | `RocksRaftStorage` is one cheap-to-clone handle implementing `RaftLogStorage`, `RaftLogReader`, `RaftStateMachine` and `RaftSnapshotBuilder` over one `Arc<Storage>`. `open()` replays before `Raft::new`; `apply` drains the stream, then does one blocking section (fence each entry, one meta batch, fsync), publishes, then fires the responders. The `Adaptor`, `into_adaptor` and the dead meta slots (`Committed`, `SnapshotIndex`) are gone. |
| Snapshots (D3) | `SnapshotData = Vec<u8>` (postcard payload of cluster metadata only), one `FullSnapshot` frame, bounded by the existing 8 MiB frame cap. |
| Ports and wire (D7) | `RaftTransport`/`RaftConsensus` mirror `RaftNetworkV2`: `append_entries`, `vote`, `full_snapshot`. The chunked `InstallSnapshot*` types are deleted everywhere. |
| Network (D7) | `Network: RaftNetworkV2`; `cancel` is raced against the send. |
| Types (D8) | `NodeInfo(PeerAddr)` (no `Option`), compact `Display` for `FencedStateWrite`, `SnapshotData` out of `declare_raft_types!`. |
| Layering (D12) | `RaftNode<SM>` and `MemFabric<SM>` are generic over `NodeStateMachine` (a blanket trait in `zslg-raft`); `zslg-raft-setup` owns `Raft` and `RaftNode` aliases over `RocksRaftStorage`. |
| Tests (D10) | openraft's own `Suite::test_all` and `ApplicationSuite::test_all` run against the store, plus 42 storage tests in total. |

## Deviations from the design

- **`AppendResult` is not carried "verbatim as a serde value"** (§6.1 said so). `AppendError` is
  deliberately not serde in 0.10, so the wire carries `StreamAppendError` and converts at the
  edges (`append_result_to_wire` / `_from_wire`). That drops the leader's conflict hint; the leader
  falls back to its ordinary probing. Pinned by a test.
- **Remote raft errors map to `RPCError::Unreachable`**, not to a "remote error" variant: V2's
  `RPCError` has none (§6.1 assumed `RemoteError`).
- **`NodeStateMachine` lives in `zslg-raft`**, not in each implementation crate, so the node and the
  fake share one definition. The ports crate also forwards the `testing` feature of the two types
  crates, because the layering check forbids the storage crate depending on a types crate
  directly.
- **`MemFabric`/`MemRouter`/`MemNetwork` became generic** over the state machine (not in the design).

## Surprises

1. **A latent bug in `install_snapshot`, present in 0.9 too.** It wrote the snapshot's
   `last_applied` (an `Option<LogId>`) into the slot that `applied_state()` reads as a bare
   `LogId`; after a restart the store failed with "codec error: read raft meta". Nothing in the old
   suite exercised it. Upstream's `Suite` found it immediately. Fixed (write the bare id, or delete
   the slot for `None`); `installed_snapshot_sets_applied_state_across_reopen` fails without the
   fix.
2. **A removed leader no longer steps down by itself the old way.** openraft 0.10 steps a removed
   leader down through a watcher: after `removed_leader_step_down` (150 ms) it transfers leadership
   and then reverts to learner, and the delay **restarts on every new removing membership entry**.
   Our self-eviction job retried `remove_member` every poll tick (100 ms in the test), and 0.10
   appends a fresh entry for every `change_membership`, even an identical one. The leader never
   stepped down and `decommission::unwanted_leader_evicts_itself` failed after 60 s. Fix: the job
   does nothing once this node is no longer in the voter set. (`transfer_leader` on the network
   stays at its "unreachable" default; the learner fallback is what ends the leadership.)
3. **`Raft::trigger().elect()` takes a pre-vote flag**; pre-vote is off by default, so the tests
   pass `false`.
4. **`LogId`, `Vote` and the leader id are `Copy`**; our clippy policy (`clone_on_copy = deny`)
   caught a handful of `.clone()` calls.
5. Disk: a full workspace build and test cycle exhausted the container's disk once (link failure,
   not a code problem). Clearing build caches fixed it.

## D6 — what is and is not proven

The wholly-purged-range refusal in `limited_get_log_entries` stays (an empty answer would loop at
the heartbeat rate). **Proven:** `follower_behind_the_purged_log_is_caught_up_by_snapshot` cuts a
follower off, drives 40 writes with a snapshot every 5 entries and the log purged up to the
snapshot, heals, and the follower converges through a snapshot with ordinary replication resuming
afterwards; the refusal itself is covered at storage level. **Not proven:** the *race* — the leader
asking for entries that a concurrent purge just removed. It cannot be triggered deterministically
from outside openraft. The claim "the refusal ends in recovery via snapshot" is therefore not in any
comment; the `raft_log_read_empty_range_total` metric help now says only what is known (a read
below the purge floor was refused). If that counter ever moves in production, that is the signal to
investigate.

## Code review notes

- `store/state_machine.rs::apply` is the delicate part: the durable write happens before the
  responders fire, and a failure after it returns an `io::Error` (fatal) with the responders
  dropped. A post-durable-failure fault test (D5) was **not written**: it needs a failpoint in the
  RocksDB layer that does not exist.
- The wire loses the append conflict hint; if replication recovery after conflicts ever looks slow,
  carry the hint (its serde form is simple: a list of log ids).
- `zslg-cluster-tests` comments still cite openraft 0.9.24 timing couplings; they are marked "not
  re-measured on 0.10" but not re-measured.

## Operations

There is **no on-disk migration** (D11). Existing raft data directories (the `raft_log` and
`raft_meta` column families written by the 0.9 build) must be **wiped**. Meta slot bytes that still
exist keep their meaning (0 Vote, 2 LastApplied, 3 LastPurged, 4 LastMembership, 6 SnapshotBlob;
1 and 5 are reserved), but the log entry encoding is not guaranteed to match. A version marker, if
ever needed, belongs at column-family level.

## Next steps

- nlnr PR to bump the kompakt pin, with `metrics`/exporter 0.25 and the `metrics` ignore removed
  from nlnr's dependabot config.
- Decide whether to enable pre-vote (`enable_pre_vote`) now that the network layer could carry it.
- Re-measure the `heartbeat_interval` / RPC deadline coupling that `zslg-cluster-tests` documents.
