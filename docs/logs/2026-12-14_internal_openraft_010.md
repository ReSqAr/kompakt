# Internal model: openraft 0.10

My working model, for the user to check and correct. Updated as we go.

## What I think the problem is

```
today (0.9)                                  0.10
─────────────────────────────────────────    ─────────────────────────────────────────
RocksRaftStorage: RaftStorage (one trait:    RaftLogStorage + RaftLogReader   (log, vote, committed)
  log + vote + apply + snapshots) via        RaftStateMachine + RaftSnapshotBuilder (apply, snapshots)
  the Adaptor split                          — the Adaptor and RaftStorage are gone
zslg-raft-rpc: RaftNetwork (v1)              RaftNetworkV2, or openraft-legacy Adapter around v1
types: LogId<NodeId>, Vote<NodeId>, …        LogId<CLID>, Vote<LID>, no Default impls
Raft<C>                                      Raft<C, SM>
```

Touched crates (by grep): `raft-kit` (facade), `zslg-raft-storage` (~2.5k lines, the heavy one),
`zslg-raft-rpc` (~200), `zslg-raft-setup`, `zslg-raft-fake`, plus callers of `Raft<…>`
(`zslg-raft-node`, `zslg-raft-types`, `zslg-consensus-types`). The net stack (`zslg-net-*`) carries
the RPC types over the wire.

Things in the current code that the migration must not lose:
- apply is a *value-rejecting fence*: an illegal committed entry is skipped, never an `Err`
  (an `Err` bricks every node's restart). Multi-slot meta writes are one atomic batch.
- `limited_get_log_entries` refuses a wholly-purged range so openraft falls back to a snapshot
  (0.9 would otherwise panic; release profile is `panic = "abort"`). 0.10 changed the log reader API.

## Question queue (highest leverage first) with my expected answers

| # | Question | Expected answer |
|---|---|---|
| 1 | Must 0.10 binaries read 0.9 data or talk to 0.9 nodes? | **Settled (D1): no.** |
| 2 | Network: port to `RaftNetworkV2` or wrap v1 in `openraft-legacy`? | **Settled by D1: port.** Open detail: snapshot transfer size |
| 3 | Storage shape: one struct implementing both traits, or split log / state machine? | **Settled (D2): one handle.** |
| 4 | Snapshot data: keep the in-memory postcard blob, or move to file/checkpoint? | **Settled (D3): `Vec<u8>` blob.** Fact found: payload is cluster metadata only (membership + `Vec<SnapshotMetadata>` of 5 small fields), no bulk data |
| 5a | **New (found):** the state machine is *transient*. `ReplicatedRaftState` is persisted only in the snapshot blob; `open()` replays log entries `blob.last_applied+1..=last_applied` itself. 0.10 offers openraft-driven replay via `save_committed` + `applied_state`. Who replays? | **Settled (D4): own replay in `open()`.** |
| 5 | Does the apply fence change with responder-after-durable? | **Settled (D5).** |
| 6 | New features (pre-vote, leadership transfer, ReadPolicy): adopt now? | **Settled (D7): adopt nothing.** (ReadPolicy unused: no `ensure_linearizable` callers) |
| 7 | One PR or stacked? | One PR, commits follow the design hierarchy (written into design §13/§14; not asked) |


## Status (after D12)

Interview complete enough to write the design: `2026-12-14_design_openraft_010.md` (draft, awaiting
sign-off). Not asked, decided by me and flagged for review in the design: PR shape (§13), the
`append` shape (callback before return, §5.3), source-file split (§4.1), `Display` of
`FencedStateWrite` (§7.2). Expected reaction: sign-off with comments on §5.3 and §14 ordering.
