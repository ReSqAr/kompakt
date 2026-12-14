//! openraft's own storage test suites, run against [`RocksRaftStorage`].
//!
//! `Suite` is the upstream contract for the log and state-machine halves
//! (including the startup-consistency scenarios of `StorageHelper`);
//! `ApplicationSuite` applies one workload grouped three ways and checks the
//! responses that travel through real responders — the only place the fence's
//! rejection *values* are observed end to end.

use super::tests::{fenced_entry, leader, malformed_manifest_entry, nid};
use super::*;
use raft_kit::StorageError;
use raft_kit::alias;
use raft_kit::testing::log::{ApplicationStoreBuilder, ApplicationSuite, StoreBuilder, Suite};
use raft_kit::type_config::TypeConfigExt as _;
use zslg_consensus::RaftStateError;
use zslg_consensus::validate_replicated_state;
use zslg_raft::{FencedStateWrite, RaftResponse};
use zslg_time::Hlc;
// SUPER

/// Opens a fresh store in its own tempdir; the dir is the guard that keeps it
/// alive for the test.
struct TempStore {
    state: RaftStateHandle,
}

impl TempStore {
    fn new() -> Self {
        Self {
            state: RaftStateHandle::new(),
        }
    }
}

impl StoreBuilder<TypeConfig, RocksRaftStorage, RocksRaftStorage, tempfile::TempDir> for TempStore {
    async fn build(
        &self,
    ) -> Result<(tempfile::TempDir, RocksRaftStorage, RocksRaftStorage), StorageError<TypeConfig>>
    {
        let to_storage_error = |e: &dyn std::error::Error| {
            StorageError::read(TypeConfig::err_from_string(e.to_string()))
        };
        let dir = tempfile::tempdir().map_err(|e| to_storage_error(&e))?;
        let path = dir.path().join("raft.db");
        let store = RocksRaftStorage::open(
            self.state.clone(),
            super::tests::open_test_storage(&path).map_err(|e| to_storage_error(&e))?,
        )
        .await
        .map_err(|e| to_storage_error(&e))?;
        Ok((dir, store.clone(), store))
    }
}

#[tokio::test]
async fn upstream_storage_suite_passes() {
    // Each scenario builds its own store; a shared handle across scenarios
    // would carry replicated state from one into the next.
    struct PerScenario;
    impl StoreBuilder<TypeConfig, RocksRaftStorage, RocksRaftStorage, tempfile::TempDir>
        for PerScenario
    {
        async fn build(
            &self,
        ) -> Result<(tempfile::TempDir, RocksRaftStorage, RocksRaftStorage), StorageError<TypeConfig>>
        {
            TempStore::new().build().await
        }
    }
    Suite::<TypeConfig, _, _, _, _>::test_all(PerScenario)
        .await
        .expect("openraft storage suite");
}

/// One workload, six entries: an accepted write, a membership change, a write
/// with a stale fence, a malformed one, and a final accepted write.
struct Workload {
    entries: Vec<Entry>,
    responses: Vec<RaftResponse>,
}

impl Workload {
    fn new() -> Self {
        let l = leader(1, nid(1));
        let membership = raft_kit::Membership::new(
            vec![[nid(1)].into_iter().collect()],
            std::collections::BTreeMap::from([(nid(1), zslg_raft::NodeInfo::default())]),
        )
        .expect("membership");
        let malformed = malformed_manifest_entry(5, RaftGeneration(2), l);
        let raft_kit::EntryPayload::Normal(bad): &raft_kit::EntryPayload<_, _> = &malformed.payload
        else {
            unreachable!("malformed_manifest_entry builds a Normal entry");
        };
        let reason: RaftStateError =
            validate_replicated_state(&bad.state).expect_err("manifest is malformed");
        let entries = vec![
            Entry {
                log_id: LogId::new(l, 1),
                payload: raft_kit::EntryPayload::Blank,
            },
            fenced_entry(2, RaftGeneration::ZERO, l, &[nid(1)]),
            Entry {
                log_id: LogId::new(l, 3),
                payload: raft_kit::EntryPayload::Membership(membership),
            },
            fenced_entry(4, RaftGeneration::ZERO, l, &[nid(1)]),
            malformed,
            fenced_entry(6, RaftGeneration(2), l, &[nid(1)]),
        ];
        let responses = vec![
            RaftResponse::Applied,
            RaftResponse::Applied,
            RaftResponse::Applied,
            RaftResponse::RejectedStaleGeneration {
                expected: RaftGeneration::ZERO,
                current: RaftGeneration(2),
            },
            RaftResponse::RejectedInvalidState { reason },
            RaftResponse::Applied,
        ];
        Self { entries, responses }
    }
}

struct AppWorkload(Workload);

impl StoreBuilder<TypeConfig, RocksRaftStorage, RocksRaftStorage, tempfile::TempDir>
    for AppWorkload
{
    async fn build(
        &self,
    ) -> Result<(tempfile::TempDir, RocksRaftStorage, RocksRaftStorage), StorageError<TypeConfig>>
    {
        TempStore::new().build().await
    }
}

impl ApplicationStoreBuilder<TypeConfig, RocksRaftStorage, RocksRaftStorage, tempfile::TempDir>
    for AppWorkload
{
    type State = (RaftGeneration, Option<Hlc>);

    fn entries(&self) -> Vec<Entry> {
        self.0.entries.clone()
    }

    fn expected_responses(&self) -> Vec<RaftResponse> {
        self.0.responses.clone()
    }

    fn expected_state(&self) -> Self::State {
        // Entries 2 and 6 applied; 4 and 5 rejected without touching state.
        (RaftGeneration(6), Some(Hlc(6)))
    }

    async fn read_state(&self, sm: &mut RocksRaftStorage) -> Result<Self::State, std::io::Error> {
        let snap = sm.inner.lock().raft_state.snapshot();
        Ok((snap.generation, snap.manifest_state.hlc_cutoff))
    }
}

#[tokio::test]
async fn application_suite_sees_fence_verdicts_through_responders() {
    ApplicationSuite::<TypeConfig, _, _, _, _>::test_all(&AppWorkload(Workload::new()))
        .await
        .expect("application suite");
}

#[allow(
    dead_code,
    reason = "keeps the alias import used if the workload grows"
)]
type Unused = (alias::LogIdOf<TypeConfig>, FencedStateWrite);
