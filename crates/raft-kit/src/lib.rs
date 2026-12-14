//! The consensus engine, as the rest of the workspace sees it. This is the only
//! crate that depends on `openraft`; everything else imports it from here, the
//! way storage code imports RocksDB from `rocksdb-kit`. Replacing or upgrading
//! the engine therefore touches this crate and the adapters that implement its
//! traits, not every signature that mentions a request or an error.
//!
//! The modules are re-exported under openraft's own names so engine
//! documentation stays applicable.

pub use openraft::{error, log_id, network, raft, storage, testing, type_config, vote};

pub use openraft::declare_raft_types;
pub use openraft::type_config::alias;
pub use openraft::type_config::async_runtime::WatchReceiver;
pub use openraft::{
    Config, Entry, EntryPayload, LogId, LogState, Membership, OptionalSend, Raft, RaftLogReader,
    RaftMetrics, RaftNetworkFactory, RaftNetworkV2, RaftSnapshotBuilder, RaftTypeConfig, Snapshot,
    SnapshotMeta, SnapshotPolicy, StorageError, StoredMembership, TokioRuntime, Vote,
};
pub use openraft::storage::{EntryResponder, IOFlushed, RaftLogStorage, RaftStateMachine};
