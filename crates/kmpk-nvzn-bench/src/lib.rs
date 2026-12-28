//! The log nvzn folds from, served by a kmpk node.
//!
//! nvzn is written against two ports of zslg, `Reader` and `Writer`. This
//! crate implements both over a [`kmpk_server::Server`], so that nvzn runs
//! on kmpk as it is:
//!
//! ```text
//!   zslg port                      served from
//!   Writer::write                  Server::write; the id is the entry's stamp and origin
//!   Reader::subscribe_stable_log   the stable order in the node's store, read by position
//!   Reader::subscribe_unstable_…   the node's tentative entries, as they arrive
//!   watermarks                     the node's `settled` stamp
//! ```
//!
//! Two things differ from zslg and are not hidden:
//!
//! - [`Reader::sync`](zslg::Reader::sync) waits for what this node has
//!   already heard of to become stable. It does not ask a quorum what exists.
//! - The watermark stops at the last stable entry while the log is idle.
//!   `hlc_now` is therefore the stamp of this node's last write rather than
//!   a clock reading, which keeps "wait until the fold has passed `hlc_now`"
//!   meaning what it meant: every write this node made is in.

#![forbid(unsafe_code)]

use bytes::Bytes;
use crossbeam_combinators::{Channel, Finite, Infinite};
use kmpk_server::{Observer, Server, WriteError};
use kmpk_store::StableRecord;
use kmpk_types::{NodeId, Position};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;
use zslg::{
    Data, DataId, Hlc, LifecycleError, LogApiError, LogIndex, StableLogEvent, UnstableEvent,
};
use {
    clap as _, futures as _, kmpk_node as _, nvzn as _, serde as _, tempfile as _, tokio_util as _,
};

type UnstableSender = crossbeam_channel::Sender<Result<UnstableEvent, LogApiError>>;

/// The id nvzn knows an entry by: its stamp, then its origin. Ids sort as the
/// stable order does.
fn data_id(at: Position) -> DataId {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&at.hlc.0.to_be_bytes());
    bytes[20..24].copy_from_slice(&at.origin.0.to_be_bytes());
    DataId::from_bytes(bytes)
}

fn zslg_hlc(hlc: kmpk_types::Hlc) -> Hlc {
    Hlc::from_bytes(hlc.0.to_be_bytes())
}

#[derive(Default)]
struct State {
    /// Entries this node holds that are not settled.
    unstable: BTreeMap<DataId, Bytes>,
    watermark: Option<Hlc>,
    /// How many entries the stable order had when `watermark` was set.
    stable_index: u64,
    subscribers: Vec<UnstableSender>,
}

struct Shared {
    me: NodeId,
    state: Mutex<State>,
    moved: Condvar,
    /// The highest stamp seen on any entry, and on this node's own.
    heard: AtomicU64,
    own: AtomicU64,
    stopped: AtomicBool,
    server: OnceLock<Arc<Server>>,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The node's side: give it to [`Server::start`] as the observer.
pub struct Tap(Arc<Shared>);

/// The nvzn side: a `zslg::Reader` and a `zslg::Writer`.
#[derive(Clone)]
pub struct KmpkLog(Arc<Shared>);

/// A tap for the node `me`, and the log it will feed.
#[must_use]
pub fn log(me: NodeId) -> (Tap, KmpkLog) {
    let shared = Arc::new(Shared {
        me,
        state: Mutex::new(State::default()),
        moved: Condvar::new(),
        heard: AtomicU64::new(0),
        own: AtomicU64::new(0),
        stopped: AtomicBool::new(false),
        server: OnceLock::new(),
    });
    (Tap(Arc::clone(&shared)), KmpkLog(shared))
}

impl Observer for Tap {
    fn tentative(&mut self, at: Position, payload: &Bytes) {
        self.0.heard.fetch_max(at.hlc.0, Ordering::Relaxed);
        if at.origin == self.0.me {
            self.0.own.fetch_max(at.hlc.0, Ordering::Relaxed);
        }
        let id = data_id(at);
        let mut state = self.0.state();
        if state.watermark.is_some_and(|w| id.hlc() <= w) {
            return;
        }
        state.unstable.insert(id, payload.clone());
        let event = UnstableEvent::Appended(Data {
            data_id: id,
            blob: payload.clone(),
        });
        state
            .subscribers
            .retain(|tx| tx.send(Ok(event.clone())).is_ok());
    }

    fn stable(&mut self, records: &[StableRecord]) {
        if let Some(last) = records.last() {
            self.0.heard.fetch_max(last.at.hlc.0, Ordering::Relaxed);
            self.0.state().stable_index = last.index;
            self.0.moved.notify_all();
        }
    }

    fn settled(&mut self, through: kmpk_types::Hlc) {
        let through = zslg_hlc(through);
        let mut state = self.0.state();
        state.watermark = Some(through);
        let mut bound = [0xFF; 32];
        bound[..8].copy_from_slice(&through.into_bytes());
        let above = state.unstable.split_off(&DataId::from_bytes(bound));
        // The bound itself is at the watermark; nothing real carries it.
        state.unstable = above;
        state
            .subscribers
            .retain(|tx| tx.send(Ok(UnstableEvent::Watermark(through))).is_ok());
        drop(state);
        self.0.moved.notify_all();
    }
}

impl Drop for Tap {
    fn drop(&mut self) {
        self.0.stopped.store(true, Ordering::Relaxed);
        self.0.state().subscribers.clear();
        self.0.moved.notify_all();
    }
}

impl KmpkLog {
    /// Connect the log to the node its tap went to.
    pub fn attach(&self, server: Arc<Server>) {
        let _ = self.0.server.set(server);
    }

    fn server(&self) -> Result<&Arc<Server>, LogApiError> {
        self.0
            .server
            .get()
            .ok_or_else(|| LifecycleError::NotReady("no node attached".into()).into())
    }
}

#[async_trait::async_trait]
impl zslg::Writer for KmpkLog {
    async fn write(&self, blob: Bytes) -> Result<DataId, LogApiError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.server()?.write(
            blob,
            Box::new(move |outcome| {
                let _ = tx.send(outcome);
            }),
        );
        match rx.await {
            Ok(Ok(at)) => Ok(data_id(at)),
            Ok(Err(WriteError::NotAMember)) => {
                Err(LifecycleError::NotReady("not a member of the cluster".into()).into())
            }
            Ok(Err(WriteError::Stopped)) | Err(_) => Err(LifecycleError::Shutdown.into()),
        }
    }
}

const POLL: Duration = Duration::from_millis(100);
const BATCH: usize = 1024;

/// Feed one stable subscription: read the order from the store by position,
/// and say how far it is settled whenever the reader has caught up.
fn follow_stable(
    shared: &Shared,
    server: &Server,
    mut at: u64,
    tx: &crossbeam_channel::Sender<Result<StableLogEvent, LogApiError>>,
) {
    let mut sent = None;
    while !shared.stopped.load(Ordering::Relaxed) {
        let (have, watermark) = {
            let state = shared.state();
            let (state, _) = shared
                .moved
                .wait_timeout_while(state, POLL, |s| s.stable_index <= at && s.watermark == sent)
                .unwrap_or_else(PoisonError::into_inner);
            (state.stable_index, state.watermark)
        };
        while at < have {
            let records = match server.store().stable_after(at, BATCH) {
                Ok(records) => records,
                Err(error) => {
                    let failed = LifecycleError::NotReady(format!("store: {error}"));
                    let _ = tx.send(Err(failed.into()));
                    return;
                }
            };
            if records.is_empty() {
                break;
            }
            for record in records.into_iter().take_while(|r| r.index <= have) {
                at = record.index;
                let event = StableLogEvent::Appended {
                    index: LogIndex(record.index.saturating_sub(1)),
                    data: Data {
                        data_id: data_id(record.at),
                        blob: record.payload,
                    },
                };
                if tx.send(Ok(event)).is_err() {
                    return;
                }
            }
        }
        // `watermark` was read with `have`: everything it covers is out.
        if at >= have
            && watermark != sent
            && let Some(w) = watermark
        {
            if tx.send(Ok(StableLogEvent::Watermark(w))).is_err() {
                return;
            }
            sent = watermark;
        }
    }
}

#[async_trait::async_trait]
impl zslg::Reader for KmpkLog {
    async fn sync(&self) -> Result<(), LogApiError> {
        let heard = Hlc::from_bytes(self.0.heard.load(Ordering::Relaxed).to_be_bytes());
        for _ in 0..500 {
            if self.stable_watermark().is_some_and(|w| w >= heard) || heard == Hlc::ZERO {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Err(LifecycleError::NotReady("the stable order did not catch up".into()).into())
    }

    fn stable_watermark(&self) -> Option<Hlc> {
        self.0.state().watermark
    }

    fn hlc_now(&self) -> Hlc {
        Hlc::from_bytes(self.0.own.load(Ordering::Relaxed).to_be_bytes())
    }

    fn subscribe_stable_log(&self, after: Option<LogIndex>) -> zslg::StableStream {
        let (tx, rx) = crossbeam_channel::bounded(4096);
        // zslg counts positions from 0, kmpk from 1.
        let at = after.map_or(0, |i| i.raw().saturating_add(1));
        match self.server() {
            Ok(server) => {
                let (shared, server) = (Arc::clone(&self.0), Arc::clone(server));
                let spawned = std::thread::Builder::new()
                    .name("kmpk-stable-sub".into())
                    .spawn(move || follow_stable(&shared, &server, at, &tx));
                // Without its thread the stream ends as an aborted one.
                drop(spawned);
            }
            Err(error) => {
                let _ = tx.send(Err(error));
            }
        }
        zslg::StableStream::new(Channel::from_infinite(rx, "kmpk stable"), after)
    }

    fn unstable_tail(&self) -> Channel<Result<Data, LogApiError>, Finite> {
        let state = self.0.state();
        let items = state
            .unstable
            .iter()
            .map(|(&data_id, blob)| {
                Ok(Data {
                    data_id,
                    blob: blob.clone(),
                })
            })
            .collect();
        Channel::from_vec(items)
    }

    fn subscribe_unstable_tail(&self) -> Channel<Result<UnstableEvent, LogApiError>, Infinite> {
        let (tx, rx) = crossbeam_channel::unbounded();
        let mut state = self.0.state();
        if let Some(w) = state.watermark {
            let _ = tx.send(Ok(UnstableEvent::Watermark(w)));
        }
        for (&data_id, blob) in &state.unstable {
            let _ = tx.send(Ok(UnstableEvent::Appended(Data {
                data_id,
                blob: blob.clone(),
            })));
        }
        if !self.0.stopped.load(Ordering::Relaxed) {
            state.subscribers.push(tx);
        }
        drop(state);
        Channel::from_infinite(rx, "kmpk unstable")
    }
}
