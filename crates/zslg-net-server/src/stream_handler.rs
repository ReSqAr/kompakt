//! The server end of the two persistent streams: [`run_write`] (writer→replica)
//! and [`run_subscribe`] (log tailing). Both are handed a whole connection after
//! its handshake and own it until it dies.
//!
//! Tokio is kept out of the writer→replica hot path. Once adopted, the socket is
//! a blocking `std::net::TcpStream` driven by two loops, and the replica write is
//! opened **once** for the connection — so a write costs a channel send, not an
//! async dispatch plus per-write setup.
//!
//! A replica that offers [`DirectWrite`](zslg_log::DirectWrite), as this node's
//! own does, is called by the reader itself. The writer sees only answers, and
//! is woken once per committed batch:
//!
//! ```text
//!   socket ──> reader loop ── submit ──> replica's flush loop ── commits ──┐
//!                   └── refused, or out of clock skew ──> answers ─────────┤
//!   socket <── writer loop <───────────────────────────────────────────────┘
//! ```
//!
//! Any other takes its writes and returns its outcomes on channels:
//!
//! ```text
//!               ┌── reader loop ──> data_ch ──┐
//!   socket ─────┤                             ├──> replica.write() ──┐
//!               └── drift ────────> drift_ch ─┘                      │
//!                                    (merged)                        │
//!               ┌── writer loop <── outcomes, out of order, by DataId┘
//!   socket <────┘  coalesces everything ready now into one flush
//! ```
//!
//! Either way a frame whose HLC is out of skew must fail *only itself*, so it
//! bypasses the replica and joins the outcomes directly. Tearing the connection
//! down instead would punish every concurrent write on it.
//!
//! Both loops run on `spawn_blocking` rather than dedicated threads: the parked
//! count is bounded by cluster fan-in (≈2 per inbound connection), far under the
//! pool. They also drop their `ReplicaClient` as soon as the streams are open —
//! a loop parked in `read()` must not pin the replica, or a shutdown followed by
//! a fast relaunch hits "dir already open".

use std::sync::Arc;
use zslg_net::ReplicaClient;

use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::Error;
use crossbeam_combinators::{AbortReason, Channel};
use zslg_log::LogIndex;
use zslg_log::StampedWrite;
use zslg_net_wire::messages::{RpcReplicaRequest, RpcRequest, WriteOutcome, WriteStreamResponse};
use zslg_net_wire::{
    AsyncFrameSink, AsyncFrameStream, TcpFrameSink, TcpFrameStream, adopt_blocking,
};

/// In-flight window between the socket reader and the replica's write pipeline.
/// Backpressure, not buffering: a peer that outruns the replica's flush loop
/// blocks in the reader rather than growing an unbounded queue. Sized to cover a
/// batch burst without throttling the steady state.
const WRITE_STREAM_CAPACITY: usize = 4096;

/// Maximum items coalesced before forcing a flush. Large enough to amortize
/// the frame overhead without building excessive TCP buffers.
const MAX_BATCH: usize = 512;

/// Server end of a persistent write stream — see the header for the shape.
pub(crate) async fn run_write(
    client: Arc<dyn ReplicaClient>,
    frame_recv: AsyncFrameStream,
    sink: AsyncFrameSink,
    cancel: CancellationToken,
) {
    // Adopt the connection as a blocking std socket (off the reactor).
    let (blk_sink, blk_recv, raw) = match adopt_blocking(sink, frame_recv) {
        Ok(t) => t,
        Err(e) => {
            warn!(error = %e, "write stream: could not adopt blocking socket");
            return;
        }
    };

    if let Some(direct) = client.direct_write() {
        // The reader gates and queues each write itself; the writer is woken
        // by the flush loop alone, once per committed batch.
        drop(client);
        let (answer_tx, answer_rx) =
            crossbeam_channel::bounded::<zslg_log::WriteOutcome>(WRITE_STREAM_CAPACITY);
        let zslg_log::DirectWrite {
            submit,
            commits,
            finish,
        } = direct;
        let reader =
            tokio::task::spawn_blocking(move || direct_reader_loop(blk_recv, submit, &answer_tx));
        let writer = tokio::task::spawn_blocking(move || {
            direct_writer_loop(blk_sink, &commits, &answer_rx, finish);
        });
        let join = async move {
            let _ = reader.await;
            let _ = writer.await;
        };
        tokio::pin!(join);
        tokio::select! {
            () = cancel.cancelled() => {
                let _ = raw.shutdown(std::net::Shutdown::Both);
                join.await;
            }
            () = &mut join => {}
        }
        drop(raw);
        return;
    }

    let (data_tx, data_rx) = crossbeam_channel::bounded::<StampedWrite>(WRITE_STREAM_CAPACITY);
    let (drift_tx, drift_rx) =
        crossbeam_channel::bounded::<Result<zslg_log::WriteOutcome, Error>>(WRITE_STREAM_CAPACITY);
    // Connection-scoped: these end only when the connection dies, which for the
    // peer is an error it retries — never a declared completion.
    let data_ch = Channel::from_infinite(data_rx, "write stream ingress");
    let drift_ch = Channel::from_infinite(drift_rx, "write stream drift");
    let outcomes = client
        .write(data_ch.into_finite())
        .merge(drift_ch.err_into());
    // `outcomes` owns everything now (§ header: a parked loop must not pin it).
    drop(client);

    let reader = tokio::task::spawn_blocking(move || reader_loop(blk_recv, &data_tx, &drift_tx));
    let writer = tokio::task::spawn_blocking(move || writer_loop(blk_sink, outcomes.err_into()));

    // Join both off the reactor; on cancel, force both socket ops to return so the
    // blocking loops exit.
    let join = async move {
        let _ = reader.await;
        let _ = writer.await;
    };
    tokio::pin!(join);
    tokio::select! {
        () = cancel.cancelled() => {
            let _ = raw.shutdown(std::net::Shutdown::Both);
            join.await;
        }
        () = &mut join => {}
    }
    drop(raw);
}

/// Blocking reader loop. Anything that is not a `Write` frame — a decode error,
/// an unexpected frame, or stream end — stops the read side and drops `data_tx`;
/// the replica then drains its in-flight writes and ends the outcome stream,
/// which shuts the writer down in turn. That cascade is the only teardown path.
fn reader_loop(
    mut recv: TcpFrameStream,
    data_tx: &crossbeam_channel::Sender<StampedWrite>,
    drift_tx: &crossbeam_channel::Sender<Result<zslg_log::WriteOutcome, Error>>,
) {
    loop {
        match recv.next_frame_raw_blocking::<RpcRequest>() {
            Some(Ok((RpcRequest::Replica(RpcReplicaRequest::Write { data }), drift))) => {
                let fed = match drift {
                    Some(drift_err) => drift_tx
                        .send(Ok(zslg_log::WriteOutcome::Failed {
                            data_id: data.data_id,
                            error: Error::from(drift_err).into(),
                        }))
                        .is_ok(),
                    None => data_tx.send(StampedWrite::now(*data)).is_ok(),
                };
                if !fed {
                    return; // replica stream or writer gone
                }
            }
            // A transport/decode error, a non-Write frame, or stream end.
            Some(Ok(_)) | Some(Err(_)) | None => return,
        }
    }
}

/// [`reader_loop`] for a [`DirectWrite`](zslg_log::DirectWrite): each write is
/// gated and queued on this thread. Ending drops `submit`, which lets the
/// commit channel disconnect once the in-flight writes are answered.
fn direct_reader_loop(
    mut recv: TcpFrameStream,
    mut submit: Box<dyn FnMut(StampedWrite) -> Option<zslg_log::WriteOutcome> + Send>,
    answers: &crossbeam_channel::Sender<zslg_log::WriteOutcome>,
) {
    loop {
        match recv.next_frame_raw_blocking::<RpcRequest>() {
            Some(Ok((RpcRequest::Replica(RpcReplicaRequest::Write { data }), drift))) => {
                let answer = match drift {
                    Some(drift_err) => Some(zslg_log::WriteOutcome::Failed {
                        data_id: data.data_id,
                        error: Error::from(drift_err).into(),
                    }),
                    None => submit(StampedWrite::now(*data)),
                };
                if let Some(answer) = answer
                    && answers.send(answer).is_err()
                {
                    return;
                }
            }
            Some(Ok(_)) | Some(Err(_)) | None => return,
        }
    }
}

/// [`writer_loop`] for a [`DirectWrite`](zslg_log::DirectWrite): one wake-up
/// per burst of commits or refusals, everything ready coalesced into a flush.
fn direct_writer_loop(
    mut sink: TcpFrameSink,
    commits: &crossbeam_channel::Receiver<zslg_log::Commit>,
    answers: &crossbeam_channel::Receiver<zslg_log::WriteOutcome>,
    mut finish: Box<dyn FnMut(zslg_log::Commit) -> zslg_log::WriteOutcome + Send>,
) {
    let mut last_state = None;
    let never_commit = crossbeam_channel::never();
    let never_answer = crossbeam_channel::never();
    let (mut commits_open, mut answers_open) = (true, true);
    while commits_open || answers_open {
        let commits_rx = if commits_open { commits } else { &never_commit };
        let answers_rx = if answers_open { answers } else { &never_answer };
        let first = crossbeam_channel::select! {
            recv(commits_rx) -> msg => match msg {
                Ok(commit) => Some(finish(commit)),
                Err(_) => { commits_open = false; None }
            },
            recv(answers_rx) -> msg => match msg {
                Ok(answer) => Some(answer),
                Err(_) => { answers_open = false; None }
            },
        };
        let Some(first) = first else { continue };
        if sink
            .feed_blocking(outcome_to_response(first, &mut last_state))
            .is_err()
        {
            return;
        }
        let mut fed = 1;
        while fed < MAX_BATCH {
            let next = match commits.try_recv() {
                Ok(commit) => finish(commit),
                Err(_) => match answers.try_recv() {
                    Ok(answer) => answer,
                    Err(_) => break,
                },
            };
            if sink
                .feed_blocking(outcome_to_response(next, &mut last_state))
                .is_err()
            {
                return;
            }
            fed += 1;
        }
        if sink.flush_blocking().is_err() {
            return;
        }
    }
}

/// Blocking writer thread: drain completed [`WriteOutcome`]s, frame each as a
/// `WriteStreamResponse`, and write them — coalescing every outcome ready *right
/// now* into one flush per burst. Exits when the channel closes (reader done +
/// all in-flight committed), on a terminal stream error, or when the socket
/// breaks.
fn writer_loop(
    mut sink: TcpFrameSink,
    mut outcomes: Channel<Result<zslg_log::WriteOutcome, Error>, crossbeam_combinators::Infinite>,
) {
    let mut last_state = None;
    loop {
        let batch = match outcomes.ready_batch(MAX_BATCH) {
            Ok(batch) => batch,
            // Connection-scoped and infinite: any end is the connection going
            // away; the peer retries.
            Err(end) => {
                tracing::debug!(?end, "write stream: outcomes ended, closing the connection");
                return;
            }
        };
        for item in batch {
            let outcome = match item {
                Ok(outcome) => outcome,
                Err(_) => return,
            };
            if sink
                .feed_blocking(outcome_to_response(outcome, &mut last_state))
                .is_err()
            {
                return;
            }
        }
        if sink.flush_blocking().is_err() {
            return;
        }
    }
}

/// Map a replica [`WriteOutcome`](zslg_log::WriteOutcome) onto its wire
/// `WriteStreamResponse`. `last` is the Raft state this stream last carried:
/// an accepted write with that very state says so instead of carrying it again.
fn outcome_to_response(
    outcome: zslg_log::WriteOutcome,
    last: &mut Option<Arc<zslg_consensus::RaftState>>,
) -> WriteStreamResponse {
    match outcome {
        zslg_log::WriteOutcome::Accepted {
            data_id,
            raft_state,
        } => {
            let same = last
                .as_ref()
                .is_some_and(|last| Arc::ptr_eq(last, &raft_state));
            let outcome = if same {
                WriteOutcome::AcceptedStateUnchanged
            } else {
                WriteOutcome::Accepted {
                    raft_state: (*raft_state).clone(),
                }
            };
            *last = Some(raft_state);
            WriteStreamResponse { data_id, outcome }
        }
        zslg_log::WriteOutcome::Rejected {
            data_id,
            error,
            raft_state,
        } => {
            let carried = (*raft_state).clone();
            *last = Some(raft_state);
            WriteStreamResponse {
                data_id,
                outcome: WriteOutcome::Rejected {
                    error: zslg_net_wire::Error::from(Error::from(error)),
                    raft_state: carried,
                },
            }
        }
        zslg_log::WriteOutcome::Failed { data_id, error } => WriteStreamResponse {
            data_id,
            outcome: WriteOutcome::Failed {
                error: zslg_net_wire::Error::from(Error::from(error)),
            },
        },
    }
}

pub(crate) async fn run_subscribe(
    client: Arc<dyn ReplicaClient>,
    from: Option<LogIndex>,
    frame_recv: AsyncFrameStream,
    sink: AsyncFrameSink,
    cancel: CancellationToken,
) {
    let (blk_sink, _blk_recv, raw) = match adopt_blocking(sink, frame_recv) {
        Ok(t) => t,
        Err(e) => {
            warn!(error = %e, "subscribe stream: could not adopt");
            return;
        }
    };
    let items = client.subscribe_from(from);
    drop(client);
    let writer = tokio::task::spawn_blocking(move || subscribe_writer_loop(blk_sink, items));
    let join = async move {
        let _ = writer.await;
    };
    tokio::pin!(join);
    tokio::select! {
        () = cancel.cancelled() => { let _ = raw.shutdown(std::net::Shutdown::Both); join.await; }
        () = &mut join => {}
    }
    drop(raw);
}

/// Blocking writer for a subscription stream, with a per-item ordering check.
///
/// A *forward* jump is benign — entries purged between the cursor and the
/// surviving range — and is only counted. An index going **backwards** means the
/// serving replica's log is corrupt (it is gapless, single-writer, and read in
/// index order, so a reorder or duplicate cannot happen in correct operation):
/// log it, count it, and close the stream. The subscriber reconnects with
/// exponential backoff (`learner/subscriber/manager.rs`), so closing cannot hot
/// loop, and `zslg_log_subscription_reorders_total` is the operator signal.
///
/// Deliberately not a `panic!`: its blast radius depends on the final binary's
/// panic strategy, which a library does not control — under `unwind` it killed
/// only this thread anyway (`run_subscribe` swallows the `JoinError`), so it
/// bought nothing over closing the connection.
fn subscribe_writer_loop(mut sink: TcpFrameSink, mut items: zslg_log::ReplicaStream) {
    loop {
        let batch = match items.ready_batch(MAX_BATCH) {
            Ok(batch) => batch,
            Err(AbortReason::OrderViolation { what }) => {
                crate::metrics::subscription_reorder();
                tracing::error!(
                    what,
                    "subscription stream closed: replica log index violated strict order"
                );
                return;
            }
            // Any other end is the replica's live tail going away; the learner
            // reconnects and resumes from its cursor.
            Err(end) => {
                tracing::debug!(?end, "subscription stream ended, closing the connection");
                return;
            }
        };
        for item in batch {
            let (idx, record) = match item {
                Ok(pair) => pair,
                Err(_) => return,
            };
            if sink
                .feed_blocking(zslg_net_wire::messages::SubscribeStreamItem {
                    source_index: idx,
                    record,
                })
                .is_err()
            {
                return;
            }
        }
        if sink.flush_blocking().is_err() {
            return;
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code"
)]
mod tests {
    use super::*;
    use zslg_consensus::RaftState;
    use zslg_log::DataId;

    fn accepted(state: &Arc<RaftState>) -> zslg_log::WriteOutcome {
        zslg_log::WriteOutcome::Accepted {
            data_id: DataId([1; 32]),
            raft_state: Arc::clone(state),
        }
    }

    fn carried(response: WriteStreamResponse) -> Option<u64> {
        match response.outcome {
            WriteOutcome::Accepted { raft_state } => Some(raft_state.raft_term),
            WriteOutcome::AcceptedStateUnchanged => None,
            other => panic!("expected an accepted write, got {other:?}"),
        }
    }

    /// A stream carries the Raft state with the first ack and again only
    /// when it is another state: it is the same for every write in between.
    #[test]
    fn an_ack_carries_the_raft_state_only_when_it_changed() {
        let term = |raft_term| {
            Arc::new(RaftState {
                raft_term,
                ..RaftState::empty()
            })
        };
        let (one, two) = (term(1), term(2));
        let mut last = None;
        assert_eq!(
            carried(outcome_to_response(accepted(&one), &mut last)),
            Some(1)
        );
        assert_eq!(
            carried(outcome_to_response(accepted(&one), &mut last)),
            None
        );
        assert_eq!(
            carried(outcome_to_response(accepted(&two), &mut last)),
            Some(2)
        );
        assert_eq!(
            carried(outcome_to_response(accepted(&two), &mut last)),
            None
        );

        // A rejection carries its state in full, and that is then the last.
        let rejected = zslg_log::WriteOutcome::Rejected {
            data_id: DataId([2; 32]),
            error: zslg_log::Error::Log(zslg_log::LogError::Codec("refused".into())),
            raft_state: Arc::clone(&one),
        };
        assert!(matches!(
            outcome_to_response(rejected, &mut last).outcome,
            WriteOutcome::Rejected { raft_state, .. } if raft_state.raft_term == 1
        ));
        assert_eq!(
            carried(outcome_to_response(accepted(&one), &mut last)),
            None
        );
        assert_eq!(
            carried(outcome_to_response(accepted(&two), &mut last)),
            Some(2)
        );
    }
}
