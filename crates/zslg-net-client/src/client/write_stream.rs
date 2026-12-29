//! Per-connection write stream — the remote half of
//! [`Replica::write`](zslg_log::Replica::write).
//!
//! **One call, one TCP connection, no reopen.** The stream drives writes off
//! `input` and yields their outcomes; when the connection breaks it simply
//! disconnects the output — the **caller** (the writer coordinator) owns reopen and
//! knows which writes are still un-acked, so it resends them on the next call. That
//! is why nothing here tracks in-flight writes: there is nothing to fail on break.
//!
//! Responses are keyed by `DataId` on the wire (already unique — 64 random bits +
//! HLC), so the server may reply in any order.

use std::sync::Arc;
use std::sync::Weak;
use zslg_consensus::RaftState;
use zslg_lifecycle_types::LifecycleError;

use crate::Error;
use crate::client::{RpcClient, Target};
use crate::metrics;
use crossbeam_combinators::{Channel, Feed, Finite, Infinite};
use zslg_log::Data;
use zslg_log::{StampedWrite, WriteOutcome};
use zslg_net_wire::messages::WriteOutcome as WireWriteOutcome;
use zslg_net_wire::messages::{RpcReplicaRequest, RpcRequest, WriteStreamResponse};
use zslg_net_wire::{TcpFrameSink, TcpFrameStream, adopt_blocking};

/// Open a write stream to `target` over **one** connection. Drives writes off
/// `input`, yielding their outcomes. See [`Replica::write`](zslg_log::Replica::write).
///
/// Only the connect is async; once dialed, the socket is adopted as a blocking std
/// stream and driven **fully synchronously** by two `spawn_blocking` loops — the
/// writer pulls `input` straight onto the wire (no intermediate channel), the reader
/// decodes responses into the output. Symmetric with the server (`run_write`).
#[must_use]
pub(crate) fn open_write(
    client: Weak<RpcClient>,
    target: Target,
    input: Channel<StampedWrite, Finite>,
    cap: usize,
    on_outcome: Option<zslg_log::OutcomeSink>,
) -> Channel<Result<WriteOutcome, Error>, Infinite> {
    // cap ≥ the in-flight window (the writer's permit pool), so the reader's outcome
    // sends never fill.
    Channel::produce_async(cap, "client write stream", move |out_tx| async move {
        let Some(rpc) = client.upgrade() else {
            let _ = out_tx.send(Err(Error::Lifecycle(LifecycleError::Shutdown)));
            return; // node shutting down
        };
        let dialed = rpc.dial_write_stream(&target).await;
        drop(rpc); // don't pin the RpcClient while the connection runs
        let (sink, stream) = match dialed {
            Ok(pair) => pair,
            // Terminal for this connection: report + disconnect; the caller reopens.
            Err(e) => {
                let _ = out_tx.send(Err(e));
                return;
            }
        };
        let (blk_sink, blk_stream, closer) = match adopt_blocking(sink, stream) {
            Ok(t) => t,
            Err(e) => {
                let _ = out_tx.send(Err(e.into()));
                return;
            }
        };

        // Writer owns `input` and writes straight to the socket (no bridge); reader
        // owns `out_tx` and decodes responses. `spawn_blocking` — one connection.
        //
        // The writer force-closes the socket **itself**, the moment its loop ends,
        // from inside its own blocking task — that close is what returns the
        // reader's blocking `read()`. It must not live out here: an async task can
        // stop being polled (a runtime shutting down drops it), and the reader
        // would then park in `read()` forever, which in turn blocks the blocking
        // pool's own shutdown indefinitely. Nothing that unblocks a parked
        // blocking loop may depend on async cleanup running.
        //
        // Both exit orders end up there. Writer first: it closes, the reader hits
        // EOF. Reader first (peer closed / decode error): its `out_tx` drops, the
        // output disconnects, the coordinator — which sees `End::Aborted`, reopens
        // with backoff and resends everything un-acked — stops feeding `input`, and
        // the writer ends in turn.
        tokio::task::spawn_blocking(move || {
            writer_loop(input, blk_sink);
            let _ = closer.shutdown(std::net::Shutdown::Both);
        });
        tokio::task::spawn_blocking(move || reader_loop(blk_stream, out_tx, on_outcome));
    })
}

/// Blocking writer loop: pull writes off `input` and frame them onto the socket,
/// batched (one flush per burst). Ends when `input` drains or the socket breaks.
fn writer_loop(mut input: Channel<StampedWrite, Finite>, mut sink: TcpFrameSink) {
    const MAX_BATCH: usize = 512;
    loop {
        let batch = match input.ready_batch(MAX_BATCH) {
            Ok(batch) => batch,
            // Drained or broken, the connection has nothing left to carry; the
            // caller learns which from the outcome stream, not from here.
            Err(end) => {
                tracing::debug!(?end, "write stream: input ended, closing the connection");
                return;
            }
        };
        let send_t0 = std::time::Instant::now();
        for item in batch {
            metrics::write_stream_input_wait(item.enqueued.elapsed());
            if sink.feed_blocking(write_req(item.data)).is_err() {
                return;
            }
        }
        if sink.flush_blocking().is_err() {
            return;
        }
        metrics::write_stream_send(send_t0.elapsed());
    }
}

fn write_req(data: Data) -> RpcRequest {
    RpcRequest::Replica(RpcReplicaRequest::Write {
        data: Box::new(data),
    })
}

/// Blocking reader loop: decode responses (with the per-frame HLC-drift verdict) and
/// resolve each into `out`. Ends on decode error / EOF, or when the consumer drops.
fn reader_loop(
    mut stream: TcpFrameStream,
    out: Feed<Result<WriteOutcome, Error>, Infinite>,
    mut sink: Option<zslg_log::OutcomeSink>,
) {
    // The drift verdict lets a skewed frame fail as its own write instead of tearing
    // the connection down.
    let mut last_state = None;
    while let Some(Ok((resp, drift))) = stream.next_frame_raw_blocking::<WriteStreamResponse>() {
        match &mut sink {
            // With a sink the outcome is handled here, on this thread; `out`
            // is held only so that dropping it reports the connection's end.
            Some(sink) => {
                if !sink(to_outcome(resp, drift, &mut last_state)) {
                    return;
                }
            }
            None => {
                if resolve_response(&out, resp, drift, &mut last_state).is_err() {
                    return; // consumer dropped the output
                }
            }
        }
    }
}

fn to_outcome(
    resp: WriteStreamResponse,
    drift: Option<zslg_net_wire::Error>,
    last: &mut Option<Arc<RaftState>>,
) -> WriteOutcome {
    let WriteStreamResponse { data_id, outcome } = resp;
    // The state a frame carries is the stream's from then on, whatever
    // becomes of the frame's own write.
    let outcome = match outcome {
        WireWriteOutcome::Accepted { raft_state } => {
            let raft_state = Arc::new(raft_state);
            *last = Some(Arc::clone(&raft_state));
            WriteOutcome::Accepted {
                data_id,
                raft_state,
            }
        }
        WireWriteOutcome::AcceptedStateUnchanged => match last {
            Some(raft_state) => WriteOutcome::Accepted {
                data_id,
                raft_state: Arc::clone(raft_state),
            },
            None => WriteOutcome::Failed {
                data_id,
                error: zslg_log::Error::Log(zslg_log::LogError::Codec(
                    "write stream: an ack named the last Raft state before any was sent".into(),
                )),
            },
        },
        WireWriteOutcome::Rejected { error, raft_state } => {
            let raft_state = Arc::new(raft_state);
            *last = Some(Arc::clone(&raft_state));
            WriteOutcome::Rejected {
                data_id,
                error: Error::from(error).into(),
                raft_state,
            }
        }
        WireWriteOutcome::Failed { error } => WriteOutcome::Failed {
            data_id,
            error: Error::from(error).into(),
        },
    };
    match drift {
        Some(drift_err) => WriteOutcome::Failed {
            data_id,
            error: Error::from(drift_err).into(),
        },
        None => outcome,
    }
}

/// Map one decoded response onto a [`WriteOutcome`] and hand it to `out`. A
/// drift frame (its HLC exceeded the skew limit) fails only that write. Returns
/// `Err` if the consumer has dropped the output.
fn resolve_response(
    out: &Feed<Result<WriteOutcome, Error>, Infinite>,
    resp: WriteStreamResponse,
    drift: Option<zslg_net_wire::Error>,
    last_state: &mut Option<Arc<RaftState>>,
) -> Result<(), ()> {
    let write_outcome = to_outcome(resp, drift, last_state);
    // `try_send`: cap ≥ the in-flight window, so a Full would mean the consumer has
    // stalled a full window deep (dead connection) — never block the reactor.
    match out.try_send(Ok(write_outcome)) {
        Ok(()) => Ok(()),
        Err(crossbeam_channel::TrySendError::Disconnected(_)) => Err(()),
        Err(crossbeam_channel::TrySendError::Full(_)) => {
            // Unreachable by the sizing invariant (cap ≥ in-flight window); if it
            // ever fires the connection is effectively dead and the write is resent
            // on reopen. Drop rather than block the reactor.
            metrics::writer_outcome_dropped();
            tracing::warn!("write-stream outcome channel full; dropping (consumer stalled)");
            Ok(())
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test code")]
mod tests {
    use super::*;
    use zslg_log::DataId;
    use zslg_net::NetError;
    use zslg_time::ClockError;
    use zslg_time::Hlc;

    fn data_id(tag: u8) -> DataId {
        DataId([tag; 32])
    }

    #[test]
    fn drift_response_fails_only_its_own_write() {
        let (out, mut rx) = Feed::<_, Infinite>::channel(8, "test");
        let drift = Some(zslg_net_wire::Error::Clock(ClockError::HlcDriftTooLarge {
            peer: Hlc(0),
            local: Hlc(0),
        }));
        resolve_response(
            &out,
            WriteStreamResponse {
                data_id: data_id(1),
                outcome: WireWriteOutcome::Failed {
                    error: zslg_net_wire::Error::Net(NetError::Rpc("unused on drift path".into())),
                },
            },
            drift,
            &mut None,
        )
        .unwrap();
        assert!(matches!(
            rx.try_recv(),
            Some(Ok(WriteOutcome::Failed {
                error: zslg_log::Error::Clock(ClockError::HlcDriftTooLarge { .. }),
                ..
            }))
        ));
    }

    #[test]
    fn answered_response_maps_to_outcome() {
        let (out, mut rx) = Feed::<_, Infinite>::channel(8, "test");
        resolve_response(
            &out,
            WriteStreamResponse {
                data_id: data_id(1),
                outcome: WireWriteOutcome::Failed {
                    error: zslg_net_wire::Error::Net(NetError::Rpc("boom".into())),
                },
            },
            None,
            &mut None,
        )
        .unwrap();
        assert!(matches!(
            rx.try_recv(),
            Some(Ok(WriteOutcome::Failed {
                error: zslg_log::Error::Net(NetError::Rpc(_)),
                ..
            }))
        ));
    }

    #[test]
    fn resolving_into_a_dropped_consumer_reports_shutdown() {
        let (out, rx) = Feed::<_, Infinite>::channel(8, "test");
        drop(rx);
        let res = resolve_response(
            &out,
            WriteStreamResponse {
                data_id: data_id(1),
                outcome: WireWriteOutcome::Failed {
                    error: zslg_net_wire::Error::Net(NetError::Rpc("boom".into())),
                },
            },
            None,
            &mut None,
        );
        assert!(res.is_err());
    }

    /// The server sends the Raft state once and then says "the same" until
    /// it changes: every accepted write still comes out with a state, the
    /// one the stream last carried, without a copy.
    #[test]
    fn an_ack_without_a_state_has_the_last_one_the_stream_carried() {
        let accepted = |raft_state: Option<RaftState>| WriteStreamResponse {
            data_id: data_id(1),
            outcome: match raft_state {
                Some(raft_state) => WireWriteOutcome::Accepted { raft_state },
                None => WireWriteOutcome::AcceptedStateUnchanged,
            },
        };
        let state_of = |outcome| match outcome {
            WriteOutcome::Accepted { raft_state, .. } => raft_state,
            other => panic!("expected an accepted write, got {other:?}"),
        };
        let mut last = None;

        assert!(
            matches!(
                to_outcome(accepted(None), None, &mut last),
                WriteOutcome::Failed { .. }
            ),
            "nothing was carried yet: that write cannot be reported as accepted"
        );

        let term_1 = RaftState {
            raft_term: 1,
            ..RaftState::empty()
        };
        let first = state_of(to_outcome(accepted(Some(term_1)), None, &mut last));
        let second = state_of(to_outcome(accepted(None), None, &mut last));
        assert_eq!(first.raft_term, 1);
        assert!(Arc::ptr_eq(&first, &second));

        // A frame that fails for clock drift still carries the stream's state.
        let term_2 = RaftState {
            raft_term: 2,
            ..RaftState::empty()
        };
        let drift = Some(zslg_net_wire::Error::Clock(ClockError::HlcDriftTooLarge {
            peer: Hlc(0),
            local: Hlc(0),
        }));
        assert!(matches!(
            to_outcome(accepted(Some(term_2)), drift, &mut last),
            WriteOutcome::Failed { .. }
        ));
        let third = state_of(to_outcome(accepted(None), None, &mut last));
        assert_eq!(third.raft_term, 2);
    }
}
