//! How nodes talk: one TCP connection per direction per pair of nodes,
//! carrying length-prefixed postcard frames.
//!
//! ```text
//!   node 1                                   node 2
//!   Outbox::send(2, msg) ─▶ queue ─▶ writer thread ══ TCP ══▶ reader thread ─▶ inbox(1, msg)
//!   inbox(2, msg) ◀─ reader thread ◀══ TCP ══ writer thread ◀─ queue ◀─ Outbox::send(1, msg)
//! ```
//!
//! The network is trusted: there is no authentication and no encryption.
//! Delivery is best effort. A full queue or a broken connection loses
//! messages, and the protocol above is built to send again; what a
//! connection does deliver, it delivers in order.

#![forbid(unsafe_code)]

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TrySendError, bounded};
use kmpk_types::{Msg, NodeId};
use std::collections::BTreeMap;
use std::io::{BufReader, BufWriter, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;
use tracing::{debug, warn};

/// The largest frame a node takes. A batch of entries is far below it.
const MAX_FRAME: usize = 64 << 20;
const QUEUE: usize = 4096;
const POLL: Duration = Duration::from_millis(100);
const RECONNECT: Duration = Duration::from_millis(50);

/// Called for every message that arrives, on the connection's own thread.
pub type Inbox = Arc<dyn Fn(NodeId, Msg) + Send + Sync>;

/// The sending half: a queue per peer, each drained by its own thread.
pub struct Outbox {
    queues: BTreeMap<NodeId, Sender<Msg>>,
}

impl Outbox {
    /// Queue `msg` for `to`. Dropped if the peer is unknown or its queue is
    /// full; the protocol sends again.
    pub fn send(&self, to: NodeId, msg: Msg) {
        if let Some(queue) = self.queues.get(&to)
            && let Err(TrySendError::Full(_)) = queue.try_send(msg)
        {
            debug!(to = to.0, "outbound queue full; message dropped");
        }
    }
}

/// The threads of one node's transport. Dropping it stops them.
pub struct Net {
    stop: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
}

impl Net {
    /// Listen on `listen` and keep a connection to every node in `peers`.
    pub fn start(
        me: NodeId,
        listen: TcpListener,
        peers: &BTreeMap<NodeId, SocketAddr>,
        inbox: Inbox,
    ) -> std::io::Result<(Self, Outbox)> {
        let stop = Arc::new(AtomicBool::new(false));
        let mut threads = Vec::new();
        let mut queues = BTreeMap::new();

        listen.set_nonblocking(true)?;
        let accept_stop = Arc::clone(&stop);
        threads.push(spawn("kmpk-accept", move || {
            accept_loop(&listen, &inbox, &accept_stop);
        })?);

        for (&peer, &addr) in peers {
            if peer == me {
                continue;
            }
            let (tx, rx) = bounded(QUEUE);
            queues.insert(peer, tx);
            let stop = Arc::clone(&stop);
            threads.push(spawn("kmpk-send", move || send_loop(me, addr, &rx, &stop))?);
        }
        Ok((Self { stop, threads }, Outbox { queues }))
    }
}

impl Net {
    /// Tell the threads to end. They do so within a poll interval;
    /// dropping the `Net` waits for them.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

impl Drop for Net {
    fn drop(&mut self) {
        self.stop();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

fn spawn(name: &str, body: impl FnOnce() + Send + 'static) -> std::io::Result<JoinHandle<()>> {
    std::thread::Builder::new().name(name.into()).spawn(body)
}

fn accept_loop(listen: &TcpListener, inbox: &Inbox, stop: &Arc<AtomicBool>) {
    while !stop.load(Ordering::Relaxed) {
        match listen.accept() {
            Ok((stream, _)) => {
                let inbox = Arc::clone(inbox);
                let stop = Arc::clone(stop);
                // Detached: it ends when the peer hangs up or `stop` is set.
                let spawned = spawn("kmpk-recv", move || {
                    if let Err(error) = receive_loop(stream, &inbox, &stop) {
                        debug!(%error, "inbound connection ended");
                    }
                });
                if let Err(error) = spawned {
                    warn!(%error, "could not start a receive thread");
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => {
                warn!(%error, "accept failed");
                std::thread::sleep(POLL);
            }
        }
    }
}

fn receive_loop(stream: TcpStream, inbox: &Inbox, stop: &AtomicBool) -> std::io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(POLL))?;
    let mut reader = BufReader::with_capacity(256 << 10, stream);
    let mut frame = Vec::new();
    let Some(()) = read_frame(&mut reader, &mut frame, stop)? else {
        return Ok(());
    };
    let from: NodeId = postcard::from_bytes(&frame).map_err(invalid)?;
    while read_frame(&mut reader, &mut frame, stop)?.is_some() {
        inbox(from, postcard::from_bytes(&frame).map_err(invalid)?);
    }
    Ok(())
}

fn invalid(error: postcard::Error) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, error)
}

/// Read one frame into `frame`. `None` when asked to stop.
fn read_frame(
    reader: &mut impl Read,
    frame: &mut Vec<u8>,
    stop: &AtomicBool,
) -> std::io::Result<Option<()>> {
    let mut len = [0u8; 4];
    if read_full(reader, &mut len, stop)?.is_none() {
        return Ok(None);
    }
    let len = usize::try_from(u32::from_le_bytes(len)).unwrap_or(usize::MAX);
    if len > MAX_FRAME {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    frame.resize(len, 0);
    read_full(reader, frame, stop)
}

/// `read_exact` that survives read timeouts, which are only there so that
/// `stop` is looked at.
fn read_full(
    reader: &mut impl Read,
    mut buf: &mut [u8],
    stop: &AtomicBool,
) -> std::io::Result<Option<()>> {
    while !buf.is_empty() {
        match reader.read(buf) {
            Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => buf = buf.get_mut(n..).unwrap_or_default(),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::Interrupted
                ) =>
            {
                if stop.load(Ordering::Relaxed) {
                    return Ok(None);
                }
            }
            Err(error) => return Err(error),
        }
    }
    Ok(Some(()))
}

fn send_loop(me: NodeId, addr: SocketAddr, queue: &Receiver<Msg>, stop: &AtomicBool) {
    while !stop.load(Ordering::Relaxed) {
        match TcpStream::connect_timeout(&addr, Duration::from_secs(1)) {
            Ok(stream) => {
                if let Err(error) = send_on(me, stream, queue, stop) {
                    debug!(%addr, %error, "outbound connection ended");
                }
            }
            Err(error) => debug!(%addr, %error, "connect failed"),
        }
        // What was queued for the dead connection is stale by now.
        while queue.try_recv().is_ok() {}
        std::thread::sleep(RECONNECT);
    }
}

fn send_on(
    me: NodeId,
    stream: TcpStream,
    queue: &Receiver<Msg>,
    stop: &AtomicBool,
) -> std::io::Result<()> {
    stream.set_nodelay(true)?;
    socket2::SockRef::from(&stream).set_keepalive(true)?;
    let mut writer = BufWriter::with_capacity(256 << 10, stream);
    let mut buf = postcard::to_extend(&me, Vec::new()).map_err(invalid)?;
    write_frame(&mut writer, &buf)?;
    writer.flush()?;
    while !stop.load(Ordering::Relaxed) {
        let msg = match queue.recv_timeout(POLL) {
            Ok(msg) => msg,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => return Ok(()),
        };
        // Write what is queued, then flush once: one syscall per burst.
        let mut next = Some(msg);
        while let Some(msg) = next {
            buf.clear();
            buf = postcard::to_extend(&msg, buf).map_err(invalid)?;
            write_frame(&mut writer, &buf)?;
            next = queue.try_recv().ok();
        }
        writer.flush()?;
    }
    Ok(())
}

fn write_frame(writer: &mut impl Write, frame: &[u8]) -> std::io::Result<()> {
    let len = u32::try_from(frame.len())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "frame too large"))?;
    writer.write_all(&len.to_le_bytes())?;
    writer.write_all(frame)
}
