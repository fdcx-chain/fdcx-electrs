use anyhow::{Context, Result};
use crossbeam_channel::{bounded, select, unbounded, Receiver, Sender};
use rayon::prelude::*;

use std::{
    collections::hash_map::HashMap,
    io::{BufRead, BufReader, ErrorKind, Read, Write},
    iter::once,
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use crate::{
    config::Config,
    electrum::{Client, Rpc},
    metrics::{self, Metrics},
    note,
    signals::ExitError,
    thread::spawn,
};

/// One request line at most this long (a large transaction broadcast fits), a longer one ends the connection
const MAX_LINE: usize = 1 << 20;

/// Request lines waiting for the server loop, all connections together; a connection whose line does not fit
/// waits before reading more, so at most this many lines of MAX_LINE are held in memory
const MAX_WAITING: usize = 100;

/// Request lines of one connection waiting for their answers: its next line is read only when one is answered, so one
/// connection can not fill the lines of all (the explorer keeps at most 16 calls in flight on its one connection)
const MAX_WAITING_PER_CONN: usize = 16;

/// All answers of one round must reach the client within this time, else the client is disconnected
/// (each connection has its own writer thread: a client that does not read holds up only itself)
const SEND_TIMEOUT: Duration = Duration::from_secs(10);

/// Answers given to one connection's writer and not yet sent: a connection that lets more pile up is disconnected
/// (one answer of any size is always taken, the history of a big address can be longer)
const MAX_PENDING: usize = 32 << 20;

/// Answers not yet sent, all connections together: above it the connections holding the most are disconnected
/// (a client that reads its answers holds next to nothing)
const MAX_PENDING_ALL: usize = 256 << 20;

static PENDING_ALL: AtomicUsize = AtomicUsize::new(0);

/// Write all of `buf` before `deadline`; partial writes count against the same deadline.
fn write_before(stream: &mut TcpStream, mut buf: &[u8], deadline: Instant) -> std::io::Result<()> {
    while !buf.is_empty() {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(std::io::Error::new(
                ErrorKind::TimedOut,
                format!("client did not read its answers within {} s", SEND_TIMEOUT.as_secs()),
            ));
        }
        stream.set_write_timeout(Some(left))?;
        match stream.write(buf) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(n) => buf = &buf[n..],
            Err(e) if e.kind() == ErrorKind::Interrupted => (),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Bytes the answers take on the connection
fn answers_size(values: &[String]) -> usize {
    values.iter().map(|value| value.len() + 1).sum()
}

/// Writes one round of answers to the client before SEND_TIMEOUT
fn write_answers(id: usize, stream: &mut TcpStream, values: Vec<String>) -> Result<()> {
    let deadline = Instant::now() + SEND_TIMEOUT;
    for mut value in values {
        debug!("{}: send {}", id, value);
        value += "\n";
        write_before(stream, value.as_bytes(), deadline)
            .with_context(|| format!("failed to send response: {:?}", note::cut(&value)))?;
    }
    Ok(())
}

/// Writer thread of one connection. After a failed write the connection is shut down (its reading thread ends and
/// the server loop forgets it); answers still coming are only counted off. Ends when the server loop forgot it.
fn send_loop(id: usize, mut stream: TcpStream, answers: Receiver<Vec<String>>, pending: Arc<AtomicUsize>) {
    let mut failed = false;
    for values in answers.iter() {
        let size = answers_size(&values);
        if !failed {
            if let Err(e) = write_answers(id, &mut stream, values) {
                if note::due("send") {
                    error!("{}: disconnecting due to {:#}", id, e);
                }
                if let Err(e) = stream.shutdown(Shutdown::Both) {
                    if note::due("shutdown") {
                        warn!("{}: failed to shutdown TCP connection {}", id, e)
                    }
                }
                failed = true;
            }
        }
        pending.fetch_sub(size, Ordering::AcqRel);
        PENDING_ALL.fetch_sub(size, Ordering::AcqRel);
    }
}

struct Peer {
    id: usize,
    client: Client,
    stream: TcpStream,
    answers: Sender<Vec<String>>, // to this connection's writer thread
    pending: Arc<AtomicUsize>,    // bytes given to the writer thread and not yet sent
    tickets: Receiver<()>,        // one per request line read and not yet answered
}

impl Peer {
    fn new(id: usize, client: Client, stream: TcpStream, tickets: Receiver<()>) -> Result<Self> {
        let writer = stream.try_clone().context("failed to clone TCP stream")?;
        let (answers, answers_rx) = unbounded();
        let pending = Arc::new(AtomicUsize::new(0));
        let writer_pending = Arc::clone(&pending);
        spawn("send_loop", move || {
            send_loop(id, writer, answers_rx, writer_pending);
            Ok(())
        });
        Ok(Self {
            id,
            client,
            stream,
            answers,
            pending,
            tickets,
        })
    }

    /// Gives the answers to this connection's writer thread, the server loop does not wait for the client
    fn send(&mut self, values: Vec<String>) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        let size = answers_size(&values);
        let pending = self.pending.load(Ordering::Acquire);
        if pending > 0 && pending + size > MAX_PENDING {
            bail!("client did not read {} bytes of answers (at most {})", pending, MAX_PENDING);
        }
        self.pending.fetch_add(size, Ordering::AcqRel);
        PENDING_ALL.fetch_add(size, Ordering::AcqRel);
        if self.answers.send(values).is_err() {
            self.pending.fetch_sub(size, Ordering::AcqRel);
            PENDING_ALL.fetch_sub(size, Ordering::AcqRel);
            bail!("writer thread ended");
        }
        Ok(())
    }

    fn disconnect(self) {
        if let Err(e) = self.stream.shutdown(Shutdown::Both) {
            if note::due("shutdown") {
                warn!("{}: failed to shutdown TCP connection {}", self.id, e)
            }
        }
    }
}

pub fn run() -> Result<()> {
    let result = serve();
    if let Err(e) = &result {
        for cause in e.chain() {
            if cause.downcast_ref::<ExitError>().is_some() {
                info!("electrs stopped: {:?}", e);
                return Ok(());
            }
        }
    }
    result.context("electrs failed")
}

fn serve() -> Result<()> {
    let config = Config::from_args();
    let metrics = Metrics::new(config.monitoring_addr)?;

    let (server_tx, server_rx) = bounded(MAX_WAITING);
    if !config.disable_electrum_rpc {
        let listener = TcpListener::bind(config.electrum_rpc_addr)?;
        info!("serving Electrum RPC on {}", listener.local_addr()?);
        spawn("accept_loop", || accept_loop(listener, server_tx)); // detach accepting thread
    };

    let server_batch_size = metrics.histogram_vec(
        "server_batch_size",
        "# of server events handled in a single batch",
        "type",
        metrics::default_size_buckets(),
    );
    let duration = metrics.histogram_vec(
        "server_loop_duration",
        "server loop duration",
        "step",
        metrics::default_duration_buckets(),
    );
    let mut rpc = Rpc::new(&config, metrics)?;

    let mut peers = HashMap::<usize, Peer>::new();
    let mut synced = Instant::now();
    loop {
        // initial sync and compaction may take a few hours; requests that keep coming hold up the sync of new blocks
        // and mempool at most wait_duration
        while server_rx.is_empty() || synced.elapsed() >= config.wait_duration {
            let done = duration.observe_duration("sync", || rpc.sync().context("sync failed"))?; // sync a batch of blocks
            synced = Instant::now();
            peers = duration.observe_duration("notify", || notify_peers(&rpc, peers)); // peers are disconnected on error
            trim_pending(&mut peers);
            if !done {
                continue; // more blocks to sync
            }
            if config.sync_once {
                return Ok(()); // exit after initial sync is done
            }
            break;
        }
        duration.observe_duration("select", || -> Result<()> {
            select! {
                // Handle signals for graceful shutdown
                recv(rpc.signal().receiver()) -> result => {
                    result.context("signal channel disconnected")?;
                    rpc.signal().exit_flag().poll().context("RPC server interrupted")?;
                },
                // Handle Electrum RPC requests
                recv(server_rx) -> event => {
                    let first = once(event.context("server disconnected")?);
                    let rest = server_rx.iter().take(server_rx.len());
                    let events: Vec<Event> = first.chain(rest).collect();
                    server_batch_size.observe("recv", events.len() as f64);
                    duration.observe_duration("handle", || handle_events(&rpc, &mut peers, events));
                    trim_pending(&mut peers);
                },
                default(config.wait_duration) => (), // sync and update
            };
            Ok(())
        })?;
    }
}

/// Above MAX_PENDING_ALL the connections holding the most unsent answers are disconnected until the rest fits
fn trim_pending(peers: &mut HashMap<usize, Peer>) {
    let mut all = PENDING_ALL.load(Ordering::Acquire);
    while all > MAX_PENDING_ALL {
        let most = peers
            .values()
            .map(|peer| (peer.id, peer.pending.load(Ordering::Acquire)))
            .max_by_key(|(_, pending)| *pending);
        let (id, pending) = match most {
            Some((id, pending)) if pending > 0 => (id, pending),
            _ => break, // the rest belongs to connections already forgotten, their writers count it off
        };
        if note::due("pending") {
            warn!(
                "answers not yet read by clients passed {} bytes, {}: holding {} bytes, disconnected",
                MAX_PENDING_ALL, id, pending
            );
        }
        if let Some(peer) = peers.remove(&id) {
            peer.disconnect();
        }
        all = all.saturating_sub(pending);
    }
}

fn notify_peers(rpc: &Rpc, peers: HashMap<usize, Peer>) -> HashMap<usize, Peer> {
    peers
        .into_par_iter()
        .filter_map(|(_, mut peer)| match notify_peer(rpc, &mut peer) {
            Ok(()) => Some((peer.id, peer)),
            Err(e) => {
                if note::due("send") {
                    error!("failed to notify peer {}: {}", peer.id, e);
                }
                peer.disconnect();
                None
            }
        })
        .collect()
}

fn notify_peer(rpc: &Rpc, peer: &mut Peer) -> Result<()> {
    let notifications = rpc
        .update_client(&mut peer.client)
        .context("failed to generate notifications")?;
    peer.send(notifications)
        .context("failed to send notifications")
}

struct Event {
    peer_id: usize,
    msg: Message,
}

enum Message {
    New(TcpStream, Receiver<()>), // the connection and its tickets (one per line read and not yet answered)
    Request(String),
    Done,
}

fn handle_events(rpc: &Rpc, peers: &mut HashMap<usize, Peer>, events: Vec<Event>) {
    let mut events_by_peer = HashMap::<usize, Vec<Message>>::new();
    events
        .into_iter()
        .for_each(|e| events_by_peer.entry(e.peer_id).or_default().push(e.msg));
    for (peer_id, messages) in events_by_peer {
        handle_peer_events(rpc, peers, peer_id, messages);
    }
}

fn handle_peer_events(
    rpc: &Rpc,
    peers: &mut HashMap<usize, Peer>,
    peer_id: usize,
    messages: Vec<Message>,
) {
    let mut lines = vec![];
    let mut done = false;
    for msg in messages {
        match msg {
            Message::New(stream, tickets) => {
                debug!("{}: connected", peer_id);
                match Peer::new(peer_id, rpc.new_client(), stream, tickets) {
                    Ok(peer) => {
                        peers.insert(peer_id, peer);
                    }
                    // its reading thread ends at its next line (the tickets are gone with this connection)
                    Err(e) => {
                        if note::due("accept") {
                            warn!("{}: connection not taken: {:#}", peer_id, e);
                        }
                    }
                }
            }
            Message::Request(line) => lines.push(line),
            Message::Done => {
                done = true;
                break;
            }
        }
    }
    let result = match peers.get_mut(&peer_id) {
        Some(peer) => {
            let responses = rpc.handle_requests(&mut peer.client, &lines);
            // the lines are answered: their reading thread may read as many new ones
            for _ in 0..lines.len() {
                let _ = peer.tickets.try_recv();
            }
            peer.send(responses)
        }
        None => return, // unknown peer
    };
    if let Err(e) = result {
        if note::due("send") {
            error!("{}: disconnecting due to {}", peer_id, e);
        }
        peers.remove(&peer_id).unwrap().disconnect();
    } else if done {
        peers.remove(&peer_id); // already disconnected, just remove from peers' map
    }
}

fn accept_loop(listener: TcpListener, server_tx: Sender<Event>) -> Result<()> {
    for (peer_id, conn) in listener.incoming().enumerate() {
        // a failed accept (a client gone before it was taken, no free file handle) costs only that connection
        let stream = match conn {
            Ok(stream) => stream,
            Err(e) => {
                if note::due("accept") {
                    warn!("failed to accept a connection: {}", e);
                }
                std::thread::sleep(Duration::from_millis(100));
                continue;
            }
        };
        let tx = server_tx.clone();
        spawn("recv_loop", move || {
            let result = recv_loop(peer_id, &stream, tx);
            if let Err(e) = stream.shutdown(Shutdown::Read) {
                if note::due("shutdown") {
                    warn!("{}: failed to shutdown TCP receiving {}", peer_id, e)
                }
            }
            if let Err(e) = result {
                if note::due("recv") {
                    warn!("{:#}", e);
                }
            }
            Ok(())
        });
    }
    Ok(())
}

fn recv_loop(peer_id: usize, stream: &TcpStream, server_tx: Sender<Event>) -> Result<()> {
    let (tickets_tx, tickets_rx) = bounded(MAX_WAITING_PER_CONN);
    let msg = Message::New(stream.try_clone()?, tickets_rx);
    server_tx.send(Event { peer_id, msg })?;

    let result = recv_lines(peer_id, stream, &server_tx, &tickets_tx);

    // the server loop forgets the connection also when reading ended with an error
    debug!("{}: disconnected", peer_id);
    let msg = Message::Done;
    server_tx.send(Event { peer_id, msg })?;
    result
}

fn recv_lines(
    peer_id: usize,
    stream: &TcpStream,
    server_tx: &Sender<Event>,
    tickets: &Sender<()>,
) -> Result<()> {
    let mut reader = BufReader::new(stream);
    let mut first_line = true;
    loop {
        let mut buf = Vec::new();
        let read = (&mut reader)
            .take(MAX_LINE as u64 + 1)
            .read_until(b'\n', &mut buf)
            .with_context(|| format!("{}: recv failed", peer_id))?;
        if read == 0 {
            return Ok(()); // the client closed the connection
        }
        if buf.last() == Some(&b'\n') {
            buf.pop();
            if buf.last() == Some(&b'\r') {
                buf.pop();
            }
        } else if buf.len() > MAX_LINE {
            bail!("{}: request line over {} bytes, disconnected", peer_id, MAX_LINE);
        }
        let line = match String::from_utf8(buf) {
            Ok(line) => line,
            Err(_) if first_line => bail!("{}: first line is not text, maybe SSL sent to the plain port, disconnected", peer_id),
            Err(_) => bail!("{}: request line is not UTF-8, disconnected", peer_id),
        };
        debug!("{}: recv {}", peer_id, line);
        // waits while MAX_WAITING_PER_CONN lines of this connection are not answered yet
        tickets
            .send(())
            .map_err(|_| anyhow!("{}: connection already forgotten by the server", peer_id))?;
        let msg = Message::Request(line);
        server_tx.send(Event { peer_id, msg })?;
        first_line = false;
    }
}
