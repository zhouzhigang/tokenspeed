// Copyright (c) 2026 LightSeek Foundation
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

//! The P/D control sockets: one PULL socket a rank's peers push to, and
//! PUSH sockets to the peers, one per endpoint (`DisaggManagerBase`).
//!
//! Each endpoint owns its own task and bounded queue, so a peer that
//! stopped answering delays nothing but its own messages. A shared queue
//! would stall every peer behind the dead one: a connection to a rank whose
//! process is gone retries until it is given up on, and the registrations
//! and manifests of the healthy ranks would wait behind it while their
//! rooms time out.
//!
//! Within one endpoint the queue stays strictly FIFO, and no message
//! overtakes another. The handshake depends on it: a room's pre-allocation
//! must reach a Prefill rank after the registration that named this rank's
//! cache, and its cancellation after the pre-allocation it retires.
//!
//! Every send is bounded by [`SEND_TIMEOUT`], connection included, so a
//! peer that accepts no bytes cannot pin a queue forever. A message the
//! peer did not take is dropped rather than retried here: whoever needs one
//! to arrive names the room it belongs to
//! ([`Sockets::send_for_room`]) and reads the rooms whose messages were
//! lost back from [`Sockets::take_undeliverable`].
//!
//! Socket I/O runs on a small Tokio runtime; the PD threads exchange
//! messages with it through channels.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc, Arc, Mutex,
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use tokio::{runtime::Runtime, time::timeout};
use zeromq::{PullSocket, PushSocket, Socket, SocketOptions, SocketRecv, SocketSend, ZmqMessage};

/// How long one control message may take to reach a peer, connecting
/// included. The peer's own queue is the only thing that waits for it.
const SEND_TIMEOUT: Duration = Duration::from_secs(2);

/// How long an endpoint that failed to take a message refuses the ones a
/// room is waiting on, rather than queueing them behind another connection
/// attempt: the room fails on the step that finds the peer gone instead of
/// on the next timeout.
const QUARANTINE: Duration = Duration::from_secs(1);

/// Control messages one endpoint may have waiting. A peer this far behind
/// is not keeping up with the scheduling loop, and queueing more would only
/// delay the failure its rooms have already earned.
const QUEUE_DEPTH: usize = 1024;

/// A socket failure at startup.
#[derive(Debug, thiserror::Error)]
pub enum NetError {
    /// A socket operation failed.
    #[error("zmq: {0}")]
    Zmq(#[from] zeromq::ZmqError),
    /// The runtime did not start.
    #[error("starting the PD socket runtime: {0}")]
    Runtime(#[from] std::io::Error),
    /// The bound endpoint carries no port.
    #[error("the bound endpoint {0} has no port")]
    Port(String),
}

/// A message that never reached its peer: the room that was waiting on it,
/// and the peer that did not take it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Undelivered {
    /// The room the message belonged to.
    pub room: u64,
    /// The peer's host.
    pub host: String,
    /// Its port.
    pub port: u16,
}

/// One control message on its way to a peer.
struct Message {
    frames: Vec<Bytes>,
    /// What to report when the message does not arrive; `None` for a
    /// message whose loss a later retry covers.
    tag: Option<Undelivered>,
}

/// Counts a message from the moment it is queued until the task is done
/// with it, so a peer is never forgotten with work outstanding.
struct Outstanding(Arc<AtomicUsize>);

impl Drop for Outstanding {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// How an endpoint has been answering.
#[derive(Default)]
struct Health {
    /// When it first failed to take a message after its last success;
    /// `None` once it takes one again.
    failing_since: Option<Instant>,
    /// Until when it is skipped after its most recent failure.
    blocked_until: Option<Instant>,
}

/// A peer's queue: the task that owns its PUSH socket, and how the peer has
/// been answering.
struct Endpoint {
    queue: tokio::sync::mpsc::Sender<Message>,
    health: Arc<Mutex<Health>>,
    /// Messages queued or being delivered. Counted when a message is
    /// queued, under the same lock a prune reads it, so there is no
    /// moment where work is outstanding but the peer looks idle.
    outstanding: Arc<AtomicUsize>,
    /// Set when the peer is forgotten. Closing the queue alone would let
    /// the task drain what is left, and a message sent to the peer's fresh
    /// queue could then overtake it.
    evicted: Arc<AtomicBool>,
}

impl Endpoint {
    /// Whether the endpoint is still within its quarantine.
    fn blocked(&self, now: Instant) -> bool {
        self.health
            .lock()
            .expect("the PD endpoint lock is poisoned")
            .blocked_until
            .is_some_and(|until| now < until)
    }
}

/// The control sockets of one rank.
pub struct Sockets {
    runtime: Runtime,
    endpoints: Mutex<HashMap<String, Endpoint>>,
    undeliverable: Arc<Mutex<Vec<Undelivered>>>,
    port: u16,
}

impl Sockets {
    /// Bind the PULL socket on `host` at a port the OS picks; every message
    /// it receives goes to `incoming`, frames in order.
    pub fn start(host: &str, incoming: mpsc::Sender<Vec<Bytes>>) -> Result<Self, NetError> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("ts-pd-net")
            .enable_all()
            .build()?;
        let address = if host.contains(':') {
            format!("tcp://[{host}]:0")
        } else {
            format!("tcp://{host}:0")
        };
        let (pull, port) = runtime.block_on(async {
            let mut pull = PullSocket::new();
            let bound = pull.bind(&address).await?.to_string();
            let port = bound
                .rsplit(':')
                .next()
                .and_then(|port| port.parse().ok())
                .ok_or(NetError::Port(bound.clone()))?;
            Ok::<_, NetError>((pull, port))
        })?;
        runtime.spawn(async move {
            let mut pull = pull;
            loop {
                match pull.recv().await {
                    Ok(message) => {
                        if incoming.send(message.into_vec()).is_err() {
                            return;
                        }
                    }
                    Err(error) => {
                        tracing::warn!(%error, "PD control socket closed");
                        return;
                    }
                }
            }
        });
        Ok(Self {
            runtime,
            endpoints: Mutex::new(HashMap::new()),
            undeliverable: Arc::new(Mutex::new(Vec::new())),
            port,
        })
    }

    /// The PULL socket's port.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Push `frames` to `host:port`; never waits. Returns whether the
    /// endpoint took them: a message another retry covers may be dropped.
    pub fn send(&self, host: &str, port: u16, frames: Vec<Bytes>) -> bool {
        self.push(host, port, Message { frames, tag: None })
    }

    /// Push `frames` that `room` depends on. A message the peer never took
    /// leaves `room` in [`Sockets::take_undeliverable`], whether it was
    /// refused here or dropped in flight, so the caller can fail the room
    /// instead of waiting for a transfer that cannot start.
    pub fn send_for_room(&self, host: &str, port: u16, room: u64, frames: Vec<Bytes>) -> bool {
        self.push(
            host,
            port,
            Message {
                frames,
                tag: Some(Undelivered {
                    room,
                    host: host.to_owned(),
                    port,
                }),
            },
        )
    }

    /// The messages that did not reach their peer since the last call. A
    /// room may repeat: every lost message reports it.
    pub fn take_undeliverable(&self) -> Vec<Undelivered> {
        std::mem::take(
            &mut *self
                .undeliverable
                .lock()
                .expect("the PD undeliverable lock is poisoned"),
        )
    }

    /// Since when the peer has taken nothing; `None` if it took this
    /// rank's last message, or if nothing has been sent to it yet.
    ///
    /// A peer whose process is gone refuses every message, and one that
    /// moved to a fresh port refuses them at the old one, so this is how
    /// long a peer has been provably out of reach of this rank.
    pub fn failing_since(&self, host: &str, port: u16) -> Option<Instant> {
        self.endpoints
            .lock()
            .expect("the PD endpoint lock is poisoned")
            .get(&address(host, port))?
            .health
            .lock()
            .expect("the PD endpoint lock is poisoned")
            .failing_since
    }

    /// Forget the peers nothing points at any more that are taking nothing
    /// anyway: a peer's task stops without sending what it had queued,
    /// which a later queue for the same address could otherwise overtake.
    ///
    /// A peer a request still names is kept, however long it has been
    /// failing. How long it has been out of reach is the evidence that
    /// room's pages are released on, and forgetting the peer would throw
    /// that evidence away and start the wait over.
    ///
    /// One that has taken every message it was given is kept as well,
    /// even once nothing names it. `outstanding == 0` says this rank
    /// finished sending, not that the peer finished reading: closing the
    /// socket while something it was sent is still unread, and then
    /// opening another to the same address, puts two connections in no
    /// order at all, and a registration that arrives late can supersede
    /// the cache identity that replaced it and refuse every room after.
    /// A peer that is failing has nothing pending to invert -- its socket
    /// is already gone and what was on it was reported lost -- so those
    /// are the ones collected. The cost is a parked task and an idle
    /// socket per rank that went away without ever failing a send, which
    /// is a trade against permanently refusing a live cache.
    pub fn prune(&self, in_use: impl IntoIterator<Item = (String, u16)>) {
        let keep: HashSet<String> = in_use
            .into_iter()
            .map(|(host, port)| address(&host, port))
            .collect();
        let mut endpoints = self
            .endpoints
            .lock()
            .expect("the PD endpoint lock is poisoned");
        let mut pruned = Vec::new();
        endpoints.retain(|endpoint, peer| {
            let failing = peer
                .health
                .lock()
                .expect("the PD endpoint lock is poisoned")
                .failing_since
                .is_some();
            // Nothing outstanding either: a message already queued or on
            // its way must not be abandoned, nor be left to land after a
            // later queue for the same address has started.
            let idle = peer.outstanding.load(Ordering::Acquire) == 0;
            if keep.contains(endpoint) || !failing || !idle {
                return true;
            }
            pruned.push(peer.evicted.clone());
            false
        });
        drop(endpoints);
        for evicted in &pruned {
            evicted.store(true, Ordering::Release);
        }
        if !pruned.is_empty() {
            tracing::debug!(count = pruned.len(), "forgot unreachable PD peers");
        }
    }

    /// Hand `message` to its endpoint's queue, starting the endpoint's task
    /// the first time it is used.
    fn push(&self, host: &str, port: u16, message: Message) -> bool {
        let endpoint = address(host, port);
        let now = Instant::now();
        let mut endpoints = self
            .endpoints
            .lock()
            .expect("the PD endpoint lock is poisoned");
        let entry = endpoints
            .entry(endpoint.clone())
            .or_insert_with(|| self.spawn(endpoint.clone()));
        // Only a message a room is waiting on is refused here. One that
        // nothing waits on, such as the failure notice a peer needs in
        // order to fail fast itself, is queued anyway: dropping it buys
        // nothing, and the queue's bound is what keeps a dead peer from
        // piling up.
        if message.tag.is_some() && entry.blocked(now) {
            tracing::debug!(endpoint, "a PD control message skipped a quarantined peer");
            self.report(message.tag);
            return false;
        }
        let message = match entry.queue.try_send(message) {
            Ok(()) => {
                entry.outstanding.fetch_add(1, Ordering::Release);
                return true;
            }
            Err(tokio::sync::mpsc::error::TrySendError::Full(message)) => {
                tracing::warn!(endpoint, "a PD peer's control queue is full");
                self.report(message.tag);
                return false;
            }
            // The task ended: only being forgotten closes the queue, and
            // that removes the entry, so this is a task that stopped on
            // its own, which it only does by panicking.
            Err(tokio::sync::mpsc::error::TrySendError::Closed(message)) => message,
        };
        tracing::error!(endpoint, "a PD peer's task stopped on its own");
        // Whatever it still had queued went with it and cannot be
        // reported now, but how long its peer has been out of reach is
        // evidence a room's pages are released on: a task that keeps
        // dying must not keep restarting that clock.
        let health = endpoints.get(&endpoint).map(|peer| peer.health.clone());
        let replacement = self.spawn_with(endpoint.clone(), health);
        let tag = message.tag.clone();
        let accepted = replacement.queue.try_send(message).is_ok();
        if accepted {
            replacement.outstanding.fetch_add(1, Ordering::Release);
        }
        endpoints.insert(endpoint, replacement);
        if !accepted {
            self.report(tag);
        }
        accepted
    }

    /// Start the task that owns one endpoint's PUSH socket.
    fn spawn(&self, endpoint: String) -> Endpoint {
        self.spawn_with(endpoint, None)
    }

    /// Start it keeping an earlier task's record of the peer, if there is
    /// one to keep.
    fn spawn_with(&self, endpoint: String, kept: Option<Arc<Mutex<Health>>>) -> Endpoint {
        let (queue, mut messages) = tokio::sync::mpsc::channel::<Message>(QUEUE_DEPTH);
        let health = kept.unwrap_or_else(|| Arc::new(Mutex::new(Health::default())));
        let reported = health.clone();
        let evicted = Arc::new(AtomicBool::new(false));
        let gone = evicted.clone();
        let outstanding = Arc::new(AtomicUsize::new(0));
        let counted = outstanding.clone();
        let undeliverable = self.undeliverable.clone();
        self.runtime.spawn(async move {
            let mut socket = None;
            let mut dropped: u64 = 0;
            while let Some(message) = messages.recv().await {
                // Dropped at the end of every path through this body, so
                // the count covers the delivery as well as the wait.
                let _outstanding = Outstanding(counted.clone());
                if gone.load(Ordering::Acquire) {
                    return;
                }
                let sent = timeout(
                    SEND_TIMEOUT,
                    deliver(&endpoint, &mut socket, &message.frames),
                )
                .await;
                let error = match sent {
                    Ok(Ok(())) => {
                        *reported.lock().expect("the PD endpoint lock is poisoned") =
                            Health::default();
                        continue;
                    }
                    Ok(Err(error)) => error,
                    Err(_) => format!("nothing went out within {SEND_TIMEOUT:?}"),
                };
                // The socket may be mid-handshake or mid-frame, and a
                // half-written multipart leaves the stream unusable, so
                // the next message starts from a fresh one.
                //
                // Replacing it is also the one place this rank can put two
                // connections to an address in no order: a message the
                // peer has not read yet stays on the old one while later
                // messages travel the new one. The peer supersedes a cache
                // identity by arrival, so a registration delayed that way
                // can supersede the one that replaced it. The protocol has
                // always done this on a send error; what the deadline adds
                // is a replacement while the connection is merely slow.
                // Ordering it properly needs a generation on the
                // registration, which the current frame set has no room
                // for: a rank that predates the extra frame rejects the
                // whole message, so it would have to go out the way the
                // cancellation does.
                socket = None;
                dropped += 1;
                let now = Instant::now();
                let mut health = reported.lock().expect("the PD endpoint lock is poisoned");
                health.failing_since.get_or_insert(now);
                health.blocked_until = Some(now + QUARANTINE);
                drop(health);
                let room = message.tag.as_ref().map(|tag| tag.room);
                if let Some(tag) = message.tag {
                    undeliverable
                        .lock()
                        .expect("the PD undeliverable lock is poisoned")
                        .push(tag);
                }
                tracing::warn!(
                    endpoint,
                    error,
                    dropped,
                    room,
                    "a PD control message did not go out"
                );
            }
        });
        Endpoint {
            queue,
            health,
            outstanding,
            evicted,
        }
    }

    /// Record that a message never left this rank.
    fn report(&self, tag: Option<Undelivered>) {
        if let Some(tag) = tag {
            self.undeliverable
                .lock()
                .expect("the PD undeliverable lock is poisoned")
                .push(tag);
        }
    }
}

impl Drop for Sockets {
    fn drop(&mut self) {
        // Let queued messages (a failure notice) leave before the sockets
        // close.
        self.runtime
            .block_on(async { tokio::time::sleep(Duration::from_millis(50)).await });
    }
}

/// Send one message's frames, connecting the socket the first time. The
/// caller bounds the whole call, so neither step needs its own deadline;
/// the connect timeout only keeps a cancelled attempt from retrying on.
async fn deliver(
    endpoint: &str,
    socket: &mut Option<PushSocket>,
    frames: &[Bytes],
) -> Result<(), String> {
    let message = ZmqMessage::try_from(frames.to_vec())
        .map_err(|_| "a PD control message has no frames".to_owned())?;
    if socket.is_none() {
        let mut options = SocketOptions::default();
        options.connect_timeout(SEND_TIMEOUT);
        let mut push = PushSocket::with_options(options);
        push.connect(endpoint)
            .await
            .map_err(|error| error.to_string())?;
        *socket = Some(push);
    }
    socket
        .as_mut()
        .expect("connected above")
        .send(message)
        .await
        .map_err(|error| error.to_string())
}

/// `tcp://host:port`, with an IPv6 host in brackets.
fn address(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("tcp://[{host}]:{port}")
    } else {
        format!("tcp://{host}:{port}")
    }
}

/// An ASCII frame.
pub fn ascii(value: impl ToString) -> Bytes {
    Bytes::from(value.to_string())
}

/// A canonical unsigned ASCII integer frame (`_bounded_ascii_uint`).
pub fn parse_uint(frame: &[u8], maximum: u64) -> Option<u64> {
    let digits = maximum.to_string().len();
    if frame.is_empty()
        || frame.len() > digits
        || !frame.iter().all(u8::is_ascii_digit)
        || (frame.len() > 1 && frame[0] == b'0')
    {
        return None;
    }
    let value: u64 = std::str::from_utf8(frame).ok()?.parse().ok()?;
    (value <= maximum).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The rooms a batch of undelivered messages names.
    fn rooms(lost: Vec<Undelivered>) -> Vec<u64> {
        lost.into_iter().map(|lost| lost.room).collect()
    }

    /// A port nothing listens on: a connection there is refused at once.
    fn closed_port() -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        port
    }

    fn receiver() -> (Sockets, mpsc::Receiver<Vec<Bytes>>) {
        let (incoming, received) = mpsc::channel();
        (Sockets::start("127.0.0.1", incoming).unwrap(), received)
    }

    fn sender() -> Sockets {
        let (unused, never) = mpsc::channel();
        std::mem::forget(never);
        Sockets::start("127.0.0.1", unused).unwrap()
    }

    #[test]
    fn a_pushed_message_reaches_the_pull_socket() {
        let (receiver, received) = receiver();
        let sender = sender();
        assert!(sender.send(
            "127.0.0.1",
            receiver.port(),
            vec![ascii(7), Bytes::from_static(b"x")],
        ));
        let frames = received.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(frames, [Bytes::from_static(b"7"), Bytes::from_static(b"x")]);
        assert_eq!(sender.failing_since("127.0.0.1", receiver.port()), None);
    }

    /// The regression this module exists for: a peer that is gone must not
    /// delay the messages of the peers that are up.
    #[test]
    fn an_unreachable_peer_does_not_delay_a_healthy_one() {
        let (receiver, received) = receiver();
        let sender = sender();
        let dead = closed_port();
        for room in 0..8 {
            sender.send_for_room("127.0.0.1", dead, room, vec![ascii(room)]);
        }
        let queued = Instant::now();
        assert!(sender.send("127.0.0.1", receiver.port(), vec![ascii(99)]));
        let frames = received.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(frames, [Bytes::from_static(b"99")]);
        // One shared queue would hold this behind all eight dead sends,
        // which the receive above would already have timed out on. The
        // bound is generous on purpose: it is here to catch a return to
        // one queue, not to measure a loopback handshake on a busy
        // machine.
        assert!(
            queued.elapsed() < 4 * SEND_TIMEOUT,
            "the healthy peer waited {:?}",
            queued.elapsed()
        );
    }

    #[test]
    fn one_peers_messages_keep_their_order() {
        let (receiver, received) = receiver();
        let sender = sender();
        for step in 0..16u64 {
            assert!(sender.send("127.0.0.1", receiver.port(), vec![ascii(step)]));
        }
        for step in 0..16u64 {
            let frames = received.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_eq!(frames, [ascii(step)]);
        }
    }

    #[test]
    fn a_lost_message_names_its_room_and_quarantines_the_peer() {
        let sender = sender();
        let dead = closed_port();
        assert!(sender.send_for_room("127.0.0.1", dead, 7, vec![ascii(7)]));
        let deadline = Instant::now() + 4 * SEND_TIMEOUT;
        let mut reported = Vec::new();
        while reported.is_empty() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
            reported = rooms(sender.take_undeliverable());
        }
        assert_eq!(reported, [7]);
        // Named with its peer, so a route can be invalidated even once the
        // room itself has been forgotten.
        assert!(!sender.send_for_room("127.0.0.1", dead, 9, vec![ascii(9)]));
        assert_eq!(
            sender.take_undeliverable(),
            [Undelivered {
                room: 9,
                host: "127.0.0.1".to_owned(),
                port: dead,
            }]
        );
        // The peer is provably out of reach, which is what lets a room's
        // pages go back without its stop acknowledgment.
        assert!(sender.failing_since("127.0.0.1", dead).is_some());
        // Quarantined: the next room is refused here instead of waiting for
        // another connection attempt to be given up on.
        assert!(!sender.send_for_room("127.0.0.1", dead, 8, vec![ascii(8)]));
        assert_eq!(rooms(sender.take_undeliverable()), [8]);
    }

    #[test]
    fn a_peer_with_work_queued_is_not_forgotten() {
        let sender = sender();
        let dead = closed_port();
        // Each message occupies the task for a whole deadline, so the rest
        // are still queued when the first one is given up on.
        for room in 1..=3 {
            assert!(sender.send_for_room("127.0.0.1", dead, room, vec![ascii(room)]));
        }
        let deadline = Instant::now() + 8 * SEND_TIMEOUT;
        let mut reported = Vec::new();
        while reported.is_empty() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
            reported.extend(rooms(sender.take_undeliverable()));
        }
        assert_eq!(reported, [1], "the first message must be given up on");
        // Nothing points at it and it is taking nothing, but it still has
        // work: forgetting it would abandon messages their rooms are
        // waiting to hear about.
        sender.prune([]);
        assert!(sender.failing_since("127.0.0.1", dead).is_some());
        while reported.len() < 3 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
            reported.extend(rooms(sender.take_undeliverable()));
        }
        assert_eq!(reported, [1, 2, 3]);
        // Idle and empty now: nothing is lost by forgetting it. The last
        // report is published just before the task lets go of it, so this
        // takes one prune or two.
        while sender.failing_since("127.0.0.1", dead).is_some() && Instant::now() < deadline {
            sender.prune([]);
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(sender.failing_since("127.0.0.1", dead), None);
    }

    #[test]
    fn a_peer_nothing_points_at_is_forgotten_once_it_takes_nothing() {
        let sender = sender();
        let dead = closed_port();
        assert!(sender.send_for_room("127.0.0.1", dead, 1, vec![ascii(1)]));
        let deadline = Instant::now() + 4 * SEND_TIMEOUT;
        while sender.take_undeliverable().is_empty() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        // How long it has been out of reach is the evidence a room's pages
        // are released on, so a peer a request still names is kept.
        sender.prune([("127.0.0.1".to_owned(), dead)]);
        assert!(sender.failing_since("127.0.0.1", dead).is_some());
        // The report is published just before the task lets go of the
        // message, so this takes one prune or two.
        while sender.failing_since("127.0.0.1", dead).is_some() && Instant::now() < deadline {
            sender.prune([]);
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(sender.failing_since("127.0.0.1", dead), None);
    }

    #[test]
    fn a_peer_that_answers_is_kept_by_a_prune() {
        let (receiver, received) = receiver();
        let sender = sender();
        assert!(sender.send("127.0.0.1", receiver.port(), vec![ascii(1)]));
        received.recv_timeout(Duration::from_secs(10)).unwrap();
        // Finishing the sending is not the peer finishing the reading:
        // replacing this socket could let a later message overtake one it
        // has not read, so a peer that takes what it is given is kept.
        sender.prune([]);
        assert_eq!(sender.failing_since("127.0.0.1", receiver.port()), None);
        assert!(sender.send("127.0.0.1", receiver.port(), vec![ascii(2)]));
        assert_eq!(
            received.recv_timeout(Duration::from_secs(10)).unwrap(),
            [ascii(2)]
        );
    }

    #[test]
    fn unsigned_frames_are_canonical() {
        assert_eq!(parse_uint(b"42", 100), Some(42));
        assert_eq!(parse_uint(b"042", 100), None);
        assert_eq!(parse_uint(b"101", 100), None);
        assert_eq!(parse_uint(b"", 100), None);
        assert_eq!(parse_uint(b"4a", 100), None);
    }

    #[test]
    fn an_ipv6_host_is_bracketed_once() {
        assert_eq!(address("::1", 7), "tcp://[::1]:7");
        assert_eq!(address("[::1]", 7), "tcp://[::1]:7");
        assert_eq!(address("127.0.0.1", 7), "tcp://127.0.0.1:7");
    }
}
