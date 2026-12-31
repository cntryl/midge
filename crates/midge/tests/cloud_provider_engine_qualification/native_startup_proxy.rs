//! Real native S3 requests forwarded to Sqrzl without fabricated outcomes.
//! Every client connection is closed after its response so every native request
//! reaches the request gate. Original signed headers and actual response bytes
//! are preserved. Do not log the buffered Authorization header.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const NAMESPACE: &str = "/NAMESPACE";
const LEASE: &str = "/midge_primary_lease.json";
const SOCKET_WAIT: Duration = Duration::from_secs(30);
/// How long a held request waits for the engine to give up on it. The open
/// budget ends it well before this; a request bounded only by the request limit
/// is still open here, gets its response, and fails the test.
pub const GIVE_UP_LIMIT: Duration = Duration::from_secs(12);
/// Two of these outlast the open budget; one alone does not.
const DISCOVERY_DELAY: Duration = Duration::from_millis(2_500);
/// Outlasts the open budget, and is well below the request limit.
const POST_OPEN_WAL_DELAY: Duration = Duration::from_millis(4_500);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DelayMode {
    Fast,
    DiscoveryPair,
    ConfirmedRecovery,
    PostOpenWalOnce,
    CommittedLeaseResponse,
}

/// How long the proxy keeps a request before it forwards it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hold {
    No,
    For(Duration),
    UntilClientCloses,
}

type Identity = [u8; 16];

/// The fields of a FORMAT 12 control record, in their encoded order.
type ControlRecord = (
    Identity,              // database
    Identity,              // namespace
    u64,                   // revision
    Identity,              // attempt
    u64,                   // epoch
    Identity,              // owner
    Option<Identity>,      // handoff
    Option<[u8; 32]>,      // recovering cache
    u64,                   // expiration in milliseconds
    serde::de::IgnoredAny, // selected ROOT
);

#[derive(Clone, Debug)]
pub struct LeasePutProof {
    pub epoch: u64,
    namespace: Identity,
    owner: Identity,
    expires: u64,
}

impl LeasePutProof {
    fn parse(request: &[u8]) -> Option<Self> {
        let header_end = request.windows(4).position(|bytes| bytes == b"\r\n\r\n")? + 4;
        // An 8 byte magic and a length precede the record. A checksum follows.
        let record = request[header_end..].get(12..)?;
        let record = record.get(..record.len().checked_sub(4)?)?;
        let (_, namespace, _, _, epoch, owner, _, _, expires, _): ControlRecord =
            rmp_serde::from_slice(record).ok()?;
        Some(Self {
            epoch,
            namespace,
            owner,
            expires,
        })
    }

    fn expired(&self) -> bool {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .is_ok_and(|now| now.as_millis() > u128::from(self.expires))
    }

    fn same_authority_owner(&self, other: &Self) -> bool {
        // A confirmed owner releases by clearing its name. Another owner would
        // have to advance the epoch.
        let released = self.expires == 0 && self.owner == [0; 16];
        self.epoch == other.epoch
            && self.namespace == other.namespace
            && (released || self.owner == other.owner)
    }
}

#[derive(Clone, Debug)]
pub struct RequestObservation {
    pub method: String,
    pub path: String,
    pub delayed: bool,
    pub started: Instant,
    pub completed: Instant,
    pub status: Option<u16>,
    pub client_cancelled: bool,
    pub response_written: bool,
    pub error: Option<String>,
    pub lease_put: Option<LeasePutProof>,
    pub condition: LeaseCondition,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseCondition {
    Create,
    Match,
    Unconditional,
}

pub struct Control {
    upstream: SocketAddr,
    mode: Mutex<DelayMode>,
    delayed_count: AtomicUsize,
    pub confirmed_lease_epoch: AtomicU64,
    observations: Mutex<Vec<RequestObservation>>,
    completed: Condvar,
    committed_lease: Mutex<Option<LeasePutProof>>,
    committed_response_hold: Mutex<bool>,
}

pub fn is_wal_upload(method: &str, path: &str) -> bool {
    method == "PUT" && path.contains("/wal/")
}

impl Control {
    pub fn set_mode(&self, mode: DelayMode) {
        *self.mode.lock().unwrap() = mode;
        self.delayed_count.store(0, Ordering::Release);
        self.confirmed_lease_epoch.store(0, Ordering::Release);
        self.release_committed_response();
    }

    fn hold(&self, method: &str, path: &str) -> Hold {
        if *self.mode.lock().unwrap() == DelayMode::PostOpenWalOnce {
            return if is_wal_upload(method, path)
                && self.delayed_count.fetch_add(1, Ordering::AcqRel) == 0
            {
                Hold::For(POST_OPEN_WAL_DELAY)
            } else {
                Hold::No
            };
        }
        if method != "HEAD" {
            return Hold::No;
        }
        match *self.mode.lock().unwrap() {
            DelayMode::Fast | DelayMode::CommittedLeaseResponse => Hold::No,
            DelayMode::DiscoveryPair => {
                if path.ends_with(NAMESPACE)
                    && self.delayed_count.fetch_add(1, Ordering::AcqRel) < 2
                {
                    Hold::For(DISCOVERY_DELAY)
                } else {
                    Hold::No
                }
            }
            DelayMode::ConfirmedRecovery => {
                // The writer has confirmed its own lease before it reads the
                // namespace again to recover the selected history.
                if path.ends_with(NAMESPACE)
                    && self.committed_lease().is_some()
                    && self.delayed_count.fetch_add(1, Ordering::AcqRel) == 0
                {
                    Hold::UntilClientCloses
                } else {
                    Hold::No
                }
            }
            DelayMode::PostOpenWalOnce => unreachable!("handled before catalog classification"),
        }
    }

    pub fn observations(&self) -> Vec<RequestObservation> {
        self.observations.lock().unwrap().clone()
    }

    pub fn wait_for_delayed_completion(&self, count: usize) -> bool {
        let (events, _) = self
            .completed
            .wait_timeout_while(self.observations.lock().unwrap(), SOCKET_WAIT, |events| {
                events.iter().filter(|event| event.delayed).count() < count
            })
            .unwrap();
        events.iter().filter(|event| event.delayed).count() >= count
    }

    pub fn wait_for_committed_response_completion(&self) -> bool {
        let is_committed_response = |event: &RequestObservation| {
            event.delayed
                && event.method == "PUT"
                && event.path.ends_with(LEASE)
                && event.condition == LeaseCondition::Create
                && event.status == Some(200)
        };
        let (events, _) = self
            .completed
            .wait_timeout_while(self.observations.lock().unwrap(), SOCKET_WAIT, |events| {
                !events.iter().any(is_committed_response)
            })
            .unwrap();
        events.iter().any(is_committed_response)
    }

    fn record(&self, observation: RequestObservation) {
        self.observations.lock().unwrap().push(observation);
        self.completed.notify_all();
    }

    pub fn committed_lease(&self) -> Option<LeasePutProof> {
        self.committed_lease.lock().unwrap().clone()
    }

    pub fn committed_response_is_held(&self) -> bool {
        *self.committed_response_hold.lock().unwrap() && self.committed_lease().is_some()
    }

    pub fn release_committed_response(&self) {
        *self.committed_response_hold.lock().unwrap() = false;
    }

    /// Keeps the response until the client gives up or the test releases it. A
    /// hold that runs out counts as released, so it cannot pass for one that
    /// lasted until the caller returned.
    fn hold_committed_response(&self, stream: &TcpStream) -> io::Result<()> {
        let held = || *self.committed_response_hold.lock().unwrap();
        if !wait_for_client_to_close(stream, held)? {
            self.release_committed_response();
        }
        Ok(())
    }

    fn should_hold_committed_response(&self, observation: &RequestObservation) -> bool {
        *self.mode.lock().unwrap() == DelayMode::CommittedLeaseResponse
            && observation.method == "PUT"
            && observation.path.ends_with(LEASE)
            && observation.condition == LeaseCondition::Create
            && self.delayed_count.fetch_add(1, Ordering::AcqRel) == 0
    }

    fn should_hold_readback(&self, observation: &RequestObservation) -> bool {
        *self.mode.lock().unwrap() == DelayMode::CommittedLeaseResponse
            && observation.method == "GET"
            && observation.path.ends_with(LEASE)
            && self.committed_response_is_held()
    }

    pub fn wait_for_conditional_cleanup(&self, committed: &LeasePutProof) -> bool {
        let is_cleanup = |observation: &RequestObservation| {
            observation.method == "PUT"
                && observation.path.ends_with(LEASE)
                && observation.condition == LeaseCondition::Match
                && observation.status == Some(200)
                && observation.response_written
                && observation.lease_put.as_ref().is_some_and(|released| {
                    released.expired() && released.same_authority_owner(committed)
                })
        };
        let (events, _) = self
            .completed
            .wait_timeout_while(self.observations.lock().unwrap(), SOCKET_WAIT, |events| {
                !events.iter().any(is_cleanup)
            })
            .unwrap();
        events.iter().any(is_cleanup)
    }
}

pub struct NativeStartupProxy {
    pub endpoint: String,
    pub control: Arc<Control>,
    stopping: Arc<AtomicBool>,
    accept_worker: Option<JoinHandle<()>>,
    request_workers: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl NativeStartupProxy {
    pub fn start(mode: DelayMode, upstream: SocketAddr) -> io::Result<Self> {
        // Explicit prerequisite: the caller must also invoke require_sqrzl
        // and create a unique bucket with the repository's signed helper.
        TcpStream::connect_timeout(&upstream, Duration::from_millis(200))?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        listener.set_nonblocking(true)?;
        let control = Arc::new(Control {
            upstream,
            mode: Mutex::new(mode),
            delayed_count: AtomicUsize::new(0),
            confirmed_lease_epoch: AtomicU64::new(0),
            observations: Mutex::new(Vec::new()),
            completed: Condvar::new(),
            committed_lease: Mutex::new(None),
            committed_response_hold: Mutex::new(mode == DelayMode::CommittedLeaseResponse),
        });
        let stopping = Arc::new(AtomicBool::new(false));
        let request_workers = Arc::new(Mutex::new(Vec::new()));
        let worker_control = Arc::clone(&control);
        let worker_stopping = Arc::clone(&stopping);
        let workers = Arc::clone(&request_workers);
        let accept_worker = std::thread::spawn(move || {
            while !worker_stopping.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let control = Arc::clone(&worker_control);
                        let worker = std::thread::spawn(move || handle_request(stream, &control));
                        workers.lock().unwrap().push(worker);
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) => panic!("native startup proxy accept: {error}"),
                }
            }
        });
        Ok(Self {
            endpoint,
            control,
            stopping,
            accept_worker: Some(accept_worker),
            request_workers,
        })
    }
}

impl Drop for NativeStartupProxy {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        if let Some(worker) = self.accept_worker.take() {
            worker.join().expect("startup proxy accept worker");
        }
        for worker in std::mem::take(&mut *self.request_workers.lock().unwrap()) {
            worker.join().expect("startup proxy request worker");
        }
    }
}

pub(crate) fn read_request(stream: &mut TcpStream) -> io::Result<(String, String, Vec<u8>)> {
    stream.set_nonblocking(false)?; // Accepted sockets inherit flags on some systems.
    stream.set_read_timeout(Some(SOCKET_WAIT))?;
    stream.set_write_timeout(Some(SOCKET_WAIT))?;
    let mut request = Vec::new();
    let mut buffer = [0u8; 4096];
    let header_end = loop {
        if let Some(index) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
            break index + 4;
        }
        let count = stream.read(&mut buffer)?;
        if count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "request header closed",
            ));
        }
        request.extend_from_slice(&buffer[..count]);
        if request.len() > 64 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "header exceeds fixture limit",
            ));
        }
    };
    let header = std::str::from_utf8(&request[..header_end])
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid request header"))?;
    let mut lines = header.split("\r\n");
    let mut first = lines.next().unwrap_or_default().split_whitespace();
    let method = first.next().unwrap_or_default().to_string();
    let path = first
        .next()
        .unwrap_or_default()
        .split('?')
        .next()
        .unwrap_or_default()
        .to_string();
    let mut length = 0;
    let mut forwarded = Vec::new();
    for line in header.split("\r\n").filter(|line| !line.is_empty()) {
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("connection") {
                continue;
            }
            if name.eq_ignore_ascii_case("transfer-encoding") {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "native fixture requires length-framed bodies",
                ));
            }
            if name.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse::<usize>().map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid content length")
                })?;
            }
        }
        forwarded.extend_from_slice(line.as_bytes());
        forwarded.extend_from_slice(b"\r\n");
    }
    forwarded.extend_from_slice(b"Connection: close\r\n\r\n");
    if length > 8 * 1024 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "body exceeds fixture limit",
        ));
    }
    while request.len() - header_end < length {
        let count = stream.read(&mut buffer)?;
        if count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "request body closed",
            ));
        }
        request.extend_from_slice(&buffer[..count]);
    }
    forwarded.extend_from_slice(&request[header_end..header_end + length]);
    Ok((method, path, forwarded))
}

fn client_closed(stream: &TcpStream) -> io::Result<bool> {
    stream.set_nonblocking(true)?;
    let result = match stream.peek(&mut [0u8; 1]) {
        Ok(0) => Ok(true),
        Ok(_) => Ok(false),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted
            ) =>
        {
            Ok(true)
        }
        Err(error) => Err(error),
    };
    stream.set_nonblocking(false)?;
    result
}

/// Waits while `held` until the client closes its connection. Bounded, so that
/// an engine that never gives up fails the test instead of hanging it.
fn wait_for_client_to_close(stream: &TcpStream, held: impl Fn() -> bool) -> io::Result<bool> {
    let until = Instant::now() + GIVE_UP_LIMIT;
    while held() && Instant::now() < until {
        if client_closed(stream)? {
            return Ok(true);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(false)
}

pub(crate) fn forward(request: &[u8], address: SocketAddr) -> io::Result<Vec<u8>> {
    let mut upstream = TcpStream::connect_timeout(&address, SOCKET_WAIT)?;
    upstream.set_read_timeout(Some(SOCKET_WAIT))?;
    upstream.set_write_timeout(Some(SOCKET_WAIT))?;
    upstream.write_all(request)?;
    let mut response = Vec::new();
    upstream.read_to_end(&mut response)?;
    Ok(response)
}

fn handle_request(mut stream: TcpStream, control: &Control) {
    let started = Instant::now();
    let Ok((method, path, request)) = read_request(&mut stream) else {
        return;
    };
    let hold = control.hold(&method, &path);
    match hold {
        Hold::No => {}
        Hold::For(delay) => std::thread::sleep(delay),
        Hold::UntilClientCloses => {
            let _ = wait_for_client_to_close(&stream, || true);
        }
    }
    let lease_put = (method == "PUT" && path.ends_with(LEASE))
        .then(|| LeasePutProof::parse(&request))
        .flatten();
    let mut observation = RequestObservation {
        method,
        path,
        delayed: hold != Hold::No,
        started,
        completed: Instant::now(),
        status: None,
        client_cancelled: false,
        response_written: false,
        error: None,
        lease_put,
        condition: if has_header(&request, "If-None-Match") {
            LeaseCondition::Create
        } else if has_header(&request, "If-Match") {
            LeaseCondition::Match
        } else {
            LeaseCondition::Unconditional
        },
    };
    if let Err(error) = serve_response(&mut stream, control, &request, &mut observation) {
        observation.error = Some(error.to_string());
    }
    observation.completed = Instant::now();
    control.record(observation);
}

fn has_header(request: &[u8], name: &str) -> bool {
    let Some(end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") else {
        return false;
    };
    std::str::from_utf8(&request[..end]).is_ok_and(|header| {
        header.lines().any(|line| {
            line.split_once(':')
                .is_some_and(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
        })
    })
}

fn serve_response(
    stream: &mut TcpStream,
    control: &Control,
    request: &[u8],
    observation: &mut RequestObservation,
) -> io::Result<()> {
    let hold_response = control.should_hold_committed_response(observation);
    if control.should_hold_readback(observation) {
        observation.delayed = true;
        control.hold_committed_response(stream)?;
    }
    if !hold_response && client_closed(stream)? {
        observation.client_cancelled = true;
        return Ok(());
    }
    let response = forward(request, control.upstream)?;
    observation.status = std::str::from_utf8(
        response
            .split(|byte| *byte == b'\n')
            .next()
            .unwrap_or_default(),
    )
    .ok()
    .and_then(|line| line.split_whitespace().nth(1))
    .and_then(|status| status.parse().ok());
    let created = observation.path.ends_with(LEASE)
        && observation.condition == LeaseCondition::Create
        && observation.status == Some(200);
    if created {
        (*control.committed_lease.lock().unwrap()).clone_from(&observation.lease_put);
    }
    if hold_response && created {
        observation.delayed = true;
        control.hold_committed_response(stream)?;
    }
    if client_closed(stream)? {
        observation.client_cancelled = true;
    } else {
        observation.response_written = stream.write_all(&response).is_ok();
        observation.client_cancelled = !observation.response_written;
    }
    Ok(())
}
