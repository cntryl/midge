//! The coordinator measures two independently fenced engine processes on the same host.
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MidgeError, OpenOptions, TransactionMode,
    WriteOptions, WriterHandoffConfig, WriterState, WriterStateChange,
};
use cntryl_stress::{ObservationDirection, ObservationUnit, StressContext};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TIMEOUT: Duration = Duration::from_secs(60);
// Five measured cntryl-stress samples qualify one hundred independent transfers.
const TRANSFERS: u32 = 20;
const ROWS: u32 = 65_536;
const BUCKET: &str = "handoff-qualification";

fn options(
    root: &Path,
    mode: &str,
    generation: u32,
    observer: mpsc::SyncSender<WriterStateChange>,
) -> OpenOptions {
    let builder = if mode == "local" {
        OpenOptions::local(root.join("database"))
    } else {
        let namespace = format!(
            "qualification/{}/",
            root.file_name().unwrap().to_str().unwrap()
        );
        let provider = std::env::var("SQRZL_SECRET_ACCESS_KEY").map_or_else(
            |_| CloudProviderConfig::sqrzl_s3(BUCKET),
            |secret| {
                CloudProviderConfig::s3_compatible_static(
                    BUCKET,
                    "http://127.0.0.1:9000",
                    "admin",
                    secret,
                )
            },
        );
        OpenOptions::cloud(
            root.join(format!("cache-{generation}")),
            CloudStorageLocation::new(provider, namespace),
        )
    };
    builder
        .writer_handoff(WriterHandoffConfig::new(generation.into()).state_observer(observer))
        .build()
        .unwrap()
}

fn write_options(mode: &str) -> WriteOptions {
    if mode == "cloud" {
        WriteOptions::cloud_async()
    } else {
        WriteOptions::buffered()
    }
}

fn seed(root: &Path, mode: &str) {
    #[cfg(feature = "sqrzl-tests")]
    if mode == "cloud" {
        cntryl_midge_storage::test_support::sqrzl::ensure_sqrzl_s3_bucket(BUCKET).unwrap();
    }
    let mut engine = Engine::open(options(root, mode, 0, mpsc::sync_channel(1).0)).unwrap();
    let mut random = 0x139d_d173_635e_cb2d_u64;
    for index in 0..4 {
        let cf = engine
            .create_column_family(&format!("load-{index}"))
            .unwrap();
        for start in (0..ROWS).step_by(512) {
            let mut batch = Vec::with_capacity(512);
            for key in start..start + 512 {
                let mut value = vec![0; 1024];
                for bytes in value.as_chunks_mut::<8>().0 {
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    bytes.copy_from_slice(&random.to_le_bytes());
                }
                batch.push((key.to_be_bytes(), value));
            }
            let deadline = Instant::now() + TIMEOUT;
            loop {
                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .unwrap();
                for (key, value) in &batch {
                    tx.put(key.to_vec(), value.clone(), None).unwrap();
                }
                match tx.commit(WriteOptions::best_effort()) {
                    Ok(()) => break,
                    Err(MidgeError::Busy(_)) if Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(MidgeError::WriteStall(_)) => {
                        assert!(engine.wait_for_write_stall_clear(cf.id(), TIMEOUT).unwrap());
                    }
                    Err(error) => panic!("seed: {error}"),
                }
            }
        }
        engine.flush_cf(&cf).unwrap();
    }
    engine.shutdown(TIMEOUT).unwrap();
}

fn micros(at: SystemTime) -> u64 {
    u64::try_from(at.duration_since(UNIX_EPOCH).unwrap().as_micros()).unwrap()
}

fn writes(engine: &Engine, id: u32, mode: &str, stop: &AtomicBool, ack: &mpsc::SyncSender<u64>) {
    let mut ordinal = 0_u32;
    while !stop.load(Ordering::Acquire) {
        let result = engine
            .begin_tx(id, TransactionMode::ReadWrite)
            .and_then(|mut tx| {
                tx.put(
                    (ordinal % ROWS).to_be_bytes().to_vec(),
                    vec![37; 1024],
                    None,
                )?;
                tx.commit(write_options(mode))
            });
        match result {
            Ok(()) => {
                if ordinal == 0 {
                    let _ = ack.try_send(micros(SystemTime::now()));
                }
                ordinal = ordinal.wrapping_add(1);
            }
            Err(MidgeError::Busy(_) | MidgeError::WriteStall(_)) => {
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(MidgeError::Fenced(_)) if engine.writer_state() == WriterState::Retired => break,
            Err(error) => panic!("writer {id}: {error}"),
        }
    }
}

pub(super) fn writer_process(args: &[String]) {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    let [root, mode, generation, action] = args else {
        panic!("writer process arguments")
    };
    let (observer, states) = mpsc::sync_channel(16);
    let opts = options(Path::new(root), mode, generation.parse().unwrap(), observer);
    let mut input = std::io::stdin().lock().lines();
    assert_eq!(input.next().unwrap().unwrap(), "start");
    let start = Instant::now();
    let (mut engine, preparation) = if action == "promote" {
        let prepared = Engine::prepare_replacement(opts, TIMEOUT).unwrap();
        let elapsed = start.elapsed().as_micros();
        (prepared.promote(TIMEOUT).unwrap(), elapsed)
    } else {
        (Engine::open(opts).unwrap(), 0)
    };
    let fallback =
        u32::from(cntryl_midge::__internal::diagnostics::handoff_cold_recovery_fallback(&engine));
    let stop = AtomicBool::new(false);
    let (ack, first) = mpsc::sync_channel(4);
    let closed_at = std::thread::scope(|threads| {
        for cf in engine
            .list_column_families()
            .unwrap()
            .into_iter()
            .filter(|cf| cf.name().starts_with("load-"))
        {
            let id = cf.id();
            let (engine, stop, ack) = (&engine, &stop, &ack);
            threads.spawn(move || writes(engine, id, mode, stop, ack));
        }
        let until = Instant::now() + TIMEOUT;
        let earliest = (0..4)
            .map(|_| {
                first
                    .recv_timeout(until.saturating_duration_since(Instant::now()))
                    .unwrap()
            })
            .min()
            .unwrap();
        println!("{earliest} {preparation} {fallback}");
        let command = input.next().transpose().unwrap();
        let stopped = match command.as_deref() {
            Some("retired") => {
                states
                    .try_iter()
                    .find(|event| event.state == WriterState::Draining)
                    .expect("admission closed")
                    .at
            }
            _ => SystemTime::now(),
        };
        stop.store(true, Ordering::Release);
        micros(stopped)
    });
    if engine.writer_state() != WriterState::Retired {
        engine.shutdown(TIMEOUT).unwrap();
    }
    drop(engine);
    println!("{closed_at}");
}

struct Process {
    child: Child,
    output: mpsc::Receiver<std::io::Result<String>>,
}
impl Drop for Process {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}
impl Process {
    fn spawn(root: &Path, mode: &str, generation: u32, action: &str) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .arg("--writer-process")
            .arg(root)
            .arg(mode)
            .arg(generation.to_string())
            .arg(action)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (lines, output) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if lines.send(line).is_err() {
                    break;
                }
            }
        });
        Self { child, output }
    }
    fn exchange<const N: usize>(&mut self, line: &str) -> [u64; N] {
        writeln!(self.child.stdin.as_mut().unwrap(), "{line}").unwrap();
        let response = self
            .output
            .recv_timeout(TIMEOUT * 3)
            .unwrap_or_else(|error| {
                panic!(
                    "writer response to {line}: {error}, exit {:?}",
                    self.child.try_wait()
                )
            })
            .unwrap();
        response
            .split_whitespace()
            .map(|field| field.parse().unwrap())
            .collect::<Vec<_>>()
            .try_into()
            .unwrap()
    }
    fn close(mut self, command: &str) -> u64 {
        let [closed] = self.exchange(command);
        assert!(self.child.wait().unwrap().success());
        closed
    }
}

pub(super) fn measure(ctx: &mut StressContext, mode: &str, handoff: bool) {
    let root = tempfile::tempdir().unwrap();
    seed(root.path(), mode);
    let mut owner = Process::spawn(root.path(), mode, 1, "open");
    let _: [u64; 3] = owner.exchange("start");
    let mut pauses = Vec::new();
    let mut preparation = Vec::new();
    let mut fallbacks = 0_u32;
    for generation in 2..TRANSFERS + 2 {
        let mut next = Process::spawn(
            root.path(),
            mode,
            generation,
            if handoff { "promote" } else { "open" },
        );
        let (closed, result) = if handoff {
            let result = next.exchange("start");
            (owner.close("retired"), result)
        } else {
            (owner.close("shutdown"), next.exchange("start"))
        };
        let [ack, prepared, fallback] = result;
        pauses.push(
            ack.checked_sub(closed)
                .expect("first ack follows closed admission"),
        );
        preparation.push(prepared);
        fallbacks += u32::try_from(fallback).unwrap();
        owner = next;
    }
    owner.close("shutdown");
    pauses.sort_unstable();
    preparation.sort_unstable();
    let scenario = if handoff {
        "writer_handoff"
    } else {
        "populated_reopen"
    };
    if handoff {
        ctx.record_external(
            format!("{scenario}_{mode}_preparation"),
            Duration::from_micros(preparation.iter().sum()),
            TRANSFERS.into(),
        );
        for &micros in &preparation {
            ctx.record_latency(Duration::from_micros(micros));
        }
    }
    ctx.record_external(
        format!("{scenario}_{mode}"),
        Duration::from_micros(pauses.iter().sum()),
        TRANSFERS.into(),
    );
    for &micros in &pauses {
        ctx.record_latency(Duration::from_micros(micros));
    }
    ctx.parameter("storage_mode", mode);
    ctx.parameter("writers", 4);
    ctx.parameter("populated_mib", 256);
    for (name, value) in [
        ("pause_p50_us", pauses[9]),
        ("pause_p95_us", pauses[18]),
        ("pause_p99_us", pauses[19]),
        ("preparation_p50_us", preparation[9]),
    ] {
        ctx.record_observation(
            name,
            Duration::from_micros(value).as_secs_f64() * 1e6,
            ObservationUnit::Microseconds,
            ObservationDirection::LowerIsBetter,
        );
    }
    ctx.record_observation(
        "cold_fallbacks",
        f64::from(fallbacks),
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    // Deferrals fail the healthy reference row immediately at promote().
    ctx.record_observation(
        "deferrals",
        0.,
        ObservationUnit::Count,
        ObservationDirection::Informational,
    );
    eprintln!("{scenario} {mode}: first-ack pause p50/p95/p99 = {}/{}/{} us; prep p50 = {} us; {fallbacks} fallbacks across {TRANSFERS}", pauses[9], pauses[18], pauses[19], preparation[9]);
    // The qualification threshold applies to the pooled latency distribution
    // for all five samples (100 transfers), which cntryl-stress reports.
}
