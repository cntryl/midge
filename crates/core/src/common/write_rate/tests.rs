use super::*;
use std::io::Read;

struct FailingReader;

impl std::io::Read for FailingReader {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "source read failed",
        ))
    }
}

#[test]
fn should_release_slow_worker_promptly_when_hard_pressure_requires_progress() {
    // Arrange
    let urgent = Arc::new(AtomicBool::new(false));
    let limiter = Arc::new(BackgroundWriteLimiter::new(
        1,
        urgent.clone(),
        Arc::default(),
    ));
    let worker_limiter = limiter.clone();
    let worker = std::thread::spawn(move || worker_limiter.acquire(64 * 1024));
    let wait = Instant::now() + Duration::from_secs(2);
    while *limiter.next.lock().unwrap() <= Instant::now() {
        assert!(
            Instant::now() < wait,
            "worker must reserve its rate interval"
        );
        std::thread::yield_now();
    }

    // Act
    let released = Instant::now();
    urgent.store(true, Ordering::Release);
    worker.join().unwrap().unwrap();

    // Assert: the configured eighteen-hour byte allowance does not hold a
    // hard-stalled flush or shutdown drain hostage.
    assert!(released.elapsed() < Duration::from_secs(1));
}

#[test]
fn should_bound_each_source_read_when_caller_buffer_is_larger() {
    // Arrange
    let source = std::io::Cursor::new(vec![b'x'; 64 * 1024 + 1]);
    let mut reader = RateLimitedReader::new(source, None);
    let mut output = vec![0; 64 * 1024 + 1];

    // Act
    let returned = reader.read(&mut output).unwrap();

    // Assert
    assert_eq!(returned, 64 * 1024);
    assert!(output[..returned].iter().all(|byte| *byte == b'x'));
}

#[test]
fn should_charge_only_bytes_returned_when_reader_reaches_eof() {
    // Arrange
    let admitted = Arc::new(AtomicU64::new(0));
    let limiter = Arc::new(BackgroundWriteLimiter::new(
        u64::MAX,
        Arc::new(AtomicBool::new(false)),
        Arc::clone(&admitted),
    ));
    let mut reader = RateLimitedReader::new(std::io::Cursor::new(b"abc"), Some(limiter));
    let mut output = [0; 8];

    // Act
    let returned = reader.read(&mut output).unwrap();
    let eof = reader.read(&mut output).unwrap();

    // Assert
    assert_eq!(returned, 3);
    assert_eq!(&output[..returned], b"abc");
    assert_eq!(eof, 0);
    assert_eq!(admitted.load(Ordering::Relaxed), 3);
}

#[test]
fn should_preserve_source_error_when_limiter_is_configured() {
    // Arrange
    let admitted = Arc::new(AtomicU64::new(0));
    let limiter = Arc::new(BackgroundWriteLimiter::new(
        u64::MAX,
        Arc::new(AtomicBool::new(false)),
        Arc::clone(&admitted),
    ));
    let mut reader = RateLimitedReader::new(FailingReader, Some(limiter));

    // Act
    let error = reader.read(&mut [0; 8]).unwrap_err();

    // Assert
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(admitted.load(Ordering::Relaxed), 0);
}
