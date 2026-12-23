//! The current temporary credential of a provider, and its refresh.
//!
//! - A credential is refreshed early, while it is still valid. That refresh
//!   runs on its own thread and requests go on with the current credential, so
//!   a slow or failing credential endpoint does not delay or fail them.
//! - The next early refresh starts at the earliest [`EARLY_REFRESH_INTERVAL`]
//!   after the last one ended.
//! - An expired credential is never returned. The request that needs a new one
//!   fetches it and gets the error if that fails.
//! - One refresh runs at a time. Requests that cannot go on without its result
//!   wait for it and share it, also when it is an error.

use super::rest::current_unix_secs;
use cntryl_midge_core::{MidgeError, MidgeResult};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// How long before its expiry a credential is due for a refresh.
const EARLY_REFRESH_WINDOW_SECS: u64 = 300;
const EARLY_REFRESH_INTERVAL: Duration = Duration::from_secs(30);

pub(super) trait Credential: Clone + Send + 'static {
    /// Unix time in seconds, or `None` for a credential that does not expire.
    fn expires_at(&self) -> Option<u64>;
}

#[derive(Clone)]
pub(super) struct CredentialCache<T> {
    shared: Arc<Shared<T>>,
}

struct Shared<T> {
    state: Mutex<State<T>>,
    refresh_ended: Condvar,
}

struct State<T> {
    current: Option<T>,
    refreshing: bool,
    /// Why the last refresh failed. Cleared when the next one starts.
    last_error: Option<String>,
    next_early_refresh: Option<Instant>,
}

impl<T: Credential> CredentialCache<T> {
    pub(super) fn new() -> Self {
        Self::with_current(None)
    }

    pub(super) fn with_current(current: Option<T>) -> Self {
        Self {
            shared: Arc::new(Shared {
                state: Mutex::new(State {
                    current,
                    refreshing: false,
                    last_error: None,
                    next_early_refresh: None,
                }),
                refresh_ended: Condvar::new(),
            }),
        }
    }

    /// The current credential, or a new one from `fetch` if there is none that
    /// is valid. `source` is cloned only for an early refresh.
    pub(super) fn get<S>(&self, source: &S, fetch: fn(&S) -> MidgeResult<T>) -> MidgeResult<T>
    where
        S: Clone + Send + 'static,
    {
        let mut state = self.shared.lock();
        let mut waited = false;
        loop {
            if let Some(credential) = state.valid(current_unix_secs()) {
                let credential = credential.clone();
                if state.early_refresh_is_due(&credential) {
                    let refresh = Refresh::start(&self.shared, &mut state);
                    drop(state);
                    refresh.spawn(source.clone(), fetch);
                }
                return Ok(credential);
            }
            if let Some(error) = state.last_error.as_ref().filter(|_| waited) {
                return Err(MidgeError::Internal(format!(
                    "credential refresh by another request failed: {error}"
                )));
            }
            if !state.refreshing {
                break;
            }
            state = self
                .shared
                .refresh_ended
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
            waited = true;
        }
        let refresh = Refresh::start(&self.shared, &mut state);
        drop(state);
        refresh.run(source, fetch)
    }

    /// Wait until no refresh is running.
    #[cfg(test)]
    pub(super) fn wait_for_refresh(&self) {
        let state = self.shared.lock();
        drop(
            self.shared
                .refresh_ended
                .wait_while(state, |state| state.refreshing)
                .unwrap_or_else(PoisonError::into_inner),
        );
    }
}

impl<T> Shared<T> {
    /// Every update leaves the state usable, so a panic elsewhere under the
    /// lock is no reason to refuse all later requests.
    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T: Credential> State<T> {
    fn valid(&self, now: u64) -> Option<&T> {
        self.current
            .as_ref()
            .filter(|credential| credential.expires_at().is_none_or(|expiry| now < expiry))
    }

    fn early_refresh_is_due(&self, credential: &T) -> bool {
        !self.refreshing
            && credential.expires_at().is_some_and(|expiry| {
                current_unix_secs() >= expiry.saturating_sub(EARLY_REFRESH_WINDOW_SECS)
            })
            && self
                .next_early_refresh
                .is_none_or(|due| due <= Instant::now())
    }
}

/// The one refresh that may run. Dropping it ends the refresh, whether it
/// succeeded, failed, panicked or never started.
struct Refresh<T> {
    shared: Arc<Shared<T>>,
}

impl<T: Credential> Refresh<T> {
    fn start(shared: &Arc<Shared<T>>, state: &mut State<T>) -> Self {
        state.refreshing = true;
        state.last_error = None;
        Self {
            shared: Arc::clone(shared),
        }
    }

    fn run<S>(self, source: &S, fetch: fn(&S) -> MidgeResult<T>) -> MidgeResult<T> {
        let result = fetch(source);
        let mut state = self.shared.lock();
        match &result {
            Ok(credential) => state.current = Some(credential.clone()),
            Err(error) => state.last_error = Some(error.to_string()),
        }
        drop(state);
        result
    }

    fn spawn<S: Send + 'static>(self, source: S, fetch: fn(&S) -> MidgeResult<T>) {
        let spawned = std::thread::Builder::new()
            .name("midge-credential-refresh".into())
            .spawn(move || {
                if let Err(error) = self.run(&source, fetch) {
                    tracing::warn!(
                        %error,
                        "early credential refresh failed; the current credential stays in use until it expires"
                    );
                }
            });
        if let Err(error) = spawned {
            tracing::warn!(%error, "early credential refresh could not start");
        }
    }
}

impl<T> Drop for Refresh<T> {
    fn drop(&mut self) {
        let mut state = self.shared.lock();
        state.refreshing = false;
        state.next_early_refresh = Instant::now().checked_add(EARLY_REFRESH_INTERVAL);
        drop(state);
        self.shared.refresh_ended.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::mpsc;

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct TestCredential {
        name: &'static str,
        expires_at: u64,
    }

    impl Credential for TestCredential {
        fn expires_at(&self) -> Option<u64> {
            Some(self.expires_at)
        }
    }

    /// A credential that expires `seconds` from now, or before now.
    fn credential(name: &'static str, seconds: i64) -> TestCredential {
        TestCredential {
            name,
            expires_at: current_unix_secs()
                .checked_add_signed(seconds)
                .expect("test expiry"),
        }
    }

    /// Counts its calls. Each call waits until `open` is set, or panics.
    #[derive(Clone)]
    struct Endpoint {
        calls: Arc<AtomicUsize>,
        open: Arc<(Mutex<bool>, Condvar)>,
        available: Arc<AtomicBool>,
    }

    impl Endpoint {
        fn new(open: bool, available: bool) -> Self {
            Self {
                calls: Arc::new(AtomicUsize::new(0)),
                open: Arc::new((Mutex::new(open), Condvar::new())),
                available: Arc::new(AtomicBool::new(available)),
            }
        }

        fn open(&self) {
            *self.open.0.lock().unwrap() = true;
            self.open.1.notify_all();
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }

        fn fetch(&self) -> MidgeResult<TestCredential> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let open = self.open.0.lock().unwrap();
            let (open, _) = self
                .open
                .1
                .wait_timeout_while(open, Duration::from_secs(5), |open| !*open)
                .unwrap();
            assert!(*open, "a request waited for the closed endpoint");
            drop(open);
            if self.available.load(Ordering::SeqCst) {
                Ok(credential("new", 3600))
            } else {
                Err(MidgeError::Internal("endpoint is throttled".into()))
            }
        }
    }

    #[test]
    fn should_space_refresh_attempts_when_early_refresh_fails() {
        // Arrange
        let current = credential("current", 200);
        let cache = CredentialCache::with_current(Some(current.clone()));
        let endpoint = Endpoint::new(true, false);

        // Act: only the first request starts a refresh, until its delay is over.
        let mut calls = Vec::new();
        for elapsed in [false, false, true, false] {
            if elapsed {
                cache.shared.lock().next_early_refresh = Some(Instant::now());
            }
            let used = cache.get(&endpoint, Endpoint::fetch).unwrap();
            assert_eq!(used, current);
            cache.wait_for_refresh();
            calls.push(endpoint.calls());
        }

        // Assert
        assert_eq!(calls, [1, 1, 2, 2]);
    }

    #[test]
    fn should_not_wait_for_early_refresh_when_credential_is_valid() {
        // Arrange: the endpoint does not answer until it is opened.
        let current = credential("current", 200);
        let cache = CredentialCache::with_current(Some(current.clone()));
        let endpoint = Endpoint::new(false, true);

        // Act
        let during = [(); 8].map(|()| cache.get(&endpoint, Endpoint::fetch).unwrap());
        endpoint.open();
        cache.wait_for_refresh();
        let after = cache.get(&endpoint, Endpoint::fetch).unwrap();

        // Assert
        assert!(during.iter().all(|used| *used == current));
        assert_eq!(after.name, "new");
        assert_eq!(endpoint.calls(), 1);
    }

    #[test]
    fn should_fetch_once_when_concurrent_requests_find_no_valid_credential() {
        for current in [None, Some(credential("expired", -1))] {
            // Arrange
            let cache = Arc::new(CredentialCache::with_current(current));
            let endpoint = Endpoint::new(false, true);
            let (sender, receiver) = mpsc::channel();

            // Act: every request arrives while the first fetch is still running.
            let requests = [(); 8].map(|()| {
                let (cache, endpoint) = (Arc::clone(&cache), endpoint.clone());
                let sender = sender.clone();
                std::thread::spawn(move || {
                    sender.send(()).unwrap();
                    cache.get(&endpoint, Endpoint::fetch)
                })
            });
            for _ in &requests {
                receiver.recv().unwrap();
            }
            endpoint.open();
            let used = requests.map(|request| request.join().unwrap().unwrap());

            // Assert
            assert!(used.iter().all(|credential| credential.name == "new"));
            assert_eq!(endpoint.calls(), 1);
        }
    }

    #[test]
    fn should_return_refresh_error_when_credential_has_expired() {
        // Arrange
        let cache = CredentialCache::with_current(Some(credential("expired", 0)));
        let endpoint = Endpoint::new(true, false);

        // Act: a request that needs a credential does not wait for the delay.
        let errors = [(); 2].map(|()| {
            cache
                .get(&endpoint, Endpoint::fetch)
                .expect_err("an expired credential must not be used")
                .to_string()
        });
        endpoint.available.store(true, Ordering::SeqCst);
        let recovered = cache.get(&endpoint, Endpoint::fetch).unwrap();

        // Assert
        assert!(errors.iter().all(|error| error.contains("throttled")));
        assert_eq!(recovered.name, "new");
        assert_eq!(endpoint.calls(), 3);
    }

    #[test]
    fn should_share_refresh_error_when_requests_wait_for_it() {
        // Arrange: another request's refresh is running and will fail.
        let cache = Arc::new(CredentialCache::<TestCredential>::new());
        let endpoint = Endpoint::new(true, false);
        let refresh = Refresh::start(&cache.shared, &mut cache.shared.lock());
        let waiting = {
            let (cache, endpoint) = (Arc::clone(&cache), endpoint.clone());
            std::thread::spawn(move || cache.get(&endpoint, Endpoint::fetch))
        };

        // Act: finish the refresh once the request waits, or before it looks.
        let failed = refresh.run(&endpoint, Endpoint::fetch);
        let shared = waiting.join().unwrap();

        // Assert
        for error in [failed, shared].map(|result| result.expect_err("endpoint is unavailable")) {
            assert!(error.to_string().contains("throttled"), "{error}");
        }
    }

    #[test]
    fn should_allow_another_refresh_when_one_panics() {
        // Arrange
        let cache = Arc::new(CredentialCache::<TestCredential>::new());
        let panicking = Arc::clone(&cache);
        std::thread::spawn(move || panicking.get(&(), |()| panic!("injected fetch panic")))
            .join()
            .expect_err("the fetch panics");

        // Act
        let used = cache.get(&(), |()| Ok(credential("new", 3600)));

        // Assert
        assert_eq!(used.unwrap().name, "new");
    }
}
