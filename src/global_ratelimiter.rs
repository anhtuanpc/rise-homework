use tokio::time::{sleep, Duration};
use governor::{Quota, RateLimiter};
use governor::state::{InMemoryState, NotKeyed};
use governor::clock::DefaultClock;
use std::num::NonZeroU32;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Global rate limiter for all background indexer tasks.
///
/// # Design goal
/// Ensures that all background requests (backfiller, shred listener, etc.)
/// never exceed the upstream rate limit, regardless of how fast requests return.
///
/// # Usage
/// Call `acquire().await` before every upstream request.
#[derive(Clone)]
pub struct GlobalRateLimiter {
    limiter: Arc<RateLimiter<NotKeyed, InMemoryState, DefaultClock>>,
    mutex: Arc<Mutex<()>>,
}

impl GlobalRateLimiter {
    /// Create a new global rate limiter with the given max requests per second.
    pub fn new(max_per_sec: u32) -> Self {
        let quota = Quota::per_second(NonZeroU32::new(max_per_sec).unwrap())
            .allow_burst(NonZeroU32::new(1).unwrap());
        let limiter = Arc::new(RateLimiter::direct_with_clock(quota, &DefaultClock::default()));
        let mutex = Arc::new(Mutex::new(()));
        Self { limiter, mutex }
    }

    /// Wait until a permit is available before sending a request.
    /// Wait until a permit is available before sending a request.
    /// Optionally sleep for a fixed interval after each request for sub-1 rps throttling.
    pub async fn acquire(&self) {
        let _guard = self.mutex.lock().await;
        self.limiter.until_ready().await;
        // Add a sleep here for sub-1 rps (e.g. 2s for 0.5 rps)
        sleep(Duration::from_millis(50)).await; // Change duration as needed
        // _guard is dropped here, so only one request at a time can pass
    }
}
