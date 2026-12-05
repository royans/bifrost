use rand::Rng;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct Backoff {
    min: Duration,
    max: Duration,
    current: Duration,
}

impl Backoff {
    pub fn new(min: Duration, max: Duration) -> Self {
        Self {
            min,
            max,
            current: min,
        }
    }

    pub fn reset(&mut self) {
        self.current = self.min;
    }

    pub fn next_delay(&mut self) -> Duration {
        let base = self.current;
        let next = (self.current.as_secs_f64() * 2.0).min(self.max.as_secs_f64());
        self.current = Duration::from_secs_f64(next);

        let jitter_factor: f64 = rand::thread_rng().gen_range(0.75..=1.25);
        Duration::from_secs_f64((base.as_secs_f64() * jitter_factor).min(self.max.as_secs_f64()))
    }
}
