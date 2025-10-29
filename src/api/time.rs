use std::{
    pin::Pin,
    task::{Context, Poll},
    time::{Duration, Instant},
};

use crate::runtime;

struct Sleep {
    duration: Duration,
    spawned_time: Instant,
}

impl Sleep {
    pub fn new(duration: Duration) -> Self {
        Sleep {
            duration,
            spawned_time: Instant::now(),
        }
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        println!("Polling Sleep future.");

        match self.spawned_time.elapsed() >= self.duration {
            true => {
                println!("Sleep duration elapsed, completing future.");

                Poll::Ready(())
            }
            false => {
                println!("Sleep duration not yet elapsed, scheduling wakeup.");

                let deadline = Instant::now() + (self.duration - self.spawned_time.elapsed());

                // Spawn a timer task to wake up after the remaining duration
                runtime::current()
                    .time_driver()
                    .register(deadline, cx.waker().clone());

                Poll::Pending
            }
        }
    }
}

pub async fn sleep(duration: Duration) {
    Sleep::new(duration).await
}

#[cfg(test)]
mod test {
    use crate::runtime::RuntimeHandleInner;

    use super::*;

    #[test]
    fn test_sleep() {
        let start = Instant::now();

        RuntimeHandleInner::block_on(async {
            println!("Starting sleep test 1.");
            sleep(Duration::from_millis(100)).await;
            println!("Sleep 1 completed.");

            println!("Starting sleep test 2.");
            sleep(Duration::from_millis(100)).await;
            println!("Sleep 2 completed.");
        });

        let elapsed = start.elapsed();

        println!("Total elapsed time: {:?}", elapsed);

        assert!(elapsed < Duration::from_millis(230));
        assert!(elapsed > Duration::from_millis(199));
    }
}
