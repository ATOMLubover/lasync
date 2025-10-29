use std::{
    cmp::max,
    io,
    ops::Add,
    sync::{
        Arc, Mutex,
        atomic::{self, AtomicU32},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use crossbeam::channel::{Receiver, Sender};
use dashmap::DashMap;

use crate::time::clock::TimeEvent;

mod clock {
    use std::{cmp::Reverse, collections::BinaryHeap, time::Instant};

    #[derive(Clone, Copy, Hash, PartialEq, Eq)]
    pub struct Token(usize);

    impl Token {
        pub fn new(value: usize) -> Self {
            Self(value)
        }

        pub fn value(&self) -> usize {
            self.0
        }
    }

    pub struct TimeEvent {
        token: Token,
        deadline: Instant,
    }

    impl TimeEvent {
        pub fn new(token: Token, deadline: Instant) -> Self {
            Self { token, deadline }
        }

        pub fn token(&self) -> Token {
            self.token
        }

        pub fn deadline(&self) -> Instant {
            self.deadline
        }
    }

    impl PartialEq for TimeEvent {
        fn eq(&self, rhs: &Self) -> bool {
            self.deadline == rhs.deadline
        }
    }

    impl Eq for TimeEvent {}

    impl Ord for TimeEvent {
        fn cmp(&self, rhs: &Self) -> std::cmp::Ordering {
            self.deadline
                .cmp(&rhs.deadline)
                .then_with(|| self.token.value().cmp(&rhs.token.value()))
        }
    }

    impl PartialOrd for TimeEvent {
        fn partial_cmp(&self, rhs: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(rhs))
        }
    }

    pub struct Clock {
        heap: MinHeap<TimeEvent>,
    }

    impl Clock {
        pub fn new() -> Self {
            Self {
                heap: MinHeap::new(),
            }
        }

        pub fn push(&mut self, event: TimeEvent) {
            self.heap.data.push(Reverse(event));
        }

        pub fn peek(&self) -> Option<&TimeEvent> {
            self.heap.data.peek().map(|rev| &rev.0)
        }

        pub fn pop(&mut self) -> Option<TimeEvent> {
            self.heap.data.pop().map(|rev| rev.0)
        }
    }

    struct MinHeap<T>
    where
        T: Ord + PartialOrd,
    {
        data: BinaryHeap<Reverse<T>>,
    }

    impl<T> MinHeap<T>
    where
        T: Ord + PartialOrd,
    {
        fn new() -> Self {
            Self {
                data: BinaryHeap::new(),
            }
        }
    }
}

#[derive(Clone, Copy)]
struct TokenGenerator(usize);

impl TokenGenerator {
    fn new(initial: usize) -> Self {
        Self(initial)
    }

    fn next(&mut self) -> clock::Token {
        let curr = self.0;

        self.0 += 1;

        clock::Token::new(curr)
    }
}

pub struct DriverStatus(AtomicU32);

impl DriverStatus {
    pub const RUNNING: u32 = 0b0001;
    pub const SHUTDOWN: u32 = 0b0010;

    pub fn new() -> Self {
        Self(AtomicU32::new(Self::RUNNING))
    }

    pub fn is_running(&self) -> bool {
        self.0.load(atomic::Ordering::Acquire) == Self::RUNNING
    }

    pub fn make_shutdown(&self) {
        self.0.store(Self::SHUTDOWN, atomic::Ordering::Release);
    }

    pub fn is_shutdown(&self) -> bool {
        self.0.load(atomic::Ordering::Acquire) == Self::SHUTDOWN
    }

    pub fn compare_exchange(&self, cur: u32, new: u32) -> Result<u32, u32> {
        self.0.compare_exchange(
            cur,
            new,
            atomic::Ordering::AcqRel,
            atomic::Ordering::Acquire,
        )
    }
}

enum TimeMessage {
    // TODO: Currently, there is no way to unregister a timer.
    // The way unregistering timers is to invalidate the Waker,
    // whose `wake` method will do nothing if the timer is unregistered.
    // This is promised by the scheduler/executor.
    Register(Instant, std::task::Waker),
}

pub struct TimeHandle {
    time_sender: Sender<TimeMessage>,
    driver_status: Arc<DriverStatus>,
    driver_waker: Arc<mio::Waker>,
    thread_handle: Mutex<Option<JoinHandle<()>>>,
}

impl TimeHandle {
    pub fn new() -> Self {
        TimeDriver::construct()
    }

    pub fn register(&self, deadline: Instant, waker: std::task::Waker) {
        self.time_sender
            .send(TimeMessage::Register(deadline, waker))
            .unwrap();

        self.driver_waker.wake().unwrap();
    }

    /// SAFETY: `shutdown` must be called before dropping the `TimeHandle`.
    pub fn shutdown(self) {
        self.driver_status.make_shutdown();

        self.driver_waker.wake().unwrap();

        self.thread_handle
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .join()
            .unwrap();
    }
}

struct TimeDriver {
    status: Arc<DriverStatus>,

    poller: mio::Poll,
    events: mio::Events,
    waker: Arc<mio::Waker>,

    /// `0` is reserved for the `Waker` used to wake up the `TimeDriver`.
    token_generator: TokenGenerator,
    notifiers: DashMap<clock::Token, std::task::Waker>,

    clock: clock::Clock,
    time_receiver: Receiver<TimeMessage>,
}

impl TimeDriver {
    const MAX_EVENTS: usize = 1024;
    const MAX_TIME_EVENTS: usize = 1024;
    const MAX_TIMEOUT: Duration = Duration::from_millis(100);

    fn construct() -> TimeHandle {
        let poller = mio::Poll::new().unwrap();
        let events = mio::Events::with_capacity(Self::MAX_EVENTS);

        let waker = Arc::new(mio::Waker::new(poller.registry(), mio::Token(0)).unwrap());
        let waker_cloned = Arc::clone(&waker);

        let status = Arc::new(DriverStatus::new());
        let status_cloned = Arc::clone(&status);

        let (time_sender, time_receiver) = crossbeam::channel::bounded(Self::MAX_TIME_EVENTS);

        let mut driver = TimeDriver {
            status,
            poller,
            events,
            waker,
            token_generator: TokenGenerator::new(1),
            notifiers: DashMap::new(),
            clock: clock::Clock::new(),
            time_receiver,
        };

        let thread_handle = std::thread::spawn(move || {
            debug_assert!(driver.run().is_ok());
        });

        TimeHandle {
            time_sender: time_sender,
            driver_status: status_cloned,
            driver_waker: waker_cloned,
            thread_handle: Mutex::new(Some(thread_handle)),
        }
    }

    fn waker(&self) -> &mio::Waker {
        &self.waker
    }

    fn run(&mut self) -> io::Result<()> {
        while self.status.is_running() {
            let timeout = self.try_get_timeout();

            self.poller.poll(&mut self.events, timeout)?;

            self.try_pop_pasted();

            self.check_recv_events();
        }

        Ok(())
    }

    fn try_get_timeout(&self) -> Option<Duration> {
        let next_deadline = self.clock.peek().map(|event| event.deadline());

        next_deadline.map(|deadline| {
            let now = Instant::now();

            match deadline.checked_duration_since(now) {
                // A sub-millisecond duration is rounded up to 1 millisecond
                Some(duration) => max(duration, Duration::from_millis(1)),
                None => std::time::Duration::from_millis(0),
            }
        })
    }

    fn try_pop_pasted(&mut self) {
        // Wake and remove all expired time events.
        while let Some(peeked_event) = self.clock.peek() {
            let now = Instant::now();

            match peeked_event.deadline().checked_duration_since(now) {
                Some(_) => {
                    // Peeked time is not expired yet.
                    break;
                }
                None => {
                    let event = self.clock.pop().unwrap();

                    println!(
                        "TimeDriver timer expired for token {:?}.",
                        event.token().value()
                    );

                    if let Some(waker) = self.notifiers.remove(&event.token()).map(|entry| entry.1)
                    {
                        println!(
                            "TimeDriver waking timer with token {:?}.",
                            event.token().value()
                        );

                        waker.wake();
                    }
                }
            }
        }
    }

    fn register_timer(&mut self, time_event: TimeEvent, waker: std::task::Waker) {
        self.notifiers.insert(time_event.token(), waker);
        self.clock.push(time_event);
    }

    fn unregister_timer(&mut self, token: clock::Token) {
        self.notifiers.remove(&token);
    }

    fn check_recv_events(&mut self) {
        while let Ok(message) = self.time_receiver.try_recv() {
            let now = Instant::now();

            match message {
                TimeMessage::Register(deadline, waker) => {
                    match deadline.checked_duration_since(now) {
                        Some(_) => {
                            println!("TimeDriver received TimeMessage.");

                            let time_event =
                                clock::TimeEvent::new(self.token_generator.next(), deadline);

                            self.register_timer(time_event, waker);
                        }
                        None => {
                            println!("TimeDriver received TimeMessage with past deadline.");

                            // If the deadline has already passed, wake the waker immediately.
                            waker.wake();
                        }
                    }
                }
            }
        }
    }
}
