use std::{
    cell::OnceCell,
    sync::{
        Arc,
        atomic::{self, AtomicU32},
    },
    thread::JoinHandle,
};

use crossbeam::deque::{Steal, Stealer, Worker};

use crate::{runtime::RuntimeHandle, task::Task};

pub struct ExecutorState(AtomicU32);

impl ExecutorState {
    const IDLE: u32 = 0;
    const PARKED: u32 = 1 << 31;
    const SHUTDOWN: u32 = 1 << 1;

    pub fn new() -> Self {
        Self(AtomicU32::new(0))
    }

    pub fn is_shutdown(&self) -> bool {
        (self.0.load(atomic::Ordering::Acquire) & Self::SHUTDOWN) != 0
    }

    pub fn make_shutdown(&self) {
        self.0.fetch_or(Self::SHUTDOWN, atomic::Ordering::AcqRel);
    }

    pub fn is_parked(&self) -> bool {
        (self.0.load(atomic::Ordering::Acquire) & Self::PARKED) != 0
    }

    pub fn make_parked(&self) {
        self.0.fetch_or(Self::PARKED, atomic::Ordering::AcqRel);
    }
}

#[derive(Clone)]
pub struct ExecutorHandle {
    local_runnable: Arc<Worker<Arc<Task>>>,
    local_stealer: Arc<Stealer<Arc<Task>>>,
    thread_handle: Arc<JoinHandle<()>>,
    executor_state: Arc<ExecutorState>,
}

impl ExecutorHandle {
    pub fn undertake(&self, task: Arc<Task>) {
        self.local_runnable.push(task);
    }

    pub fn steal(&self) -> Steal<Arc<Task>> {
        self.local_stealer.steal()
    }

    pub fn is_shutdown(&self) -> bool {
        self.executor_state.is_shutdown()
    }

    pub fn shutdown(&self) {
        self.executor_state.make_shutdown();
    }
}

enum ExecutorMessage {
    Undertake(Arc<Task>),
}

thread_local! {
    static CURRENT_EXECUTOR: OnceCell<Executor> = OnceCell::new();
}

static EXECUTOR_ID_COUNTER: AtomicU32 = AtomicU32::new(0);

struct Executor {
    runtime: RuntimeHandle,
    executor_id: u32,
    executor_state: Arc<ExecutorState>,
    local_stealer: Arc<Stealer<Arc<Task>>>,
}

impl Executor {
    const EXECUTOR_MESSAGE_CAPACITY: usize = 256;

    /// Constructs a new executor and spawns its dispatched thread.
    fn construct(runtime: RuntimeHandle) -> ExecutorHandle {
        let executor_id = EXECUTOR_ID_COUNTER.fetch_add(1, atomic::Ordering::SeqCst);

        let executor_state = Arc::new(ExecutorState::new());
        let executor_state_cloned = Arc::clone(&executor_state);

        let local_runnable = Worker::new_fifo();
        let local_stealer = Arc::new(local_runnable.stealer());
        let local_stealer_cloned = Arc::clone(&local_stealer);

        let mut executor = Executor {
            executor_id: executor_id,
            executor_state: executor_state,
            local_stealer,
            runtime,
        };

        let thread_handle = std::thread::spawn(move || {
            executor.run();
        });

        ExecutorHandle {
            local_stealer: local_stealer_cloned,
            local_runnable: Arc::new(local_runnable),
            thread_handle: Arc::new(thread_handle),
            executor_state: executor_state_cloned,
        }
    }

    fn run(&mut self) {
        while !self.executor_state.is_shutdown() {
            let task = match self.local_stealer.steal() {
                Steal::Success(task) => task,
                Steal::Retry => continue,
                Steal::Empty => {
                    self.try_park();
                    todo!()
                }
            };

            Task::poll(task);
        }
    }

    /// `try_park` attempts to park the executor if there is no work to do.
    /// It will first poll a timeout to wait for a while,
    /// and then recheck if there is any work to do before parking.
    /// If there is still no work, it will park the executor thread.
    fn try_park(&self) -> bool {
        todo!()
    }
}
