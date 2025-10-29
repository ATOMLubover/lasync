use std::{
    cell::LazyCell,
    ops::Deref,
    sync::{
        Arc, Mutex,
        atomic::{self, AtomicU32},
    },
    thread::JoinHandle,
    time::Duration,
};

use crossbeam::deque::{Steal, Stealer, Worker};

use crate::{
    runtime::{self, RuntimeHandle},
    task::Task,
};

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
    inner: Arc<ExecutorHandleInner>,
}

impl Deref for ExecutorHandle {
    type Target = ExecutorHandleInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

pub struct ExecutorHandleInner {
    local_queue: Mutex<Worker<Arc<Task>>>,
    local_stealer: Arc<Stealer<Arc<Task>>>,
    executor_state: Arc<ExecutorState>,
    thread_handle: Mutex<JoinHandle<()>>,
}

impl ExecutorHandleInner {
    pub fn undertake(&self, task: Arc<Task>) {
        if task.is_runnable() {
            // `local_queue` should not be subject to intense contention.
            self.local_queue.lock().unwrap().push(task);
        }
    }

    pub fn steal(&self) -> Steal<Arc<Task>> {
        self.local_stealer.steal()
    }

    pub fn local_queue(&self) -> &Mutex<Worker<Arc<Task>>> {
        &self.local_queue
    }

    pub fn is_shutdown(&self) -> bool {
        self.executor_state.is_shutdown()
    }

    pub fn shutdown(&self) {
        self.executor_state.make_shutdown();
    }
}

thread_local! {
    pub static CURRENT_EXECUTOR: LazyCell<ExecutorHandle> = LazyCell::new(|| {
        Executor::construct(runtime::current())
    });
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

        let local_queue = Worker::new_fifo();
        let local_stealer = Arc::new(local_queue.stealer());
        let local_stealer_cloned = Arc::clone(&local_stealer);

        let runtime_cloned = runtime.clone();

        let mut executor = Executor {
            executor_id,
            executor_state,
            local_stealer,
            runtime,
        };

        let thread_handle = std::thread::spawn(move || {
            executor.run();
        });

        let handle = ExecutorHandle {
            inner: Arc::new(ExecutorHandleInner {
                local_stealer: local_stealer_cloned,
                local_queue: Mutex::new(local_queue),
                executor_state: executor_state_cloned,
                thread_handle: Mutex::new(thread_handle),
            }),
        };

        // Register the executor on global runtime.
        runtime_cloned.register_executor(handle.clone());

        handle
    }

    fn run(&mut self) {
        while !self.executor_state.is_shutdown() {
            let task = match self.local_stealer.steal() {
                Steal::Success(task) => task,
                Steal::Retry => continue,
                Steal::Empty => {
                    //Self::try_park()
                    // TODO: implement work stealing from other executors.
                    std::thread::sleep(std::time::Duration::from_millis(10));
                    continue;
                }
            };

            if task.is_runnable() {
                Task::poll(task);
            }
        }
    }

    fn steal_task() -> Option<Arc<Task>> {
        todo!()
    }

    /// `try_park` attempts to park the executor if there is no work to do.
    /// It will first poll a timeout to wait for a while,
    /// and then recheck if there is any work to do before parking.
    /// If there is still no work, it will park the executor thread.
    ///
    /// As soon as it unparks, the function should return a task.
    fn try_park() -> Arc<Task> {
        // Try steal work for global queue or the local queue of
        // other executors'.
        if let Some(task) = Self::steal_task() {
            return task;
        }

        // Try a last time to get work from the local queue.
        // We hold the post end of `local_queue`, in case
        // an unexpected insert while parking.

        todo!()
    }
}
