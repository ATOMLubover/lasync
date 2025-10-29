use std::{
    ops::Deref,
    pin::pin,
    sync::{Arc, LazyLock, Mutex},
    task::{Context, RawWaker},
};

use crate::{
    executor::{CURRENT_EXECUTOR, ExecutorHandle},
    task::{self, Task},
    time::TimeHandle,
};

static CURRENT_RUNTIME: LazyLock<RuntimeHandle> = LazyLock::new(|| Runtime::construct());

pub fn current() -> RuntimeHandle {
    CURRENT_RUNTIME.clone()
}

#[derive(Clone)]
pub struct RuntimeHandle {
    inner: Arc<RuntimeHandleInner>,
}

impl Deref for RuntimeHandle {
    type Target = RuntimeHandleInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

pub struct RuntimeHandleInner {
    executor_handles: Mutex<Vec<ExecutorHandle>>,
    time_handle: TimeHandle,
    // TODO: Add global task queue, which is used when
    // executor finds that its local queue is full and
    // tries to rearrange.
}

impl RuntimeHandleInner {
    pub fn block_on<F>(future: F) -> F::Output
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        use std::task::Poll;

        Self::enter();

        let parker = waker::ParkWaker::new();

        let waker = parker.clone().into_waker();
        let mut context = Context::from_waker(&waker);

        let executor = CURRENT_EXECUTOR.with(|cell| (*cell).clone());

        let task = Arc::new(Task::new(future, executor.clone()));

        // We do not poll the task here, but delegate it
        // to the excutor to do so.
        // We simply park the current thread until
        // the task is completed.

        let handle = task::JoinHandle::new(task.clone());

        executor.undertake(task);

        // FIXME: Avoid pin a large handle on stack.
        let mut handle = pin!(handle);

        loop {
            match handle.as_mut().poll(&mut context) {
                Poll::Ready(output) => {
                    // In case the task has finished so quickly.
                    return output;
                }
                Poll::Pending => {
                    parker.park();
                }
            }
        }
    }

    pub fn spawn<F>(future: F) -> task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        Self::enter();

        // FIXME: At current stage, this is equivalent to single-threaded executor.
        // Because other executors will not be called unless we use Runtime to
        // pick one of them.
        let executor = CURRENT_EXECUTOR.with(|cell| (*cell).clone());

        let task = Arc::new(Task::new(future, executor.clone()));

        executor.undertake(task.clone());

        task::JoinHandle::new(task.clone())
    }

    pub(crate) fn initialize() {
        Self::enter();

        let core_num = std::thread::available_parallelism().unwrap().get();

        // FIXME: Optimize stop-and-wait constructions.
        // Register all executors on runtime.
        for _ in 0..core_num {
            let join_handle = std::thread::spawn(|| {
                let _ = CURRENT_EXECUTOR;
            });

            join_handle.join().unwrap();
        }
    }

    /// Enter the runtime context.It makes sure that
    /// the CURRENT_RUNTIME is initialized.
    pub(crate) fn enter() {
        let _ = *CURRENT_RUNTIME;
    }

    pub(crate) fn register_executor(&self, executor: ExecutorHandle) {
        let mut executors = self.executor_handles.lock().unwrap();

        executors.push(executor);
    }

    /// Provide with a method to iterate through all other
    /// executors, from which stealed tasks are gotten.
    ///
    /// FIXME: is there any better way to avoid Mutex
    /// aquiry every peek?
    pub(crate) fn peek_executors(&self, index: usize) -> ExecutorHandle {
        let executors = self.executor_handles.lock().unwrap();

        executors[index % executors.len()].clone()
    }

    pub(crate) fn time_driver(&self) -> &TimeHandle {
        &self.time_handle
    }
}

/// TODO: Should we really need a seperate Runtime?
struct Runtime {}

impl Runtime {
    pub fn construct() -> RuntimeHandle {
        let time_handle = TimeHandle::new();

        RuntimeHandle {
            inner: Arc::new(RuntimeHandleInner {
                time_handle,
                executor_handles: Mutex::new(Vec::new()),
            }),
        }
    }
}

mod waker {
    use std::{
        sync::{
            Arc,
            atomic::{self, AtomicUsize},
        },
        task::{RawWaker, RawWakerVTable, Waker},
        thread::Thread,
    };

    pub struct ParkWaker {
        thread: Thread,
        state: AtomicUsize,
    }

    impl ParkWaker {
        const IDLE: usize = 0;
        const NOTIFIED: usize = 1;

        pub fn new() -> Arc<Self> {
            Arc::new(Self {
                thread: std::thread::current(),
                state: AtomicUsize::new(Self::IDLE),
            })
        }

        pub fn wake_thread(self: &Arc<Self>) {
            if self
                .state
                .compare_exchange(
                    Self::IDLE,
                    Self::NOTIFIED,
                    atomic::Ordering::AcqRel,
                    atomic::Ordering::Acquire,
                )
                .is_ok()
            {
                self.thread.unpark();
            }
        }

        pub fn park(&self) {
            if self.state.swap(Self::IDLE, atomic::Ordering::AcqRel) == Self::NOTIFIED {
                return;
            }

            std::thread::park();
        }

        pub fn into_waker(self: Arc<Self>) -> Waker {
            unsafe { Waker::from_raw(Self::raw_waker(self)) }
        }

        pub fn raw_waker(this: Arc<Self>) -> RawWaker {
            RawWaker::new(Arc::into_raw(this) as *const (), &RAW_WAKER_VTABLE)
        }
    }

    unsafe fn clone(data: *const ()) -> RawWaker {
        let park = unsafe { Arc::from_raw(data as *const ParkWaker) };
        let cloned = park.clone();

        std::mem::forget(park);

        ParkWaker::raw_waker(cloned)
    }

    unsafe fn wake(data: *const ()) {
        let park = unsafe { Arc::from_raw(data as *const ParkWaker) };

        park.wake_thread();
    }

    unsafe fn wake_by_ref(data: *const ()) {
        let park = unsafe { Arc::from_raw(data as *const ParkWaker) };

        park.wake_thread();

        std::mem::forget(park);
    }

    unsafe fn drop(data: *const ()) {
        let _ = unsafe { Arc::from_raw(data as *const ParkWaker) };
    }

    const RAW_WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop);
}

pub fn block_on<F>(future: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    RuntimeHandleInner::block_on(future)
}

pub fn spawn<F>(future: F) -> task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    RuntimeHandleInner::spawn(future)
}

#[cfg(test)]
mod test {
    use std::time::Duration;

    use crate::api::time::sleep;

    use super::*;

    #[test]
    fn test_runtime_concurrency() {
        let result = block_on(async {
            let task_1 = spawn(async {
                sleep(Duration::from_millis(1000)).await;
                println!("Task 1 completed.");
            });

            println!("Some work for task 2.");

            let task_3 = spawn(async {
                println!("This is task 3.");
                "result from task 3".to_string()
            });

            task_1.await;

            task_3.await
        });

        println!("Final result: {:?}", result);

        assert_eq!(result, "result from task 3".to_string());
    }
}
