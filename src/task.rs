use std::{
    any::Any,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{self, AtomicU32},
    },
    task::{Context, RawWaker, Waker},
};

use crate::executor::ExecutorHandle;

mod waker {
    use std::{
        sync::Arc,
        task::{RawWaker, RawWakerVTable},
    };

    use crate::task::Task;

    type TaskPtr = *const ();

    const VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop);

    pub const fn vtable() -> &'static RawWakerVTable {
        &VTABLE
    }

    fn to_task(task_ptr: TaskPtr) -> Arc<Task> {
        unsafe { Arc::from_raw(task_ptr.cast()) }
    }

    fn clone(task_ptr: TaskPtr) -> RawWaker {
        let original_task = to_task(task_ptr);

        let cloned_task = original_task.clone();

        std::mem::forget(original_task);
        std::mem::forget(cloned_task);

        RawWaker::new(task_ptr, vtable())
    }

    fn wake(task_ptr: TaskPtr) {
        let task = to_task(task_ptr);

        let executor = task.executor.clone();

        executor.undertake(task);
    }

    fn wake_by_ref(task_ptr: TaskPtr) {
        let task = to_task(task_ptr);

        task.executor.undertake(task.clone());

        std::mem::forget(task);
    }

    fn drop(task_ptr: TaskPtr) {
        let _ = to_task(task_ptr);
    }
}

struct TaskState(AtomicU32);

impl TaskState {
    pub const IDLE: u32 = 0b0001;
    pub const RUNNING: u32 = 0b0010;
    pub const COMPLETED: u32 = 0b0100;
    pub const ABORTED: u32 = 0b1000;

    fn new() -> Self {
        Self(AtomicU32::new(Self::IDLE))
    }

    fn compare_and_swap(&self, cur: u32, new: u32) -> Result<u32, u32> {
        self.0.compare_exchange(
            cur,
            new,
            atomic::Ordering::AcqRel,
            atomic::Ordering::Acquire,
        )
    }

    fn make_completed(&self) {
        self.0.store(Self::COMPLETED, atomic::Ordering::Release);
    }

    fn is_completed(&self) -> bool {
        self.0.load(atomic::Ordering::Acquire) == Self::COMPLETED
    }

    fn make_aborted(&self) {
        self.0.store(Self::ABORTED, atomic::Ordering::Release);
    }

    fn is_aborted(&self) -> bool {
        self.0.load(atomic::Ordering::Acquire) == Self::ABORTED
    }
}

/// Root future does not return any value.
type RootFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

pub(self) type RawResult = Box<dyn Any + Send + 'static>;

/// A task will be dropped if no waker exists for it.
pub struct Task {
    // FIXME: Change Executor to Runtime.
    // Type is erased by dynamic dispatch.
    executor: ExecutorHandle,
    state: TaskState,
    future: Mutex<RootFuture>,

    /// Result slot is shared between task(root future) and join handle.
    result_slot: Arc<Mutex<Option<RawResult>>>,
    result_waker: Arc<Mutex<Option<Waker>>>,
}

impl Task {
    pub fn new<F>(future: F, executor: ExecutorHandle) -> Self
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let result_slot = Arc::new(Mutex::new(None));
        let result_waker = Arc::new(Mutex::new(None));

        let wrapped_future = Self::wrap_future(future, result_slot.clone(), result_waker.clone());

        let wrapped_futuer: RootFuture = Box::pin(wrapped_future);

        Task {
            state: TaskState::new(),
            future: Mutex::new(wrapped_futuer),
            executor,
            result_slot,
            result_waker: result_waker,
        }
    }

    pub fn waker(this: Arc<Self>) -> Waker {
        let task_ptr: *const () = Arc::into_raw(this).cast();

        let raw_waker = RawWaker::new(task_ptr, waker::vtable());

        unsafe { Waker::from_raw(raw_waker) }
    }

    pub fn is_runnable(&self) -> bool {
        !self.state.is_aborted() && !self.state.is_completed()
    }

    // SAFETY: This function must only be called when the task is not
    // being polled by another thread.
    pub fn poll(this: Arc<Self>) {
        let waker = Self::waker(Arc::clone(&this));

        let mut context = Context::from_waker(&waker);

        let mut future = this.future.try_lock().expect("Unexpected poisoned lock");

        // TODO: Handle panic in future properly.
        let _ = catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(&mut context)));
    }

    pub(self) fn result_slot(&self) -> Arc<Mutex<Option<RawResult>>> {
        Arc::clone(&self.result_slot)
    }

    pub(self) fn register_result_waker(&self, waker: Waker) {
        let mut result_waker = self.result_waker.lock().unwrap();

        *result_waker = Some(waker);
    }

    async fn wrap_future<F>(
        future: F,
        result_slot: Arc<Mutex<Option<RawResult>>>,
        result_waker: Arc<Mutex<Option<Waker>>>,
    ) where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let result = future.await;

        let mut slot = result_slot.lock().unwrap();

        println!("Task completed, storing result.");

        *slot = Some(Box::new(result));

        if let Some(waker) = result_waker.lock().unwrap().take() {
            println!("Waking up join handle.");
            waker.wake();
        }
    }
}

pub mod handle {
    use std::{
        marker::PhantomData,
        pin::Pin,
        sync::Arc,
        task::{Context, Poll},
    };

    use crate::task::Task;

    pub struct JoinHandle<T>
    where
        T: Send + 'static,
    {
        task: Arc<Task>,
        /// Type has been erased on task, so we just use PhantomData
        /// to save it.
        _p: PhantomData<T>,
    }

    impl<T> JoinHandle<T>
    where
        T: Send + 'static,
    {
        pub fn new(task: Arc<Task>) -> Self {
            Self {
                task,
                _p: PhantomData,
            }
        }
    }

    impl<T> Future for JoinHandle<T>
    where
        T: Send + 'static,
    {
        type Output = T;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            println!("JoinHandle polling for task result.");

            let result_slot = self.task.result_slot();

            let mut result_slot = result_slot.lock().unwrap();

            match result_slot.take() {
                Some(raw_result) => {
                    let result = *raw_result
                        .downcast::<T>()
                        .expect("Task result type mismatch");

                    println!("JoinHandle received result.");

                    Poll::Ready(result)
                }
                None => {
                    self.task.register_result_waker(cx.waker().clone());

                    println!("JoinHandle registered waker and pending.");

                    Poll::Pending
                }
            }
        }
    }
}

pub use handle::JoinHandle;
