use std::{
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

/// A task will be dropped if no waker exists for it.
pub struct Task {
    // Type is erased by dynamic dispatch.
    state: TaskState,
    future: Mutex<RootFuture>,
    executor: ExecutorHandle,
}

impl Task {
    pub fn new<F>(future: F, executor: ExecutorHandle) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let future: RootFuture = Box::pin(future);

        Self {
            state: TaskState::new(),
            future: Mutex::new(future),
            executor,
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

        let unwind_result = catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(&mut context)));

        // TODO: Handle panic in future properly.
        match unwind_result {
            Ok(_) => {}
            Err(_) => {}
        }
    }
}
