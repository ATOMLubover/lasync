use std::{
    cell::UnsafeCell,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc,
        atomic::{self, AtomicU32},
    },
    task::{Context, Poll, RawWaker, Waker},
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
        unsafe { Arc::from_raw(task_ptr as _) }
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

        let executor = task.executor.clone();

        executor.undertake(task.clone());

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

    fn is_completed(&self) -> bool {
        self.0.load(atomic::Ordering::Acquire) == Self::COMPLETED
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
    future: UnsafeCell<RootFuture>,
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
            future: UnsafeCell::new(future),
            executor,
        }
    }

    pub fn generate_waker(this: Arc<Self>) -> Waker {
        let task_ptr = Arc::into_raw(this) as *const ();

        let raw_waker = RawWaker::new(task_ptr, waker::vtable());

        unsafe { Waker::from_raw(raw_waker) }
    }

    pub fn poll(this: Arc<Self>) {
        // Acquire a CAS lock to run the future.
        match this
            .state
            .compare_and_swap(TaskState::IDLE, TaskState::RUNNING)
        {
            Ok(_) => {}
            Err(_) => {
                return;
            }
        }

        // Now we have exclusive right to run the future.

        let waker = Self::generate_waker(Arc::clone(&this));

        let mut context = Context::from_waker(&waker);

        let future = unsafe { &mut *this.future.get() };

        let catch_result = catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(&mut context)));

        match catch_result {
            Ok(poll_result) => match poll_result {
                Poll::Pending => {
                    match this
                        .state
                        .compare_and_swap(TaskState::RUNNING, TaskState::IDLE)
                    {
                        Ok(_) => {}
                        Err(_) => unreachable!(),
                    }
                }
                Poll::Ready(()) => {
                    match this
                        .state
                        .compare_and_swap(TaskState::RUNNING, TaskState::COMPLETED)
                    {
                        Ok(_) => {}
                        Err(_) => unreachable!(),
                    }
                }
            },
            Err(_) => {
                // TODO: Handle panic properly.
                match this
                    .state
                    .compare_and_swap(TaskState::RUNNING, TaskState::ABORTED)
                {
                    Ok(_) => {}
                    Err(_) => unreachable!(),
                }
            }
        }
    }
}

// FIXME: Should we really do this to make Arc<Task> Send?
unsafe impl Sync for Task {}
unsafe impl Send for Task {}
