use std::{
    ops::Deref,
    sync::{Arc, LazyLock},
};

static CURRENT_RUNTIME: LazyLock<RuntimeHandle> = LazyLock::new(|| Runtime::new());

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

pub struct RuntimeHandleInner {}

struct Runtime {}

impl Runtime {
    pub fn new() -> RuntimeHandle {
        unimplemented!()
    }
}
