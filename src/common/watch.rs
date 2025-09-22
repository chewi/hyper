//! An SPSC broadcast channel.
//!
//! - The value can only be a `usize`.
//! - The consumer is only notified if the value is different.
//! - The value `0` is reserved for closed.

use atomic_waker::AtomicWaker;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::task;

type Value = usize;

pub(crate) const CLOSED: usize = 0;

pub(crate) fn channel(initial: Value) -> (Sender, Receiver) {
    debug_assert!(
        initial != CLOSED,
        "watch::channel initial state of 0 is reserved"
    );

    let shared = Arc::new(Shared {
        value: AtomicUsize::new(initial),
        waker: AtomicWaker::new(),
        dispatch_waker: AtomicWaker::new(),
    });

    (
        Sender {
            shared: shared.clone(),
        },
        Receiver { shared },
    )
}

pub(crate) struct Sender {
    shared: Arc<Shared>,
}

pub(crate) struct Receiver {
    shared: Arc<Shared>,
}

struct Shared {
    value: AtomicUsize,
    waker: AtomicWaker,
    // Waker that can be registered by the dispatcher so that
    // application-side WANT_READY notifications can directly wake
    // the dispatcher without racing receiver-load registration.
    dispatch_waker: AtomicWaker,
}

impl Sender {
    pub(crate) fn send(&mut self, value: Value) {
        if self.shared.value.swap(value, Ordering::SeqCst) != value {
            self.shared.waker.wake();
            // Wake any registered dispatch waker as well. This lets the
            // application-side poll (which calls send) directly wake the
            // dispatcher, avoiding races between receiver::load registration
            // and the send happening.
            self.shared.dispatch_waker.wake();
        }
    }
}

impl Drop for Sender {
    fn drop(&mut self) {
        self.send(CLOSED);
    }
}

impl Receiver {
    pub(crate) fn load(&mut self, cx: &mut task::Context<'_>) -> Value {
        self.shared.waker.register(cx.waker());
        self.shared.value.load(Ordering::SeqCst)
    }

    pub(crate) fn peek(&self) -> Value {
        self.shared.value.load(Ordering::Relaxed)
    }

    /// Register the given waker as the "dispatch waker", which will be
    /// woken when the Sender sends a new value (e.g. WANT_READY). This
    /// avoids a race where the application polls the body and sends WANT_READY
    /// before the dispatcher has registered its waker via `load`.
    pub(crate) fn register_dispatch_waker(&self, w: &task::Waker) {
        self.shared.dispatch_waker.register(w);
    }
}
