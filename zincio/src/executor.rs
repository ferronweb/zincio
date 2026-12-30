//! Async runtime and task execution utilities.
//!
//! This module provides the core async runtime infrastructure:
//! - `Runtime`: the main async runtime that drives futures to completion.
//! - `spawn`: spawn a task on the current runtime.
//! - `spawn_blocking`: spawn a blocking task on the thread pool.
//! - `JoinHandle`: a handle to a spawned task that can be awaited.
//! - `current_driver`: get the driver for the current runtime.
//!
//! # Examples
//!
//! ```ignore
//! use zincio::RuntimeBuilder;
//!
//! let runtime = RuntimeBuilder::new().build().unwrap();
//! let value = runtime.block_on(async {
//!     // Spawn a task and await its result
//!     let handle = zincio::spawn(async { 42 });
//!     handle.await + 10
//! });
//! assert_eq!(value, 52);
//! ```
//!
//! # Implementation notes
//! - The runtime is single-threaded.
//! - Tasks are polled in batches for better performance.
//! - The runtime supports timers, blocking pools, and file I/O offloading via features.

use std::cell::{Cell, RefCell, UnsafeCell};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use crossbeam_queue::SegQueue;

#[cfg(feature = "blocking-default")]
use crate::blocking::DefaultBlockingThreadPool;
use crate::blocking::{BlockingThreadPool, SpawnBlockingError};
use crate::driver::{AnyDriver, AnyInterruptor};
#[cfg(feature = "process")]
use crate::process::{start_zombie_reaper, ZombieReaperMessage};
use crate::task::Task;
#[cfg(feature = "time")]
use crate::timer::Timer;

thread_local! {
    static CURRENT_RUNTIME: RefCell<Option<Rc<RuntimeInner>>> = const { RefCell::new(None) };
}

/// Internal state for a spawned task.
///
/// Stores the task's output and a waker to notify when the task completes.
struct JoinState<T> {
    output: Option<T>,
    waker: Option<Waker>,
    canceled: bool,
}

#[inline]
fn update_waker_slot(waiter_slot: &mut Option<Waker>, waker: &Waker) {
    if !waiter_slot
        .as_ref()
        .is_some_and(|waiter| waiter.will_wake(waker))
    {
        *waiter_slot = Some(waker.clone());
    }
}

struct SpawnFuture<F, T> {
    future: F,
    state: Rc<RefCell<JoinState<T>>>,
}

impl<F, T> Future for SpawnFuture<F, T>
where
    F: Future<Output = T>,
{
    type Output = ();

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: once `self` is pinned we never move `future`.
        let this = unsafe { self.get_unchecked_mut() };

        if this.state.borrow().canceled {
            return Poll::Ready(());
        }

        // SAFETY: `future` is pinned together with `self`.
        match unsafe { Pin::new_unchecked(&mut this.future) }.poll(cx) {
            Poll::Ready(output) => {
                let mut state = this.state.borrow_mut();
                state.output = Some(output);
                if let Some(waker) = state.waker.take() {
                    waker.wake();
                }
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Detached task wrapper, which saves one Rc+RefCell alloc per spawned tasks
/// for tasks that do not need to be joined.
struct DetachedFuture<F> {
    future: F,
}

impl<F> Future for DetachedFuture<F>
where
    F: Future,
{
    type Output = ();

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: once `self` is pinned we never move `future`.
        let this = unsafe { self.get_unchecked_mut() };
        // SAFETY: `future` is pinned together with `self`.
        match unsafe { Pin::new_unchecked(&mut this.future) }.poll(cx) {
            Poll::Ready(_) => Poll::Ready(()),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// A handle to a spawned asynchronous task.
///
/// This handle implements `Future` and can be `await`ed to retrieve the task's output.
/// It allows you to wait for a spawned task to complete and get its result.
///
/// # Examples
/// ```ignore
/// let handle = zincio::spawn(async { 42 });
/// let result = handle.await;  // result == 42
/// ```
pub struct JoinHandle<T> {
    state: Rc<RefCell<JoinState<T>>>,
}

impl<T> JoinHandle<T> {
    /// Creates a new `JoinHandle` with the given state.
    #[inline]
    fn new(state: Rc<RefCell<JoinState<T>>>) -> Self {
        Self { state }
    }

    /// Cancels the task associated with this handle.
    ///
    /// The task will be interrupted and not resumed.
    #[inline]
    pub fn cancel(self) {
        self.state.borrow_mut().canceled = true;
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = T;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.state.borrow_mut();
        if let Some(output) = state.output.take() {
            Poll::Ready(output)
        } else {
            update_waker_slot(&mut state.waker, cx.waker());
            Poll::Pending
        }
    }
}

struct BlockOnNotify {
    ready: AtomicBool,
    thread_id: std::thread::ThreadId,
    interruptor: AnyInterruptor,
    waiting: Arc<AtomicBool>,
    interrupt_pending: Arc<AtomicBool>,
}

impl BlockOnNotify {
    #[inline]
    fn new(
        interruptor: AnyInterruptor,
        waiting: Arc<AtomicBool>,
        interrupt_pending: Arc<AtomicBool>,
    ) -> Arc<Self> {
        Arc::new(Self {
            ready: AtomicBool::new(true),
            thread_id: std::thread::current().id(),
            interruptor,
            waiting,
            interrupt_pending,
        })
    }

    #[inline]
    fn is_ready(&self) -> bool {
        // Only ever read on the scheduler thread that owns this notify.
        self.ready.load(Ordering::Relaxed)
    }

    #[inline]
    fn take_ready(&self) -> bool {
        self.ready.swap(false, Ordering::AcqRel)
    }

    #[inline]
    fn waker(self: &Arc<Self>) -> Waker {
        Waker::from(self.clone())
    }
}

impl std::task::Wake for BlockOnNotify {
    #[inline]
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    #[inline]
    fn wake_by_ref(self: &Arc<Self>) {
        self.ready.store(true, Ordering::Release);

        if std::thread::current().id() != self.thread_id
            && self.waiting.load(Ordering::Acquire)
            && !self.interrupt_pending.swap(true, Ordering::AcqRel)
        {
            self.interruptor.interrupt();
        }
    }
}

struct CurrentRuntimeGuard;

impl CurrentRuntimeGuard {
    /// Enter a runtime, making it available for spawning tasks.
    ///
    /// Panics if called while already inside a runtime.
    #[inline]
    fn enter(runtime_inner: Rc<RuntimeInner>) -> Self {
        CURRENT_RUNTIME.with(|runtime| {
            let mut runtime = runtime.borrow_mut();
            assert!(
                !runtime.is_some(),
                "can't spawn a runtime inside another runtime"
            );

            *runtime = Some(runtime_inner);
        });

        Self
    }
}

impl Drop for CurrentRuntimeGuard {
    /// Exit the runtime, clearing the current runtime reference.
    #[inline]
    fn drop(&mut self) {
        CURRENT_RUNTIME.with(|runtime| {
            let mut runtime = runtime.borrow_mut();
            *runtime = None;
        });
    }
}

/// Get the I/O driver for the current runtime.
///
/// Returns `None` if called outside a runtime context.
pub(crate) fn current_driver() -> Option<Rc<AnyDriver>> {
    CURRENT_RUNTIME.with(|runtime| {
        let runtime = runtime.borrow();
        runtime
            .as_ref()
            .map(|runtime_inner| runtime_inner.driver.clone())
    })
}

/// Get the I/O driver for the current runtime
///
/// Returns `None` if called outside a runtime context or if runtime is already borrowed.
pub(crate) fn try_current_driver() -> Option<Rc<AnyDriver>> {
    CURRENT_RUNTIME.with(|runtime| {
        let runtime = runtime.try_borrow().ok()?;
        runtime
            .as_ref()
            .map(|runtime_inner| runtime_inner.driver.clone())
    })
}

/// Get the timer for the current runtime.
///
/// Returns `None` if called outside a runtime context or if timers are not enabled.
#[cfg(feature = "time")]
pub(crate) fn current_timer() -> Option<Rc<Timer>> {
    CURRENT_RUNTIME.with(|runtime| {
        let runtime = runtime.borrow();
        runtime.as_ref().map(|runtime_inner| {
            runtime_inner
                .timer
                .as_ref()
                .expect("timer not enabled")
                .clone()
        })
    })
}

/// Get the zombie reaper channel for the current runtime.
///
/// Returns `None` if called outside a runtime context or if process support is not enabled.
#[cfg(feature = "process")]
pub(crate) async fn current_zombie_reaper() -> Option<async_channel::Sender<ZombieReaperMessage>> {
    let runtime = CURRENT_RUNTIME.with(|runtime| {
        let runtime = runtime.borrow();
        runtime.as_ref().map(std::clone::Clone::clone)
    })?;
    let option = runtime
        .zombie_reaper
        .try_borrow()
        .ok()
        .and_then(|e| e.as_ref().cloned());
    if let Some(option) = option {
        Some(option.clone())
    } else {
        let reaper = runtime.spawn(start_zombie_reaper()).await;
        if let Ok(mut option) = runtime.zombie_reaper.try_borrow_mut() {
            *option = Some(reaper.clone());
        }
        Some(reaper)
    }
}

/// Spawn a task on the current runtime.
///
/// This function spawns the given future on the runtime and returns a `JoinHandle`
/// that can be awaited to get the task's output.
///
/// # Panics
/// Panics if called outside a runtime context.
///
/// # Examples
/// ```ignore
/// let handle = zincio::spawn(async { 42 });
/// let result = handle.await;
/// ```
pub fn spawn<T>(future: impl Future<Output = T> + 'static) -> JoinHandle<T>
where
    T: 'static,
{
    let runtime = CURRENT_RUNTIME.with(|runtime| {
        let runtime = runtime.borrow();
        if let Some(runtime_inner) = &*runtime {
            runtime_inner.clone()
        } else {
            panic!("can't spawn a task outside runtime");
        }
    });

    runtime.spawn(future)
}

/// Spawn a detached task on the current runtime without a `JoinHandle`.
///
/// Use this for fire-and-forget handlers (like per-connection http tasks)
/// where the handle is never awaited. Saves one `Rc<RefCell<JoinState>>`
/// allocation and atomic wake per connection.
///
/// # Panics
/// Panics if called outside a runtime context.
#[inline]
pub fn spawn_detached(future: impl Future<Output = ()> + 'static) {
    let runtime = CURRENT_RUNTIME.with(|runtime| {
        let runtime = runtime.borrow();
        if let Some(runtime_inner) = &*runtime {
            runtime_inner.clone()
        } else {
            panic!("can't spawn a task outside runtime");
        }
    });
    runtime.spawn_detached(future);
}

/// Spawn a blocking task on the thread pool.
///
/// This function spawns the given closure on a blocking thread pool and returns
/// a future that resolves to the result.
///
/// # Errors
/// Returns an error if spawning the blocking task fails.
///
/// # Panics
/// Panics if called outside a runtime context.
///
/// # Examples
/// ```ignore
/// let result = zincio::spawn_blocking(|| {
///     // blocking work
///     42
/// }).await?;
/// ```
pub async fn spawn_blocking<T, F>(f: F) -> Result<T, SpawnBlockingError>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let runtime = CURRENT_RUNTIME.with(|runtime| {
        let runtime = runtime.borrow();
        if let Some(runtime_inner) = &*runtime {
            runtime_inner.clone()
        } else {
            panic!("can't spawn a blocking task outside runtime");
        }
    });

    runtime.spawn_blocking(f).await
}

/// Check if file I/O should be offloaded to blocking threads.
///
/// Returns `true` if fs offload is enabled and we're inside a runtime.
#[cfg(feature = "fs")]
#[inline]
pub(crate) fn offload_fs() -> bool {
    CURRENT_RUNTIME.with(|runtime| {
        let runtime = runtime.borrow();
        if let Some(runtime_inner) = &*runtime {
            runtime_inner.fs_offload
        } else {
            false
        }
    })
}

/// The smallest task list that is swept for freed tasks.
const TASK_SWEEP_MIN: usize = 64;

pub(crate) struct RuntimeInner {
    queue: Rc<UnsafeCell<VecDeque<Arc<Task>>>>,
    next_task: Rc<RefCell<VecDeque<Arc<Task>>>>,
    remote_queue: Arc<SegQueue<Arc<Task>>>,
    driver: Rc<AnyDriver>,
    /// Every task spawned and not yet finished, so dropping the runtime can drop the futures
    /// of those still waiting: a waiting task is kept alive by its waker, held by the
    /// driver or the timer its future keeps alive in turn.
    tasks: RefCell<Vec<std::sync::Weak<Task>>>,
    /// The length of `tasks` at which those dropped unfinished are swept out.
    sweep_at: Cell<usize>,
    waiting: Arc<AtomicBool>,
    interrupt_pending: Arc<AtomicBool>,
    blocking_pool: Option<Box<dyn BlockingThreadPool>>,
    batch_size: usize,
    #[cfg(feature = "fs")]
    fs_offload: bool,
    #[cfg(feature = "time")]
    timer: Option<Rc<Timer>>,
    #[cfg(feature = "process")]
    zombie_reaper: RefCell<Option<async_channel::Sender<ZombieReaperMessage>>>,
}

/// The async runtime that drives futures to completion.
///
/// The runtime provides:
/// - Task spawning via `spawn()` and `block_on()`.
/// - Blocking task support via `spawn_blocking()`.
/// - Timer support (when the `time` feature is enabled).
/// - File I/O offloading (when the `fs` feature is enabled).
///
/// # Examples
/// ```ignore
/// let runtime = RuntimeBuilder::new().build().unwrap();
/// let value = runtime.block_on(async { 42 });
/// assert_eq!(value, 42);
/// ```
pub struct Runtime {
    inner: Option<Rc<RuntimeInner>>,
}

impl RuntimeInner {
    /// Spawn a task on this runtime.
    #[inline]
    pub(crate) fn spawn<T>(&self, future: impl Future<Output = T> + 'static) -> JoinHandle<T>
    where
        T: 'static,
    {
        let state = Rc::new(RefCell::new(JoinState {
            output: None,
            waker: None,
            canceled: false,
        }));
        let future = Box::pin(SpawnFuture {
            future,
            state: state.clone(),
        });

        #[allow(clippy::arc_with_non_send_sync)]
        let task = Arc::new(Task {
            future: RefCell::new(Some(future)),
            queue: Rc::downgrade(&self.queue),
            next_queue: Rc::downgrade(&self.next_task),
            remote_queue: Arc::downgrade(&self.remote_queue),
            queued: AtomicBool::new(true),
            thread_id: std::thread::current().id(),
            interruptor: self.driver.get_interruptor(),
            waiting: Arc::clone(&self.waiting),
            interrupt_pending: Arc::clone(&self.interrupt_pending),
            place: Cell::new(0),
        });

        self.track(&task);
        self.enqueue(task);
        JoinHandle::new(state)
    }

    /// Spawn a detached task without a `JoinHandle`. Avoids the `Rc<RefCell<JoinState>>`
    /// alloc/wake traffic for fire-and-forget handlers (e.g. hyper per-connection
    /// tasks where the handle is dropped immediately).
    #[inline]
    pub(crate) fn spawn_detached(&self, future: impl Future<Output = ()> + 'static) {
        let future = Box::pin(DetachedFuture { future });
        #[allow(clippy::arc_with_non_send_sync)]
        let task = Arc::new(Task {
            future: RefCell::new(Some(future)),
            queue: Rc::downgrade(&self.queue),
            next_queue: Rc::downgrade(&self.next_task),
            remote_queue: Arc::downgrade(&self.remote_queue),
            queued: AtomicBool::new(true),
            thread_id: std::thread::current().id(),
            interruptor: self.driver.get_interruptor(),
            waiting: Arc::clone(&self.waiting),
            interrupt_pending: Arc::clone(&self.interrupt_pending),
            place: Cell::new(0),
        });
        self.track(&task);
        self.enqueue(task);
    }

    /// Notes a new task, sweeping out those dropped unfinished whenever the list has doubled.
    #[inline]
    fn track(&self, task: &Arc<Task>) {
        let mut tasks = self.tasks.borrow_mut();
        task.place.set(tasks.len());
        tasks.push(Arc::downgrade(task));
        if tasks.len() >= self.sweep_at.get() {
            drop(tasks);
            self.sweep();
        }
    }

    /// Takes the tasks dropped unfinished off the list and renumbers the others.
    fn sweep(&self) {
        // Tasks whose last waker went during the sweep: dropping a future may spawn.
        let mut last = Vec::new();
        let mut tasks = self.tasks.borrow_mut();
        let mut place = 0;
        tasks.retain(|task| {
            let Some(task) = task.upgrade() else {
                return false;
            };
            task.place.set(place);
            if let Some(task) = Arc::into_inner(task) {
                last.push(task);
                return false;
            }
            place += 1;
            true
        });
        self.sweep_at.set((tasks.len() * 2).max(TASK_SWEEP_MIN));
        drop(tasks);
        drop(last);
    }

    /// Takes a finished task off the list: it has no future left to drop.
    #[inline]
    fn untrack(&self, task: &Task) {
        let place = task.place.get();
        let mut tasks = self.tasks.borrow_mut();
        tasks.swap_remove(place);
        let moved = tasks.get(place).and_then(std::sync::Weak::upgrade);
        // `moved` may be the last reference by now, and dropping a future may spawn.
        drop(tasks);
        if let Some(moved) = moved {
            moved.place.set(place);
        }
    }

    /// Drops the futures of the tasks still alive: what they hold (sockets, timers,
    /// other tasks' wakers) goes with them. Futures dropped here may spawn more tasks.
    fn drop_tasks(&self) {
        loop {
            let tasks = std::mem::take(&mut *self.tasks.borrow_mut());
            if tasks.is_empty() {
                return;
            }
            for task in tasks.iter().filter_map(std::sync::Weak::upgrade) {
                let future = task.future.borrow_mut().take();
                drop(future);
            }
        }
    }

    /// Spawn a blocking task on this runtime's thread pool.
    #[inline]
    pub(crate) async fn spawn_blocking<T, F>(&self, f: F) -> Result<T, SpawnBlockingError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let pool = self
            .blocking_pool
            .as_ref()
            .expect("blocking pool not initialized");
        crate::blocking::spawn_blocking(pool.as_ref(), f).await
    }

    /// Enqueue a task for polling.
    #[inline]
    fn enqueue(&self, task: Arc<Task>) {
        // SAFETY: this runtime is single-threaded. All ready-queue mutation goes
        // through runtime/task wake paths on the same thread.
        unsafe {
            (&mut *self.queue.get()).push_back(task);
        }
    }

    /// Drain ready tasks into the given batch.
    #[inline]
    fn drain_ready(&self, batch: &mut Vec<Arc<Task>>, mut budget: usize) {
        if budget != 0 {
            let mut next = self.next_task.borrow_mut();
            while budget != 0 {
                let Some(task) = next.pop_front() else {
                    break;
                };
                task.mark_dequeued();
                batch.push(task);
                budget -= 1;
            }
        }

        if budget != 0 {
            while budget != 0 {
                let Some(task) = self.remote_queue.pop() else {
                    break;
                };
                task.mark_dequeued();
                batch.push(task);
                budget -= 1;
            }
        }

        // SAFETY: this runtime is single-threaded and we only hold this mutable
        // access while draining the queue before polling any task futures.
        let queue = unsafe { &mut *self.queue.get() };
        while budget != 0 {
            let Some(task) = queue.pop_front() else {
                break;
            };
            task.mark_dequeued();
            batch.push(task);
            budget -= 1;
        }
    }

    #[inline]
    fn stop_waiting(&self) {
        self.waiting.store(false, Ordering::Release);
        self.interrupt_pending.store(false, Ordering::Release);
    }

    #[inline]
    fn should_skip_wait(&self) -> bool {
        if !self.next_task.borrow().is_empty() || !self.remote_queue.is_empty() {
            return true;
        }

        // SAFETY: the runtime only mutates the local ready queue on the runtime thread.
        unsafe { !(&*self.queue.get()).is_empty() }
    }
}

impl Runtime {
    /// Create a new runtime with the given driver.
    ///
    /// By default, this enables the timer and file I/O offload.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn new(driver: AnyDriver) -> Self {
        #[cfg(not(feature = "blocking-default"))]
        let blocking_pool = None;
        #[cfg(feature = "blocking-default")]
        let blocking_pool: Option<Box<dyn BlockingThreadPool>> =
            Some(Box::new(DefaultBlockingThreadPool::new()));
        Self::with_options(driver, true, blocking_pool, true, 256)
    }

    /// Create a new runtime with the given driver and options.
    #[inline]
    pub(crate) fn with_options(
        driver: AnyDriver,
        enable_timer: bool,
        blocking_pool: Option<Box<dyn BlockingThreadPool>>,
        fs_offload: bool,
        batch_size: usize,
    ) -> Self {
        #[cfg(not(feature = "fs"))]
        let _ = fs_offload;

        let ready_queue = Rc::new(UnsafeCell::new(VecDeque::with_capacity(4096)));
        Runtime {
            inner: Some(Rc::new(RuntimeInner {
                queue: ready_queue,
                next_task: Rc::new(RefCell::new(VecDeque::with_capacity(
                    crate::task::NEXT_TASK_INLINE_CAP,
                ))),
                #[allow(clippy::arc_with_non_send_sync)]
                remote_queue: Arc::new(SegQueue::new()),
                driver: Rc::new(driver),
                tasks: RefCell::new(Vec::new()),
                sweep_at: Cell::new(TASK_SWEEP_MIN),
                waiting: Arc::new(AtomicBool::new(false)),
                interrupt_pending: Arc::new(AtomicBool::new(false)),
                blocking_pool,
                batch_size,
                #[cfg(feature = "fs")]
                fs_offload,
                #[cfg(feature = "time")]
                timer: if enable_timer {
                    Some(Rc::new(Timer::new()))
                } else {
                    None
                },
                #[cfg(feature = "process")]
                zombie_reaper: RefCell::new(None),
            })),
        }
    }

    /// Spawn a task on this runtime.
    ///
    /// Returns a `JoinHandle` that can be awaited to get the task's output.
    ///
    /// # Panics
    /// Panics if the runtime has been dropped.
    #[inline]
    pub fn spawn<T>(&self, future: impl Future<Output = T> + 'static) -> JoinHandle<T>
    where
        T: 'static,
    {
        self.inner
            .as_ref()
            .expect("runtime has been dropped")
            .spawn(future)
    }

    /// Spawn a detached task without a `JoinHandle`.
    ///
    /// Saves one `Rc<RefCell<JoinState>>` alloc per task; use for http
    /// per-connection handlers.
    ///
    /// # Panics
    /// Panics if the runtime has been dropped.
    #[inline]
    pub fn spawn_detached(&self, future: impl Future<Output = ()> + 'static) {
        self.inner
            .as_ref()
            .expect("runtime has been dropped")
            .spawn_detached(future);
    }

    /// Spawn a blocking task on this runtime's thread pool.
    ///
    /// # Errors
    /// Returns an error if spawning the blocking task fails.
    ///
    /// # Panics
    /// Panics if the runtime has been dropped.
    #[inline]
    pub async fn spawn_blocking<T, F>(&self, f: F) -> Result<T, SpawnBlockingError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let inner = self.inner.as_ref().expect("runtime has been dropped");
        inner.spawn_blocking(f).await
    }

    /// Run the runtime and execute the given future to completion.
    ///
    /// This method blocks the current thread and drives the runtime until
    /// the provided future completes.
    ///
    /// # Panics
    /// Panics if the runtime has been dropped.
    #[inline]
    pub fn block_on<T>(&self, future: impl Future<Output = T> + 'static) -> T
    where
        T: 'static,
    {
        let inner = self.inner.as_ref().expect("runtime has been dropped");
        let _runtime_guard = CurrentRuntimeGuard::enter(inner.clone());

        let mut future = std::pin::pin!(future);
        let root_notify = BlockOnNotify::new(
            inner.driver.get_interruptor(),
            inner.waiting.clone(),
            inner.interrupt_pending.clone(),
        );
        let root_waker = root_notify.waker();
        let mut batch = Vec::with_capacity(inner.batch_size);

        loop {
            if root_notify.take_ready() {
                let mut context = Context::from_waker(&root_waker);
                if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
                    return output;
                }
            }

            // Opportunistic timer spin: wakes timers before draining so they
            // are included in the same batch.
            #[cfg(feature = "time")]
            if let Some(timer) = inner.timer.as_ref() {
                let _ = timer.spin_and_get_deadline();
            }

            batch.clear();
            inner.drain_ready(&mut batch, inner.batch_size);

            if batch.is_empty() {
                if root_notify.is_ready() {
                    continue;
                }

                inner.interrupt_pending.store(false, Ordering::Release);
                inner.waiting.store(true, Ordering::Release);

                if root_notify.is_ready() || inner.should_skip_wait() {
                    inner.stop_waiting();
                    continue;
                }

                #[cfg(feature = "time")]
                let (deadline, woken_up) = if let Some(timer) = inner.timer.as_ref() {
                    // Spin the timing wheel
                    timer.spin_and_get_deadline()
                } else {
                    (None, false)
                };

                #[cfg(feature = "time")]
                if woken_up {
                    inner.stop_waiting();
                    continue;
                }

                #[cfg(feature = "time")]
                inner.driver.wait(deadline);
                #[cfg(not(feature = "time"))]
                inner.driver.wait(None);

                inner.stop_waiting();
                continue;
            }

            for task in batch.drain(..) {
                let mut future_slot = task.future.borrow_mut();
                if let Some(mut future) = future_slot.take() {
                    drop(future_slot);
                    let waker = task.waker();
                    let mut context = Context::from_waker(&waker);

                    if future.as_mut().poll(&mut context).is_pending() {
                        let mut future_slot = task.future.borrow_mut();
                        *future_slot = Some(future);
                    } else {
                        inner.untrack(&task);
                    }
                }
            }

            // Flush i/o_uring submissions promptly even for small batches.
            // Previously gated on batch.len()>64, which added up to 256 polls
            // of latency to first write in the batch (p99 regression for H1/H2).
            //
            // Also, should_skip_wait avoids executing two wait operations.
            if inner.driver.should_flush() && inner.should_skip_wait() {
                inner.driver.flush();
            }
        }
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        // Drop all tasks with current runtime entered
        let inner = self.inner.take().expect("runtime has been dropped");
        #[cfg(feature = "process")]
        if let Some(zombie_reaper) = inner.zombie_reaper.borrow_mut().take() {
            zombie_reaper.close();
        }
        let runtime_guard = CurrentRuntimeGuard::enter(inner.clone());
        inner.drop_tasks();
        drop(inner);
        drop(runtime_guard);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_on_repolls_root_future_after_self_wake() {
        let runtime = crate::executor::Runtime::new(AnyDriver::new_mock());
        let mut polled_once = false;
        let value = runtime.block_on(std::future::poll_fn(move |cx| {
            if polled_once {
                Poll::Ready(11usize)
            } else {
                polled_once = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }));
        assert_eq!(value, 11);
    }

    #[cfg(feature = "blocking-default")]
    #[cfg_attr(miri, ignore)]
    #[test]
    fn spawn_blocking_returns_task_output() {
        let runtime = crate::executor::Runtime::new(AnyDriver::new_mock());
        let value = runtime.block_on(async {
            let handle = spawn_blocking(|| 21usize).await.unwrap();
            handle * 2
        });
        assert_eq!(value, 42);
    }

    async fn yield_once() {
        let mut yielded = false;
        std::future::poll_fn(move |cx| {
            if yielded {
                return Poll::Ready(());
            }
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
    }

    /// Spawns a task that waits until its sender is dropped.
    fn spawn_gated() -> oneshot::Sender<()> {
        let (tx, rx) = oneshot::async_channel::<()>();
        spawn_detached(async move {
            let _ = rx.await;
        });
        tx
    }

    fn assert_places(inner: &RuntimeInner) {
        for (index, task) in inner.tasks.borrow().iter().enumerate() {
            if let Some(task) = task.upgrade() {
                assert_eq!(task.place.get(), index);
            }
        }
    }

    #[test]
    fn a_finished_task_leaves_the_list_at_once() {
        let runtime = crate::executor::Runtime::new(AnyDriver::new_mock());
        let inner = runtime.inner.clone().expect("runtime");
        runtime.block_on(async move {
            let waiting = spawn_gated();
            for _ in 0..10 {
                spawn(async {}).await;
                yield_once().await;
                assert_eq!(inner.tasks.borrow().len(), 1);
            }
            drop(waiting);
            yield_once().await;
            assert!(inner.tasks.borrow().is_empty());
        });
    }

    #[test]
    fn places_follow_tasks_finishing_in_any_order() {
        const TASKS: usize = 101;
        for step in [1, 2, 37, 64, TASKS - 1] {
            let runtime = crate::executor::Runtime::new(AnyDriver::new_mock());
            let inner = runtime.inner.clone().expect("runtime");
            runtime.block_on(async move {
                let mut gates: Vec<_> = (0..TASKS).map(|_| Some(spawn_gated())).collect();
                yield_once().await;
                let mut late = Vec::new();
                for turn in 0..TASKS {
                    gates[turn * step % TASKS] = None;
                    if turn % 3 == 0 {
                        late.push(spawn_gated());
                    }
                    yield_once().await;
                    assert_eq!(inner.tasks.borrow().len(), TASKS - turn - 1 + late.len());
                    assert_places(&inner);
                }
                drop(late);
                yield_once().await;
                assert!(inner.tasks.borrow().is_empty());
            });
        }
    }

    #[test]
    fn tasks_dropped_unfinished_are_swept() {
        let runtime = crate::executor::Runtime::new(AnyDriver::new_mock());
        let inner = runtime.inner.clone().expect("runtime");
        runtime.block_on(async move {
            let mut gates = Vec::new();
            for turn in 0..1000 {
                if turn % 100 == 0 {
                    gates.push(spawn_gated());
                }
                // Nothing holds a waker of this task, so it is dropped after its first poll.
                spawn_detached(std::future::pending());
                yield_once().await;
                assert!(inner.tasks.borrow().len() <= TASK_SWEEP_MIN);
                assert_places(&inner);
            }
            while gates.pop().is_some() {
                yield_once().await;
                assert_places(&inner);
            }
        });
    }

    #[test]
    fn a_dropped_runtime_drops_every_unfinished_future() {
        struct CountDrop(Rc<Cell<usize>>);
        impl Drop for CountDrop {
            fn drop(&mut self) {
                self.0.set(self.0.get() + 1);
            }
        }

        let runtime = crate::executor::Runtime::new(AnyDriver::new_mock());
        let dropped = Rc::new(Cell::new(0));
        let count = Rc::clone(&dropped);
        let gates = runtime.block_on(async move {
            let mut gates: Vec<_> = (0..200)
                .map(|_| {
                    let (tx, rx) = oneshot::async_channel::<()>();
                    let guard = CountDrop(Rc::clone(&count));
                    spawn_detached(async move {
                        let _guard = guard;
                        let _ = rx.await;
                    });
                    Some(tx)
                })
                .collect();
            yield_once().await;
            for gate in gates.iter_mut().step_by(3) {
                *gate = None;
            }
            yield_once().await;
            assert_eq!(count.get(), 67);
            gates
        });
        drop(runtime);
        assert_eq!(dropped.get(), 200);
        drop(gates);
    }

    #[test]
    fn test_park_unpark_roundtrip() {
        let (tx, rx) = oneshot::async_channel();

        // Spawn a separate thread with a `zincio` runtime to test cross-thread
        // wakes.
        let rt_thread = std::thread::spawn(|| {
            let runtime = crate::executor::Runtime::new(AnyDriver::new_mock());
            runtime.block_on(async {
                rx.await.unwrap();
            });
        });

        let _ = tx.send(());
        rt_thread.join().unwrap();
    }
}
