use std::cell::RefCell;
use std::io::{self, ErrorKind};
use std::os::fd::RawFd;
use std::sync::Arc as StdArc;
use std::task::Waker;
use std::time::Duration;

use io_uring::types::{SubmitArgs, Timespec};
use io_uring::{opcode, squeue, types, IoUring};
use mio::{Interest, Token};
use slab::Slab;
use smallvec::SmallVec;

use crate::driver::{CompletionIoResult, Interruptor};
use crate::{
    driver::{Driver, RegistrationMode},
    fd_inner::InnerRawHandle,
};

const KEY_KIND_BITS: u64 = 2;
const KEY_KIND_MASK: u64 = (1u64 << KEY_KIND_BITS) - 1;
// A handle can have a read poll and a write poll in flight at once, so the
// key says which one completed.
const POLL_READ_KEY_KIND: u8 = 0;
const COMPLETION_KEY_KIND: u8 = 1;
const POLL_WRITE_KEY_KIND: u8 = 2;
// A poll's key: 32 bits of generation, 30 bits of token, 2 bits of kind.
const POLL_GENERATION_SHIFT: u64 = 32;

pub struct UringInterruptor {
    eventfd: std::sync::Weak<RawFd>,
}

impl Interruptor for UringInterruptor {
    #[inline]
    fn interrupt(&self) {
        if let Some(eventfd) = self.eventfd.upgrade() {
            let value: u64 = 1;
            // SAFETY:
            // 1. eventfd is valid as long as async runtime isn't shut down
            // 2. value pointer is correct and size matches
            let _ = unsafe {
                libc::write(
                    *eventfd,
                    (&raw const value).cast::<std::ffi::c_void>(),
                    std::mem::size_of::<u64>(),
                )
            };
        }
    }
}

struct PollRegistration {
    fd: RawFd,
    /// In the key of its polls: a completion for an earlier owner of the token is not for it.
    generation: u32,
    waiter_read: Option<Waker>,
    poll_read_armed: bool,
    waiter_write: Option<Waker>,
    poll_write_armed: bool,
}

enum HandleRegistration {
    Completion,
    Poll(PollRegistration),
}

struct Completion {
    waiter: Option<Waker>,
    completed: Option<i32>,
    ignored_data: Option<Box<dyn std::any::Any>>,
}

struct DriverState {
    next_generation: u32,
    registrations: Slab<HandleRegistration>,
    completions: Slab<Completion>,
}

pub struct UringDriver {
    ring: RefCell<IoUring>,
    state: RefCell<DriverState>,
    interrupt_eventfd: Option<StdArc<RawFd>>,
    interrupt_buffer: RefCell<Box<[u8; 8]>>,
    pending_submissions: RefCell<bool>,
    ext_arg: bool,
    no_iowait: bool,
    timespec: RefCell<Box<Timespec>>,
}

impl Drop for UringDriver {
    fn drop(&mut self) {
        if let Some(eventfd) = self.interrupt_eventfd.take() {
            // SAFETY: The eventfd closure is done only one time, and the raw fd
            //         isn't going to be used again.
            unsafe { libc::close(*eventfd) };
        }
    }
}

impl UringDriver {
    #[inline]
    pub(crate) fn new(entries: u32, builder: &io_uring::Builder) -> Result<Self, io::Error> {
        // SAFETY: eventfd initialization code, which takes no pointers nor fds
        let eventfd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if eventfd < 0 {
            return Err(io::Error::last_os_error());
        }

        let ring = builder.build(entries)?;
        let ext_arg = ring.params().is_feature_ext_arg();
        // Linux 6.15+; under SQPOLL the kernel thread submits, and waits are not entered.
        #[cfg(io_uring_no_iowait)]
        let no_iowait = ring.params().is_feature_no_iowait() && !ring.params().is_setup_sqpoll();
        #[cfg(not(io_uring_no_iowait))]
        let no_iowait = false;
        let driver = Self {
            ring: RefCell::new(ring),
            state: RefCell::new(DriverState {
                next_generation: 0,
                registrations: Slab::with_capacity(entries as usize),
                completions: Slab::with_capacity(entries as usize),
            }),
            interrupt_eventfd: Some(StdArc::new(eventfd)),
            interrupt_buffer: RefCell::new(Box::new([0; 8])),
            pending_submissions: RefCell::new(false),
            ext_arg,
            no_iowait,
            timespec: RefCell::new(Box::new(Timespec::new())),
        };

        driver.submit_interrupt();

        Ok(driver)
    }

    #[inline]
    fn update_waiter(waiter_slot: &mut Option<Waker>, waker: Waker) {
        if !waiter_slot
            .as_ref()
            .is_some_and(|waiter| waiter.will_wake(&waker))
        {
            *waiter_slot = Some(waker);
        }
    }

    #[inline]
    fn encode_completion_key(token: usize) -> u64 {
        ((token as u64) << KEY_KIND_BITS) | u64::from(COMPLETION_KEY_KIND)
    }

    #[inline]
    fn encode_poll_key(token: Token, generation: u32, write: bool) -> u64 {
        let kind = if write {
            POLL_WRITE_KEY_KIND
        } else {
            POLL_READ_KEY_KIND
        };
        (u64::from(generation) << POLL_GENERATION_SHIFT)
            | ((token.0 as u64) << KEY_KIND_BITS)
            | u64::from(kind)
    }

    /// The token and generation of a poll's key.
    #[inline]
    fn decode_poll_key(key: u64) -> (Token, u32) {
        let token = (key & ((1 << POLL_GENERATION_SHIFT) - 1)) >> KEY_KIND_BITS;
        (Token(token as usize), (key >> POLL_GENERATION_SHIFT) as u32)
    }

    #[inline]
    fn decode_token(key: u64) -> Token {
        Token((key >> KEY_KIND_BITS) as usize)
    }

    #[inline]
    fn decode_key_kind(key: u64) -> u8 {
        (key & KEY_KIND_MASK) as u8
    }

    #[inline]
    fn interest_to_poll_mask(interest: Interest) -> u32 {
        let mut mask = 0;
        if interest.is_readable() {
            mask |= libc::POLLIN as u32;
        }
        if interest.is_writable() {
            mask |= libc::POLLOUT as u32;
        }
        mask
    }

    #[inline]
    fn submitter_call_result(result: Result<usize, io::Error>) -> Result<(), io::Error> {
        match result {
            Ok(_) => Ok(()),
            Err(err) if err.raw_os_error() == Some(libc::EBUSY) => Ok(()),
            Err(err) if err.raw_os_error() == Some(libc::ETIME) => Ok(()), // io_uring Timeout
            Err(err) => Err(err),
        }
    }

    #[inline]
    fn push_entry(&self, entry: &squeue::Entry) -> Result<(), io::Error> {
        let mut ring = self.ring.borrow_mut();

        if ring.submission().is_full() {
            Self::submitter_call_result(ring.submit())?;
        }

        let mut sq = ring.submission();
        unsafe {
            sq.push(entry)
                .map_err(|_| io::Error::other("io_uring submission queue is full"))?;
        }

        *self.pending_submissions.borrow_mut() = true;

        Ok(())
    }

    #[inline]
    fn push_poll_add(
        &self,
        token: Token,
        generation: u32,
        fd: RawFd,
        poll_mask: u32,
        write: bool,
    ) -> Result<(), io::Error> {
        let entry = opcode::PollAdd::new(types::Fd(fd), poll_mask)
            .build()
            .user_data(Self::encode_poll_key(token, generation, write));
        self.push_entry(&entry)
    }

    #[inline]
    fn collect_completions(
        &self,
        wait_for_one: bool,
        timeout: Option<Duration>,
    ) -> Result<(), io::Error> {
        {
            let mut ring = self.ring.borrow_mut();
            let should_submit = if wait_for_one {
                true
            } else {
                !ring.submission().is_empty()
            };

            if should_submit {
                let submit_result = if wait_for_one {
                    if let Some(timeout) = timeout {
                        if self.no_iowait {
                            // Linux 6.15+ (it's always newer than Linux 5.11)
                            #[cfg(io_uring_no_iowait)]
                            let result = ring.submitter().submit_with_args_and_flags(
                                1,
                                &SubmitArgs::new().timespec(&timeout.into()),
                                io_uring::EnterFlags::NO_IOWAIT,
                            );
                            #[allow(clippy::diverging_sub_expression)]
                            #[allow(unused)]
                            #[cfg(not(io_uring_no_iowait))]
                            let result =
                                unreachable!("no_iowait is false without IORING_ENTER_NO_IOWAIT");

                            #[allow(unused)]
                            result
                        } else if self.ext_arg {
                            // Linux 5.11+
                            ring.submitter()
                                .submit_with_args(1, &SubmitArgs::new().timespec(&timeout.into()))
                        } else {
                            // Linux 5.4+

                            // We need to keep the timespec alive until the timeout is triggered, to mitigate use-after-free
                            let timespec = timeout.into();
                            let mut ts_box = self.timespec.borrow_mut();
                            **ts_box = timespec;
                            let timespec_ptr = &raw const **ts_box;

                            let entry = opcode::Timeout::new(timespec_ptr)
                                .build()
                                .user_data(u64::MAX - 1);

                            // Manually push to submission queue, since `self.push_entry` cannot be used while holding `ring` borrow.
                            if ring.submission().is_full() {
                                // We are holding borrow, so we can't call methods that borrow.
                                // But `ring.submit()` is on `IoUring`.
                                Self::submitter_call_result(ring.submit())?;
                            }

                            {
                                let mut sq = ring.submission();
                                unsafe {
                                    sq.push(&entry).map_err(|_| {
                                        io::Error::other("io_uring submission queue is full")
                                    })?;
                                }
                            }

                            ring.submit_and_wait(1)
                        }
                    } else if self.no_iowait {
                        // Linux 6.15+
                        // equivalent to submit_and_wait with NO_IOWAIT enter flag
                        #[cfg(io_uring_no_iowait)]
                        let result = ring.submitter().submit_with_args_and_flags(
                            1,
                            &SubmitArgs::new(),
                            io_uring::EnterFlags::NO_IOWAIT,
                        );
                        #[allow(clippy::diverging_sub_expression)]
                        #[allow(unused)]
                        #[cfg(not(io_uring_no_iowait))]
                        let result =
                            unreachable!("no_iowait is false without IORING_ENTER_NO_IOWAIT");

                        #[allow(unused)]
                        result
                    } else {
                        ring.submit_and_wait(1)
                    }
                } else {
                    ring.submit()
                };
                Self::submitter_call_result(submit_result)?;
                *self.pending_submissions.borrow_mut() = !ring.submission().is_empty();
            } else {
                *self.pending_submissions.borrow_mut() = false;
            }
        }

        let mut wakers: SmallVec<Waker, 16> = SmallVec::new();
        let need_interrupt = {
            let mut ring = self.ring.borrow_mut();
            let mut state = self.state.borrow_mut();
            Self::drain_cq(&mut ring, &mut state, &mut wakers)
        };
        for w in wakers.drain(..) {
            w.wake();
        }
        if need_interrupt {
            self.submit_interrupt();
        }

        Ok(())
    }

    /// Drain the completion queue and collect waiters to wake.
    ///
    /// Wakers are collected into `wakers` and **not** woken here; the caller
    /// must wake them after releasing `ring`/`state` borrows to avoid
    /// re-entrant borrows and allocator jitter while the `RefCell`s are held.
    #[inline]
    fn drain_cq(
        ring: &mut IoUring,
        state: &mut DriverState,
        wakers: &mut SmallVec<Waker, 16>,
    ) -> bool {
        let mut interrupt = false;

        let cq = ring.completion();

        for cqe in cq {
            let key = cqe.user_data();
            let result = cqe.result();

            if key == u64::MAX {
                // Task interrupted
                interrupt = true;
                continue;
            } else if key == u64::MAX - 1 {
                // Timeout (Linux <5.10)
                continue;
            }

            let key_kind = Self::decode_key_kind(key);

            if key_kind == POLL_READ_KEY_KIND || key_kind == POLL_WRITE_KEY_KIND {
                // Wake the side whose poll this was: the registration's other
                // poll, if armed, is still in flight.
                let write = key_kind == POLL_WRITE_KEY_KIND;
                let (token, generation) = Self::decode_poll_key(key);
                let waiter = match state.registrations.get_mut(token.0) {
                    Some(HandleRegistration::Poll(registration))
                        if registration.generation == generation =>
                    {
                        if write {
                            registration.poll_write_armed = false;
                            registration.waiter_write.take()
                        } else {
                            registration.poll_read_armed = false;
                            registration.waiter_read.take()
                        }
                    }
                    _ => None,
                };
                if let Some(waiter) = waiter {
                    wakers.push(waiter);
                }
                continue;
            }

            let token = Self::decode_token(key);
            let mut remove_completion = false;
            let waiter = match state.completions.get_mut(token.0) {
                Some(completion) => {
                    completion.completed = Some(result);
                    remove_completion = completion.ignored_data.is_some();
                    completion.waiter.take()
                }
                None => None,
            };
            if remove_completion {
                state.completions.remove(token.0);
            }
            if let Some(waiter) = waiter {
                wakers.push(waiter);
            }
        }

        interrupt
    }

    #[inline]
    fn submit_interrupt(&self) {
        use io_uring::{opcode, types};
        // Submit a read operation to the eventfd to wake up the driver
        let mut buffer = self.interrupt_buffer.borrow_mut();
        let entry = opcode::Read::new(
            types::Fd(
                *self
                    .interrupt_eventfd
                    .as_ref()
                    .expect("interrupt_eventfd is not initialized")
                    .as_ref(),
            ),
            buffer.as_mut_ptr(),
            u32::try_from(buffer.len()).expect("buffer length fits in u32"),
        )
        .build()
        .user_data(u64::MAX);

        // We use push_entry here. It handles submission if full.
        // We panic if it fails because we cannot recover (we won't be able to wake up).
        if let Err(err) = self.push_entry(&entry) {
            panic!("io_uring: failed to submit interrupt task: {err}");
        }
    }
}

impl Driver for UringDriver {
    type Interruptor = UringInterruptor;

    #[inline]
    fn flush(&self) {
        match self.collect_completions(false, None) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => panic!("io_uring submit failed while processing I/O completions: {err}"),
        }
    }

    #[inline]
    fn should_flush(&self) -> bool {
        *self.pending_submissions.borrow()
    }

    #[inline]
    fn wait(&self, timeout: Option<Duration>) {
        match self.collect_completions(true, timeout) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => panic!("io_uring submit_and_wait failed while waiting for I/O: {err}"),
        }
    }

    #[inline]
    fn get_interruptor(&self) -> Self::Interruptor {
        UringInterruptor {
            eventfd: StdArc::downgrade(
                self.interrupt_eventfd
                    .as_ref()
                    .expect("interrupt_eventfd is not initialized"),
            ),
        }
    }

    #[inline]
    fn register_handle_with_mode(
        &self,
        handle: &InnerRawHandle,
        // Each poll says what it waits for (`submit_poll`).
        _interest: Interest,
        mode: RegistrationMode,
    ) -> Result<Token, io::Error> {
        let mut state = self.state.borrow_mut();
        let generation = state.next_generation;
        state.next_generation = generation.wrapping_add(1);
        let entry = state.registrations.vacant_entry();
        let token = Token(entry.key());

        match mode {
            RegistrationMode::Completion => {
                entry.insert(HandleRegistration::Completion);
            }
            RegistrationMode::Poll => {
                entry.insert(HandleRegistration::Poll(PollRegistration {
                    fd: handle.handle,
                    generation,
                    waiter_read: None,
                    poll_read_armed: false,
                    waiter_write: None,
                    poll_write_armed: false,
                }));
            }
        }

        Ok(token)
    }

    #[inline]
    fn reregister_handle(
        &self,
        handle: &InnerRawHandle,
        _interest: Interest,
    ) -> Result<(), io::Error> {
        let mut state = self.state.borrow_mut();
        match state.registrations.get_mut(handle.token.0) {
            // A poll says what it waits for with each submission (`submit_poll`).
            Some(HandleRegistration::Completion | HandleRegistration::Poll(_)) => Ok(()),
            None => Err(io::Error::new(
                ErrorKind::NotFound,
                format!(
                    "I/O token {} is not registered with this driver",
                    handle.token.0
                ),
            )),
        }
    }

    #[inline]
    fn deregister_handle(&self, handle: &InnerRawHandle) -> Result<(), io::Error> {
        // Nothing can be in flight for this handle when no completion operation is
        // outstanding on this ring and its own polls are not armed: then the cancel
        // would only fail with ENOENT, one `io_uring_register` per closed handle.
        let in_flight = {
            let state = self.state.borrow();
            !state.completions.is_empty()
                || match state.registrations.get(handle.token.0) {
                    Some(HandleRegistration::Poll(p)) => p.poll_read_armed || p.poll_write_armed,
                    _ => false,
                }
        };
        if in_flight {
            // Cancel any pending io_uring operations for this handle
            let mut ring = self.ring.borrow_mut();
            // The kernel cancels only what it has; the rest would go to the next owner of the fd.
            if !ring.submission().is_empty() {
                let _ = ring.submit();
            }
            let _ = ring.submitter().register_sync_cancel(
                Some(Timespec::new().nsec(0).sec(0)),
                types::CancelBuilder::fd(types::Fd(handle.handle)).all(),
            );
        }

        let mut state = self.state.borrow_mut();
        if state.registrations.try_remove(handle.token.0).is_none() {
            return Err(io::Error::new(
                ErrorKind::NotFound,
                format!(
                    "I/O token {} is not registered with this driver",
                    handle.token.0
                ),
            ));
        }

        Ok(())
    }

    #[inline]
    fn supports_completion(&self) -> bool {
        true
    }

    #[inline]
    fn submit_poll(
        &self,
        handle: &InnerRawHandle,
        waker: Waker,
        interest: Interest,
    ) -> Result<(), io::Error> {
        let token = handle.token();
        let write = interest.is_writable();
        let poll_spec = {
            let mut state = self.state.borrow_mut();
            let registration = match state.registrations.get_mut(token.0) {
                Some(HandleRegistration::Poll(registration)) => registration,
                Some(HandleRegistration::Completion) => {
                    return Err(io::Error::new(
                        ErrorKind::Unsupported,
                        format!(
                            "I/O token {} is registered for completion mode, not poll mode",
                            token.0
                        ),
                    ));
                }
                None => {
                    return Err(io::Error::new(
                        ErrorKind::NotFound,
                        format!("I/O token {} is not registered with this driver", token.0),
                    ));
                }
            };

            if write {
                Self::update_waiter(&mut registration.waiter_write, waker);
            } else {
                Self::update_waiter(&mut registration.waiter_read, waker);
            }
            let desired_mask = Self::interest_to_poll_mask(interest);

            if (write && registration.poll_write_armed) || (!write && registration.poll_read_armed)
            {
                None
            } else {
                if write {
                    registration.poll_write_armed = true;
                } else {
                    registration.poll_read_armed = true;
                }
                Some((registration.generation, registration.fd, desired_mask))
            }
        };

        if let Some((generation, fd, poll_mask)) = poll_spec {
            if let Err(submit_err) = self.push_poll_add(token, generation, fd, poll_mask, write) {
                let mut state = self.state.borrow_mut();
                if let Some(HandleRegistration::Poll(registration)) =
                    state.registrations.get_mut(token.0)
                {
                    if write {
                        registration.poll_write_armed = false;
                        registration.waiter_write = None;
                    } else {
                        registration.poll_read_armed = false;
                        registration.waiter_read = None;
                    }
                }
                return Err(submit_err);
            }
        }

        Ok(())
    }

    #[inline]
    fn submit_completion<O>(&self, op: &mut O, waker: Waker) -> super::CompletionIoResult
    where
        O: crate::op::Op,
    {
        let mut state = self.state.borrow_mut();
        let vacant_completion = state.completions.vacant_entry();
        let token = vacant_completion.key();

        let entry = match op.build_completion_entry(Self::encode_completion_key(token)) {
            Ok(entry) => entry,
            Err(err) => return CompletionIoResult::SubmitErr(err),
        };

        if let Err(err) = self.push_entry(&entry) {
            return CompletionIoResult::SubmitErr(err);
        }

        vacant_completion.insert(Completion {
            waiter: Some(waker),
            completed: None,
            ignored_data: None,
        });

        CompletionIoResult::Retry(token)
    }

    #[inline]
    fn get_completion_result(&self, token: usize) -> Option<i32> {
        let mut state = self.state.borrow_mut();
        let completed = state.completions.get(token).and_then(|c| c.completed);
        if completed.is_some() {
            state.completions.remove(token);
        }
        completed
    }

    #[inline]
    fn set_completion_waker(&self, token: usize, waker: Waker) {
        let mut state = self.state.borrow_mut();
        if let Some(c) = state.completions.get_mut(token) {
            Self::update_waiter(&mut c.waiter, waker);
        }
    }

    #[inline]
    fn ignore_completion(&self, token: usize, data: Box<dyn std::any::Any>) {
        let mut state = self.state.borrow_mut();
        if let Some(c) = state.completions.get_mut(token) {
            c.ignored_data = Some(data);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;
    use std::rc::Rc;
    use std::task::Waker;

    use mio::Interest;

    use crate::driver::{AnyDriver, RegistrationMode};
    use crate::fd_inner::InnerRawHandle;

    fn driver() -> Rc<AnyDriver> {
        Rc::new(AnyDriver::new_uring_with_entries(8).expect("Failed to create UringDriver"))
    }

    fn poll_handle(driver: &Rc<AnyDriver>, socket: &UnixStream) -> InnerRawHandle {
        InnerRawHandle::new_with_driver_and_mode(
            driver,
            socket.as_raw_fd(),
            Interest::READABLE | Interest::WRITABLE,
            RegistrationMode::Poll,
        )
        .expect("failed to register socket")
    }

    fn wait_for(driver: &AnyDriver, handle: &InnerRawHandle, interest: Interest) {
        driver
            .submit_poll(handle, Waker::noop().clone(), interest)
            .expect("failed to submit poll");
    }

    /// Whether the other end of `peer` is gone, without reading or writing, which would
    /// complete a poll that is left on it.
    fn other_end_is_gone(peer: &UnixStream) -> bool {
        let mut poll = libc::pollfd {
            fd: peer.as_raw_fd(),
            events: 0,
            revents: 0,
        };
        // SAFETY: one valid pollfd.
        unsafe { libc::poll(&raw mut poll, 1, 500) };
        poll.revents & libc::POLLHUP != 0
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn a_socket_closed_while_it_waits_both_ways_is_gone() {
        let driver = driver();
        let (mut socket, peer) = UnixStream::pair().unwrap();
        // Full, so that the write poll stays pending.
        socket.set_nonblocking(true).unwrap();
        while socket.write(&[0; 4096]).is_ok() {}
        let handle = poll_handle(&driver, &socket);
        wait_for(&driver, &handle, Interest::READABLE);
        wait_for(&driver, &handle, Interest::WRITABLE);
        driver.flush();
        drop(handle);
        drop(socket);
        assert!(other_end_is_gone(&peer));
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn a_poll_not_submitted_yet_does_not_go_to_the_next_socket() {
        let driver = driver();
        let (first, _first_peer) = UnixStream::pair().unwrap();
        let (second, peer) = UnixStream::pair().unwrap();
        let handle = poll_handle(&driver, &first);
        wait_for(&driver, &handle, Interest::READABLE);
        drop(handle);
        // `second` takes over the number of the closed socket.
        // SAFETY: both are open sockets, and `first` stays the owner of its number.
        unsafe { libc::dup2(second.as_raw_fd(), first.as_raw_fd()) };
        drop(second);
        let handle = poll_handle(&driver, &first);
        driver.flush();
        drop(handle);
        drop(first);
        assert!(other_end_is_gone(&peer));
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn a_poll_of_a_closed_socket_does_not_complete_the_next_ones() {
        // Cancelled by the close, or completed just before it.
        for completed in [false, true] {
            let driver = driver();
            let (first, mut first_peer) = UnixStream::pair().unwrap();
            let handle = poll_handle(&driver, &first);
            let token = handle.token();
            wait_for(&driver, &handle, Interest::READABLE);
            driver.flush();
            if completed {
                first_peer.write_all(b"x").unwrap();
            }
            drop(handle);
            drop(first);
            let (second, peer) = UnixStream::pair().unwrap();
            let handle = poll_handle(&driver, &second);
            assert_eq!(handle.token(), token);
            wait_for(&driver, &handle, Interest::READABLE);
            driver.flush();
            driver.flush();
            drop(handle);
            drop(second);
            assert!(other_end_is_gone(&peer), "completed: {completed}");
        }
    }
}
