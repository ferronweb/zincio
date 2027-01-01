# `zincio` change log

## `zincio` UNRELEASED

**Not yet released**

- Fixed a bug with closed socket staying open when something was still waiting on it, when using the `io_uring` driver ([GitHub issue](https://github.com/ferronweb/zincio/issues/53))
- Fixed short sleeps and timeouts being up to 64ms late ([GitHub issue](https://github.com/ferronweb/zincio/issues/46))
- Fixed sleeps ending up being late while the runtime is busy with short tasks ([GitHub issue](https://github.com/ferronweb/zincio/issues/47)).
- Improved the expiration-tracking performance of an internal timing wheel (used when using time-based operations from `zincio`).
- Improved the timer performance for same-task wakeups ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/50))
- Reduced the memory usage for the executor related to finished tasks ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/45))
- The `io_uring` driver now skips a cancel operation when deregistering a handle when no other operation is pending. This would improve performance in some cases. ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/44))

## `zincio` 0.2.32

**Released in December 27, 2026*

- Improved the performance of the signal handler on Linux ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/43))

## `zincio` 0.2.31

**Released in December 23, 2026**

- Fixed compilation error for musl libc targets without `CARGO_CFG_LIBC_UNSTABLE_MUSL_V1_2_3` environment variable set ([GitHub issue](https://github.com/ferronweb/zincio/issues/36))
- Fixed intermittent issue with poll-mode TCP connections on Windows due to the connect function returning before TCP handshake has completed ([thank you, @cocoon](https://github.com/ferronweb/zincio/pull/39))
- TCP listener and client sockets for both TCP and Unix now have the close-on-exec flag set  ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/30))

## `zincio` 0.2.30

**Released in November 16, 2026**

- Fixed beyond-EOF (`ERROR_HANDLE_EOF`) file read errors on the IOCP driver on Windows
- Fixed runtime builder ignoring `io_uring` custom builder when not using `IoUringCustom` driver variant

## `zincio` 0.2.29

**Released in November 11, 2026**

- Fixed compilation error when using targets for which `io_uring` 0.6 is used instead of `io_uring` 0.7 (Rust crate versions)

## `zincio` 0.2.28

**Released in November 11, 2026**

- Improved memory usage and performance for timer driver ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/27))
- The `io_uring` driver now doesn't cause iowait when possible ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/26))

## `zincio` 0.2.27

**Released in November 8, 2026**

- Fixed `send_to` failing with EFAULT when using `io_uring` ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/25))

## `zincio` 0.2.26

**Released in November 7, 2026**

- Added support for `AsFd` and `AsSocket` trait methods for I/O structs ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/22))
- Improved task correctness when the async runtime is shut down and dropped. ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/24))
- Improved I/O buffer-related soundness. ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/21))
- Improved UDP socket write correctness for QUIC. ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/23))
- The I/O driver now wakes up both reader and writer path properly. ([thank you, @Iaotle](https://github.com/ferronweb/zincio/pull/20))

## `zincio` 0.2.25

**Released in August 30, 2026**

- Optimized `io_uring` performance by reducing unnecessary atomic operations.
- Optimized `mio` (`epoll`/`kqueue`/`poll`) performance to reduce unnecessary system calls.

## `zincio` 0.2.24

**Released in August 27, 2026**

- Fixed compilation errors on `armv7-unknown-linux-*eabihf` and `aarch64-unknown-linux-*` targets.

## `zincio` 0.2.23

**Released in August 27, 2026**

- Improved resilience for internal integer conversion overflow edge cases.

## `zincio` 0.2.22

**Released in August 23, 2026**

- Renamed the project from `vibeio` to `zincio`.

## `vibeio` 0.2.21

**Released in August 21, 2026**

- Added Linux-specific `uring()` method to runtime builder.
- Added `spawn_detached` fast path for spawning tasks without join handles.
- Fixed some panics when runtime is shut down due to an internal runtime being already borrowed.
- Fixed some issues with `io_uring` wakers by using separate wakers for read and write interests.
- Improved `io_uring` performance (including bumping SQ size to 4096).
- Optimized executor and task management in multiple places.
- Optimized timer performance by skipping wheel and halving clock reads when idle.

## `vibeio` 0.2.20

**Released in August 16, 2026**

- Improved error reporting for some internal `vibeio` panics.
- `IoVectoredBuf` now requires `as_iovecs` to be implemented for the buffer type (similar with `IoVectoredBufMut` with `as_iovecs_mut`).

## `vibeio` 0.2.19

**Released in July 26, 2026**

- Added platform-specific (Apple, Linux, Unix, Windows) getters for file metadata.

## `vibeio` 0.2.18

**Released in July 24, 2026**

- Added support for `sendfile_exact()` on FreeBSD.
- `sendfile_exact()` now uses `sendfile` syscall directly when using poll-based I/O on Linux.

## `vibeio` 0.2.17

**Released in July 23, 2026**

- Fixed compilation errors when building for GNU/Hurd targets (caused by missing `sin_len` and `sin6_len` struct fields in `sockaddr_in` and `sockaddr_in6` respectively).
- Fixed event loop stalls when `poll` is used with `mio` (not `epoll`).

## `vibeio` 0.2.16

**Released in July 21, 2026**

- Fixed musl v1.2.x detection based on environment variables for updated `libc` crate versions.
- Optimized `CompletionBuffer` to avoid unnecessary boxed allocations when not needed.
- The event loop now flushes the I/O driver (like `io_uring` SQ or I/O completion ports) less frequently (when the batch size exceeds 64 tasks).

## `vibeio` 0.2.15

**Released in July 6, 2026**

- Fixed high latency caused by incorrect io_uring driver optimization

## `vibeio` 0.2.14

**Released in July 4, 2026**

- Added `AsyncReadPoll` and `AsyncWritePoll` traits for poll-based async read/write readiness interfaces.
- Added `PollUdpSocket` struct for poll-based UDP socket readiness interfaces.
- Added `time` Cargo feature to `vibeio-hyper` that can be optionally disabled.
- Added `try_io_readable` and `try_io_writable` methods to `PollUdpSocket`, `PollTcpStream`, and `PollUnixStream`.
- Applied some Linux-specific optimizations (`accept4`, `pipe2` system calls).
- Initial version of `vibeio-quinn` crate for poll-based QUIC socket readiness interfaces.
- `vibeio-hyper` now no longer depends on all the Cargo features of `vibeio`.

## `vibeio` 0.2.13

**Released in June 12, 2026**

- Added `TcpListener::from_std_poll` method for Windows.
- Fixed accepting TCP sockets for 32-bit Windows failing out with "unsupported socket family" error ([GitHub issue](https://github.com/ferronweb/ferron/issues/662))

## `vibeio` 0.2.12

**Released in May 27, 2026**

- Fixed a crash when mio (epoll, kqueue, poll) operation was interrupted.
- Performed several timer and executor optimizations

## `vibeio` 0.2.11

**Released in May 17, 2026**

- Fixed file descriptors not being freed when `io_uring` is used and there are pending operations on Linux 5.19+

## `vibeio` 0.2.10

**Released in May 2, 2026**

- Fixed busy looping related to timing events causing high CPU usage

## `vibeio` 0.2.9

**Released in April 27, 2026**

- Fixed an inconsistency on Windows when reading a file that has reached EOF

## `vibeio` 0.2.8

**Released in April 13, 2026**

- Added `fs::symlink_metadata` utility function

## `vibeio` 0.2.7

**Released in April 2, 2026**

- Fixed some panics related to integer underflow in the timer
- Fixed bugs related to dangling buffer pointers for stack-allocated buffers

## `vibeio` 0.2.6

**Released in March 24, 2026**

- Dropped the `tm-wheel` dependency in favor of a custom implementation

## `vibeio` 0.2.5

**Released in March 19, 2026**

- Performed some performance optimizations

## `vibeio` 0.2.4

**Released in March 19, 2026**

- Fixed compilation errors for 32-bit Windows targets

## `vibeio` 0.2.3

**Released in March 18, 2026**

- Fixed some panics when dropping the runtime with timer structs

## `vibeio` 0.2.2

**Released in March 17, 2026**

- Fixed some compilation errors on Linux targets with musl libc

## `vibeio` 0.2.1

**Released in March 17, 2026**

- Improved sendfile_exact correctness

## `vibeio` 0.2.0

**Released in March 17, 2026**

- Added support for cancelling `JoinHandle`s
- `sendfile_exact` and `splice_exact` functions now use `u64` for lengths instead of `usize`

## `vibeio` 0.1.0

**Released in March 14, 2026**

- First release
