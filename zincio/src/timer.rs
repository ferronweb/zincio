use std::{
    cell::RefCell,
    task::Waker,
    time::{Duration, Instant},
};

use slab::Slab;

/// Number of levels in the hierarchical timing wheel
const NUM_LEVELS: usize = 7;
/// Number of slots per level
const SLOTS_PER_LEVEL: usize = 64;
/// The type of bitmask that would fit every slot per lvel
type SlotBitmask = u64;

/// Unique identifier for a timer
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TimerHandle {
    slab_index: usize,
    generation: u64,
}

/// Entry stored in the slab for a timer
struct TimerEntry {
    waker: Waker,
    expiration_tick: u64,
    generation: u64,
    level: usize,
    slot: usize,
}

/// A hierarchical hashed timing wheel with 7 levels and 64 slots each.
/// One tick is equivalent to 1 millisecond.
///
/// The timing wheel uses a hierarchical design where:
/// - Level 0: 64 slots, each representing 1ms (covers 0-64ms)
/// - Level 1: 64 slots, each representing 64ms (covers 64ms-4.1s)
/// - Level 2: 64 slots, each representing 4.1s (covers 4.1s-4.4min)
/// - Level 3: 64 slots, each representing 4.4min (covers 4.4min-4.7h)
/// - Level 4: 64 slots, each representing 4.7h (covers 4.7h-12.6days)
/// - Level 5: 64 slots, each representing 12.6days (covers 12.6days-2.2years)
/// - Level 6: 64 slots, each representing 2.2years (covers 2.2years-~139years)
struct TimingWheel {
    /// Slab storage for all timer entries
    entries: Slab<TimerEntry>,
    /// The wheels for each level
    wheels: [Vec<Vec<usize>>; NUM_LEVELS],
    /// Current tick count (milliseconds since creation)
    current_tick: u64,
    /// Generation counter for handling timer reuse
    generation_counter: u64,
    /// The bit mask of wheel slots (used for min-expiration tracking).
    expiration: [SlotBitmask; NUM_LEVELS],
}

impl TimingWheel {
    #[inline]
    pub fn new() -> Self {
        Self {
            entries: Slab::new(),
            wheels: std::array::from_fn(|_| vec![Vec::new(); SLOTS_PER_LEVEL]),
            current_tick: 0,
            generation_counter: 0,
            expiration: std::array::from_fn(|_| 0),
        }
    }

    /// Check if the wheel is empty
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Get the current tick
    #[inline]
    pub fn now(&self) -> u64 {
        self.current_tick
    }

    /// Get the nearest wakeup tick (absolute), if any timer is scheduled.
    ///
    /// This is never later than the nearest expiration, but it's earlier if a slot has to be cascaded first.
    #[inline]
    pub fn nearest_wakeup(&mut self) -> Option<std::num::NonZeroU64> {
        let mut min_expiry = None;

        for (lvl, bitmap) in self.expiration.iter().enumerate() {
            if *bitmap == 0 {
                continue;
            }

            // Above level 0, the current slot holds only timers a full turn away, so it comes last
            let first_tick = (self.current_tick >> (6 * lvl)) + u64::from(lvl > 0); // 64 slots -> 6 bits per level
            let cursor = first_tick & (SLOTS_PER_LEVEL as u64 - 1);
            #[allow(clippy::cast_possible_truncation)]
            let rotated_bitmap = bitmap.rotate_right(cursor as u32); // Rotate bitmap so the current cursor aligns with bit 0

            // First tick of the nearest occupied slot. Above level 0, its timers are cascaded then
            let offset = rotated_bitmap.trailing_zeros();
            let slot_tick = (first_tick + u64::from(offset)) << (6 * lvl);
            if let Some(slot_tick) = std::num::NonZeroU64::new(slot_tick) {
                if min_expiry.is_none_or(|me| slot_tick < me) {
                    min_expiry = Some(slot_tick);
                }
            }

            // Continue the loop here, because earlier timers might not have
            // been cascaded down yet.
        }

        min_expiry
    }

    /// Insert a timer that expires at the given tick
    #[inline]
    pub fn insert(&mut self, waker: Waker, expiration_tick: u64) -> TimerHandle {
        let (level, slot) = self.calculate_level_and_slot(expiration_tick);

        self.generation_counter += 1;
        let generation = self.generation_counter;

        let slab_index = self.entries.insert(TimerEntry {
            waker,
            expiration_tick,
            generation,
            level,
            slot,
        });

        self.wheels[level][slot].push(slab_index);
        self.expiration[level] |= 1 << slot;

        TimerHandle {
            slab_index,
            generation,
        }
    }

    /// Remove a timer by its handle
    #[inline]
    pub fn remove(&mut self, handle: TimerHandle) {
        if let Some(entry) = self.entries.get(handle.slab_index) {
            if entry.generation == handle.generation {
                let level = entry.level;
                let slot = entry.slot;
                let slab_index = handle.slab_index;

                if let Some(pos) = self.wheels[level][slot]
                    .iter()
                    .position(|&idx| idx == slab_index)
                {
                    self.wheels[level][slot].remove(pos);
                    if self.wheels[level][slot].is_empty() {
                        self.expiration[level] &= !(1 << slot);
                    }
                }

                self.entries.remove(slab_index);
            }
        }
    }

    /// Advance the timing wheel by the given number of ticks
    /// Returns a vector of wakers that have expired
    /// This is optimized to only process slots that have timers, not every tick
    pub fn advance(&mut self, ticks: u64) -> Vec<Waker> {
        if ticks == 0 {
            return Vec::new();
        }

        let mut expired_wakers = Vec::new();
        let start_tick = self.current_tick;
        self.current_tick = self.current_tick.wrapping_add(ticks);

        // First, cascade timers from higher levels down to level 0
        // This must happen before processing level 0 slots
        self.cascade_all_levels(&mut expired_wakers, start_tick, ticks);

        let start_slot =
            usize::try_from(start_tick).expect("start_tick fits in usize") & (SLOTS_PER_LEVEL - 1);
        let end_slot = usize::try_from(self.current_tick).expect("current_tick fits in usize")
            & (SLOTS_PER_LEVEL - 1);

        if ticks >= SLOTS_PER_LEVEL as u64 {
            // We've wrapped around at least once, process all slots
            for slot in 0..SLOTS_PER_LEVEL {
                self.process_slot(0, slot, &mut expired_wakers);
            }
        } else if start_slot <= end_slot {
            // No wrap around, process slots in range
            for slot in start_slot..=end_slot {
                self.process_slot(0, slot, &mut expired_wakers);
            }
        } else {
            // Wrapped around, process from start to end, then 0 to end
            for slot in start_slot..SLOTS_PER_LEVEL {
                self.process_slot(0, slot, &mut expired_wakers);
            }
            for slot in 0..=end_slot {
                self.process_slot(0, slot, &mut expired_wakers);
            }
        }

        expired_wakers
    }

    /// Cascade all timers from higher levels down through the hierarchy
    /// This processes all slots at each level and moves timers to appropriate lower levels
    fn cascade_all_levels(&mut self, expired_wakers: &mut Vec<Waker>, start_tick: u64, ticks: u64) {
        let mut cascade_everything_below = false;
        for level in (1..NUM_LEVELS).rev() {
            if cascade_everything_below {
                // Upper layer has changed, so cascade everything below
                for slot in 0..SLOTS_PER_LEVEL {
                    self.process_slot(level, slot, expired_wakers);
                }
                continue;
            }

            let start_slot = usize::try_from(start_tick >> (6 * level))
                .expect("start_tick fits in usize")
                & (SLOTS_PER_LEVEL - 1);
            let end_slot = usize::try_from(self.current_tick >> (6 * level))
                .expect("current_tick fits in usize")
                & (SLOTS_PER_LEVEL - 1);

            if ticks >= (SLOTS_PER_LEVEL as u64) << (6 * level) {
                // We've wrapped around at least once, process all slots
                for slot in 0..SLOTS_PER_LEVEL {
                    self.process_slot(level, slot, expired_wakers);
                }
                cascade_everything_below = true;
            } else if start_slot <= end_slot {
                // No wrap around, process slots in range
                for slot in start_slot..=end_slot {
                    self.process_slot(level, slot, expired_wakers);
                }
                cascade_everything_below = start_slot != end_slot;
            } else {
                // Wrapped around, process from start to end, then 0 to end
                for slot in start_slot..SLOTS_PER_LEVEL {
                    self.process_slot(level, slot, expired_wakers);
                }
                for slot in 0..=end_slot {
                    self.process_slot(level, slot, expired_wakers);
                }
                cascade_everything_below = true;
            }
        }
    }

    /// Process timers at a specific level in the timer wheel.
    #[inline]
    fn process_slot(&mut self, level: usize, slot: usize, expired_wakers: &mut Vec<Waker>) {
        let timers_to_process: Vec<usize> = std::mem::take(&mut self.wheels[level][slot]);

        let mut all_expired = true;

        for slab_index in timers_to_process {
            if let Some(entry) = self.entries.get(slab_index) {
                if entry.expiration_tick <= self.current_tick {
                    // Timer has expired
                    let entry = self.entries.remove(slab_index);
                    expired_wakers.push(entry.waker);
                } else {
                    // Re-calculate the appropriate level and slot based on remaining delay
                    let (new_level, new_slot) =
                        self.calculate_level_and_slot(entry.expiration_tick);
                    if new_level == level && new_slot == slot {
                        all_expired = false;
                    }

                    if let Some(entry) = self.entries.get_mut(slab_index) {
                        entry.level = new_level;
                        entry.slot = new_slot;
                    }
                    self.wheels[new_level][new_slot].push(slab_index);
                    self.expiration[new_level] |= 1 << new_slot;
                }
            }
        }

        if all_expired {
            self.expiration[level] &= !(1 << slot);
        }
    }

    /// Calculate the appropriate level and slot for a given delay
    #[inline]
    fn calculate_level_and_slot(&self, expiration_tick: u64) -> (usize, usize) {
        let delay = expiration_tick.saturating_sub(self.current_tick);
        let mut level = 0;
        loop {
            let level_shift = 6 * level;

            if level == NUM_LEVELS - 1 {
                // Top level: use the highest bits
                let slot = usize::try_from(
                    (expiration_tick >> level_shift) & (SLOTS_PER_LEVEL as u64 - 1),
                )
                .expect("slot index fits in usize");
                return (level, slot);
            }

            // Check if delay fits in this level
            let max_for_level = ((SLOTS_PER_LEVEL as u64) << level_shift) - 1;
            if delay <= max_for_level {
                let slot = usize::try_from(
                    (expiration_tick >> level_shift) & (SLOTS_PER_LEVEL as u64 - 1),
                )
                .expect("slot index fits in usize");
                return (level, slot);
            }

            level += 1;
        }
    }
}

impl Default for TimingWheel {
    fn default() -> Self {
        Self::new()
    }
}

pub struct Timer {
    // The timer wheel will overflow after ~139 years of waiting,
    // but running for that long is very unlikely.
    wheel: RefCell<TimingWheel>,
    instant: RefCell<Instant>,
}

impl Timer {
    #[inline]
    pub fn new() -> Self {
        Self {
            wheel: RefCell::new(TimingWheel::new()),
            instant: RefCell::new(Instant::now()),
        }
    }

    #[inline]
    pub fn submit(&self, deadline: Instant, waker: Waker) -> Option<TimerHandle> {
        let millis = u64::try_from(
            deadline
                .saturating_duration_since(*self.instant.borrow())
                .as_millis(),
        )
        .ok()?; // If conversion fails, deadline is too long, just return None.
        if millis < 1 {
            // If the duration is less than 1 millisecond, wake the task immediately
            // One tick is equivalent to 1 millisecond.
            waker.wake();
            return None;
        }
        let mut wheel = self.wheel.borrow_mut();
        let now = wheel.now();
        Some(wheel.insert(waker, now + millis))
    }

    /// Whether the timer has not fired yet and will wake the task that `waker` wakes
    #[inline]
    pub fn will_wake(&self, handle: TimerHandle, waker: &Waker) -> bool {
        self.wheel
            .borrow()
            .entries
            .get(handle.slab_index)
            .is_some_and(|entry| {
                entry.generation == handle.generation && entry.waker.will_wake(waker)
            })
    }

    #[inline]
    pub fn cancel(&self, handle: TimerHandle) {
        let mut wheel = self.wheel.borrow_mut();
        wheel.remove(handle);
    }

    #[inline]
    pub fn spin_and_get_deadline(&self) -> (Option<Duration>, bool) {
        if self.wheel.borrow().is_empty() {
            // Just reset the instant in the fast path with empty timer wheel,
            // to bypass the timing wheel in the next call.
            //
            // Also, this would prevent wasting the cursor.
            *self.instant.borrow_mut() = Instant::now();
            return (None, false);
        }

        let mut instant = self.instant.borrow_mut();
        let mut wheel = self.wheel.borrow_mut();
        let elapsed = Instant::now().saturating_duration_since(*instant);
        let ticks = u64::try_from(elapsed.as_millis()).expect("elapsed milliseconds fit in u64");
        *instant += Duration::from_millis(ticks); // Round up to the tick resolution (1ms)
        let mut woken_up = false;

        for waker in wheel.advance(ticks) {
            waker.wake();
            woken_up = true;
        }

        // The deadline is absolute, so we need to subtract the current time to get the relative deadline
        // If there's a deadline, we need to ensure it's at least 1ms to avoid busy looping
        let now_tick = wheel.now();
        (
            wheel.nearest_wakeup().map(|deadline| {
                Duration::from_millis(deadline.get().saturating_sub(now_tick).max(1))
            }),
            woken_up,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::task::Waker;
    use std::time::Duration;

    struct MockWakerInner(Arc<Mutex<u32>>);

    impl std::task::Wake for MockWakerInner {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            *self.0.lock().unwrap() += 1;
        }
    }

    fn mock_waker(counter: Arc<Mutex<u32>>) -> Waker {
        Waker::from(Arc::new(MockWakerInner(counter)))
    }

    /// Advances from wakeup to wakeup, like the executor, and counts the wakeups before the last one
    fn advance_to_next_expiration(wheel: &mut TimingWheel) -> (Vec<Waker>, usize) {
        let mut early_wakeups = 0;
        loop {
            let nearest = wheel
                .nearest_wakeup()
                .expect("there should be nearest wakeup (but there isn't one)");
            let expired = wheel.advance(nearest.get() - wheel.now());
            if !expired.is_empty() {
                return (expired, early_wakeups);
            }
            early_wakeups += 1;
        }
    }

    #[test]
    fn test_timer_submit_and_deadline() {
        let timer = Timer::new();
        let counter = Arc::new(Mutex::new(0));
        let waker = mock_waker(counter.clone());

        let _handle = timer.submit(Instant::now() + Duration::from_millis(50), waker);

        let (deadline, _woken_up) = timer.spin_and_get_deadline();
        assert!(deadline.is_some());
        let ms = deadline.unwrap().as_millis();
        assert!(
            (40..=50).contains(&ms),
            "Deadline should be between 45ms and 50ms, got {ms}"
        );
    }

    #[test]
    fn test_timer_cancel() {
        let timer = Timer::new();
        let counter = Arc::new(Mutex::new(0));
        let waker = mock_waker(counter.clone());

        let handle = timer
            .submit(Instant::now() + Duration::from_millis(100), waker)
            .expect("Failed to submit timer");
        timer.cancel(handle);

        let (deadline, _woken_up) = timer.spin_and_get_deadline();
        assert!(deadline.is_none());
    }

    #[test]
    fn test_timer_expires_when_spun_more_often_than_a_tick() {
        let timer = Timer::new();
        let counter = Arc::new(Mutex::new(0));
        let waker = mock_waker(counter.clone());

        let start = Instant::now();
        let _handle = timer.submit(start + Duration::from_millis(20), waker);

        while *counter.lock().unwrap() == 0 {
            assert!(start.elapsed() < Duration::from_millis(200)); // 10x the delay
            std::thread::sleep(Duration::from_micros(50)); // 50us < 1ms
            timer.spin_and_get_deadline();
        }

        assert!(start.elapsed() > Duration::from_millis(19)); // 20ms - 1ms for some headroom
    }

    #[test]
    fn test_timing_wheel_empty() {
        let mut wheel = TimingWheel::new();
        assert!(wheel.is_empty());
        assert_eq!(wheel.now(), 0);
        assert!(wheel.nearest_wakeup().is_none());
    }

    #[test]
    fn test_timing_wheel_insert_and_expire_single() {
        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));
        let waker = mock_waker(counter.clone());

        let _handle = wheel.insert(waker, 10);
        assert!(!wheel.is_empty());
        assert_eq!(
            wheel.nearest_wakeup(),
            Some(std::num::NonZeroU64::new(10).unwrap())
        );

        let expired = wheel.advance(9);
        assert!(expired.is_empty());
        assert_eq!(wheel.now(), 9);

        let expired = wheel.advance(1);
        assert_eq!(expired.len(), 1);
        assert!(wheel.is_empty());
        assert!(wheel.nearest_wakeup().is_none());
    }

    #[test]
    fn test_timing_wheel_insert_and_expire_immediate() {
        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));
        let waker = mock_waker(counter.clone());

        let _handle = wheel.insert(waker, 0);
        // Note: nearest_wakeup returns None for tick 0 because NonZeroU64 can't represent 0
        // But the timer is still in the wheel
        assert!(!wheel.is_empty());

        let expired = wheel.advance(1);
        assert_eq!(expired.len(), 1);
        assert!(wheel.is_empty());
        assert!(wheel.nearest_wakeup().is_none());
    }

    #[test]
    fn test_timing_wheel_cancel() {
        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));
        let waker = mock_waker(counter.clone());

        let handle = wheel.insert(waker, 100);
        assert!(!wheel.is_empty());

        wheel.remove(handle);
        assert!(wheel.is_empty());
        assert!(wheel.nearest_wakeup().is_none());
    }

    #[test]
    fn test_timing_wheel_cancel_wrong_generation() {
        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));
        let waker = mock_waker(counter.clone());

        let first_handle = wheel.insert(waker, 100);
        wheel.remove(first_handle);

        // Same slab_index but different generation
        let waker2 = mock_waker(counter.clone());
        let second_handle = wheel.insert(waker2, 200);

        wheel.remove(first_handle);
        assert!(!wheel.is_empty());
        assert_eq!(
            wheel.nearest_wakeup(),
            Some(std::num::NonZeroU64::new(192).unwrap()) // 200 is in the slot from 192 on
        );

        wheel.remove(second_handle);
        assert!(wheel.is_empty());
    }

    #[test]
    fn test_timing_wheel_multiple_timers_same_slot() {
        let mut wheel = TimingWheel::new();
        let counter1 = Arc::new(Mutex::new(0));
        let counter2 = Arc::new(Mutex::new(0));
        let counter3 = Arc::new(Mutex::new(0));

        let _h1 = wheel.insert(mock_waker(counter1.clone()), 50);
        let _h2 = wheel.insert(mock_waker(counter2.clone()), 50);
        let _h3 = wheel.insert(mock_waker(counter3.clone()), 50);

        assert_eq!(
            wheel.nearest_wakeup(),
            Some(std::num::NonZeroU64::new(50).unwrap())
        );

        let expired = wheel.advance(50);
        assert_eq!(expired.len(), 3);

        for waker in expired {
            waker.wake();
        }

        assert_eq!(*counter1.lock().unwrap(), 1);
        assert_eq!(*counter2.lock().unwrap(), 1);
        assert_eq!(*counter3.lock().unwrap(), 1);
    }

    #[test]
    fn test_timing_wheel_multiple_timers_different_levels() {
        let mut wheel = TimingWheel::new();
        let counter1 = Arc::new(Mutex::new(0));
        let counter2 = Arc::new(Mutex::new(0));
        let counter3 = Arc::new(Mutex::new(0));

        // Level 0: 1-63ms
        let _h1 = wheel.insert(mock_waker(counter1.clone()), 10);
        // Level 1: 64-4095ms
        let _h2 = wheel.insert(mock_waker(counter2.clone()), 100);
        // Level 2: 4096-262143ms
        let _h3 = wheel.insert(mock_waker(counter3.clone()), 5000);

        assert_eq!(
            wheel.nearest_wakeup(),
            Some(std::num::NonZeroU64::new(10).unwrap())
        );

        // 4900 + 90 + 10 = 5000
        let expired = wheel.advance(10);
        assert_eq!(expired.len(), 1);
        expired.into_iter().for_each(std::task::Waker::wake);
        assert_eq!(*counter1.lock().unwrap(), 1);

        let expired = wheel.advance(90);
        assert_eq!(expired.len(), 1);
        expired.into_iter().for_each(std::task::Waker::wake);
        assert_eq!(*counter2.lock().unwrap(), 1);

        let expired = wheel.advance(4900);
        assert_eq!(expired.len(), 1);
        expired.into_iter().for_each(std::task::Waker::wake);
        assert_eq!(*counter3.lock().unwrap(), 1);
    }

    #[test]
    fn test_timing_wheel_large_advance() {
        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));
        let waker = mock_waker(counter.clone());

        let _handle = wheel.insert(waker, 1000);

        let expired = wheel.advance(1000);
        assert_eq!(expired.len(), 1);
        assert_eq!(wheel.now(), 1000);
    }

    #[test]
    fn test_timing_wheel_wrap_around_level_0() {
        let mut wheel = TimingWheel::new();
        let counter1 = Arc::new(Mutex::new(0));
        let counter2 = Arc::new(Mutex::new(0));

        // Insert timer at slot 63 (near wrap)
        let _h1 = wheel.insert(mock_waker(counter1.clone()), 63);
        // Insert timer that wraps around
        let _h2 = wheel.insert(mock_waker(counter2.clone()), 65);

        let expired = wheel.advance(65);
        assert_eq!(expired.len(), 2);
    }

    #[test]
    fn test_timing_wheel_nearest_wakeup_updates() {
        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));

        let _h1 = wheel.insert(mock_waker(counter.clone()), 100);
        assert_eq!(
            wheel.nearest_wakeup(),
            Some(std::num::NonZeroU64::new(64).unwrap()) // 100 is in the slot from 64 on
        );

        let _h2 = wheel.insert(mock_waker(counter.clone()), 50);
        assert_eq!(
            wheel.nearest_wakeup(),
            Some(std::num::NonZeroU64::new(50).unwrap())
        );

        let _h3 = wheel.insert(mock_waker(counter.clone()), 200);
        assert_eq!(
            wheel.nearest_wakeup(),
            Some(std::num::NonZeroU64::new(50).unwrap())
        );

        wheel.advance(50);
        assert_eq!(
            wheel.nearest_wakeup(),
            Some(std::num::NonZeroU64::new(64).unwrap()) // 100 is in the slot from 64 on
        );
    }

    #[test]
    fn test_timing_wheel_boundary_values() {
        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));

        // Test boundary: exactly 63 (last slot of level 0)
        let _h1 = wheel.insert(mock_waker(counter.clone()), 63);
        let expired = wheel.advance(63);
        assert_eq!(expired.len(), 1);

        // Test boundary: exactly 64 (first slot of level 1)
        let _h2 = wheel.insert(mock_waker(counter.clone()), 64);
        let expired = wheel.advance(64);
        assert_eq!(expired.len(), 1);

        // Test boundary: 4095 (last slot of level 1)
        let _h3 = wheel.insert(mock_waker(counter.clone()), 4095);
        let expired = wheel.advance(4095);
        assert_eq!(expired.len(), 1);

        // Test boundary: 4096 (first slot of level 2)
        let _h4 = wheel.insert(mock_waker(counter.clone()), 4096);
        let expired = wheel.advance(4096);
        assert_eq!(expired.len(), 1);
    }

    #[test]
    fn test_timing_wheel_boundary_values_absolute() {
        let counter = Arc::new(Mutex::new(0));

        {
            let mut wheel = TimingWheel::new();
            // Test boundary: exactly 63 (last slot of level 0)
            let _h1 = wheel.insert(mock_waker(counter.clone()), 63);
            let expired = wheel.advance(63);
            assert_eq!(expired.len(), 1);
        }

        {
            let mut wheel = TimingWheel::new();
            // Test boundary: exactly 64 (first slot of level 1)
            let _h2 = wheel.insert(mock_waker(counter.clone()), 64);
            let expired = wheel.advance(64);
            assert_eq!(expired.len(), 1);
        }

        {
            let mut wheel = TimingWheel::new();
            // Test boundary: 4095 (last slot of level 1)
            let _h3 = wheel.insert(mock_waker(counter.clone()), 4095);
            let expired = wheel.advance(4095);
            assert_eq!(expired.len(), 1);
        }

        {
            let mut wheel = TimingWheel::new();
            // Test boundary: 4096 (first slot of level 2)
            let _h4 = wheel.insert(mock_waker(counter.clone()), 4096);
            let expired = wheel.advance(4096);
            assert_eq!(expired.len(), 1);
        }
    }

    #[test]
    fn test_timing_wheel_zero_advance() {
        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));
        let waker = mock_waker(counter.clone());

        let _handle = wheel.insert(waker, 100);
        let expired = wheel.advance(0);
        assert!(expired.is_empty());
        assert_eq!(wheel.now(), 0);
    }

    #[test]
    fn test_timing_wheel_cascade_from_higher_levels() {
        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));

        // Insert timer at level 2 (4096+)
        let _handle = wheel.insert(mock_waker(counter.clone()), 5000);

        let expired = wheel.advance(5000);
        assert_eq!(expired.len(), 1);
    }

    #[test]
    fn test_timing_wheel_many_timers() {
        let mut wheel = TimingWheel::new();
        let mut handles = Vec::new();
        let counter = Arc::new(Mutex::new(0));

        for i in 1..=100 {
            let waker = mock_waker(counter.clone());
            let handle = wheel.insert(waker, i * 10);
            handles.push(handle);
        }

        assert_eq!(
            wheel.nearest_wakeup(),
            Some(std::num::NonZeroU64::new(10).unwrap())
        );

        for (i, handle) in handles.iter().enumerate() {
            if i % 2 == 0 {
                wheel.remove(*handle);
            }
        }

        let expired = wheel.advance(1000);
        assert_eq!(expired.len(), 50);
    }

    #[test]
    fn test_timing_wheel_reinsert_on_early_wake() {
        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));
        let waker = mock_waker(counter.clone());

        let _handle = wheel.insert(waker, 100);

        let expired = wheel.advance(50);
        assert!(expired.is_empty());
        assert!(!wheel.is_empty());

        assert_eq!(
            wheel.nearest_wakeup(),
            Some(std::num::NonZeroU64::new(64).unwrap())
        );

        let expired = wheel.advance(14);
        assert!(expired.is_empty());
        assert_eq!(
            wheel.nearest_wakeup(),
            Some(std::num::NonZeroU64::new(100).unwrap())
        );

        let expired = wheel.advance(36);
        assert_eq!(expired.len(), 1);
    }

    #[test]
    fn test_timing_wheel_expires_on_time_after_earlier_ticks() {
        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));

        let _first = wheel.insert(mock_waker(counter.clone()), 10);
        assert_eq!(wheel.advance(10).len(), 1);

        let _second = wheel.insert(mock_waker(counter.clone()), 15);
        assert_eq!(wheel.advance(5).len(), 1);
    }

    #[test]
    fn test_timing_wheel_mixed_wakeups() {
        /*
        let _ = timeout(Duration::from_millis(100), sleep(Duration::from_millis(70))).await;
        sleep(Duration::from_millis(200)).await;
        */

        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));

        let first = wheel.insert(mock_waker(counter.clone()), 100);
        let second = wheel.insert(mock_waker(counter.clone()), 70);

        for waker in advance_to_next_expiration(&mut wheel).0 {
            waker.wake();
        }

        wheel.remove(first);
        wheel.remove(second);

        let third_expiration_tick = wheel.now() + 200;
        let _third = wheel.insert(mock_waker(counter.clone()), third_expiration_tick);
        for waker in advance_to_next_expiration(&mut wheel).0 {
            waker.wake();
        }

        assert_eq!(*counter.lock().unwrap(), 2);
    }

    #[test]
    fn test_timing_wheel_l0_edge_case() {
        let mut wheel = TimingWheel::new();

        let counter = Arc::new(Mutex::new(0));
        let first = wheel.insert(mock_waker(counter.clone()), 60);
        let _second = wheel.insert(mock_waker(counter.clone()), 70);

        for waker in advance_to_next_expiration(&mut wheel).0 {
            waker.wake();
        }
        assert_eq!(wheel.now(), 60);
        wheel.remove(first);

        let _first_continued = wheel.insert(mock_waker(counter.clone()), 120);
        for waker in advance_to_next_expiration(&mut wheel).0 {
            waker.wake();
        }
        assert_eq!(wheel.now(), 70); // It should be second, not first_continued!
    }

    #[test]
    fn test_timing_wheel_lu_edge_case() {
        let mut wheel = TimingWheel::new();

        let counter = Arc::new(Mutex::new(0));
        let _first = wheel.insert(mock_waker(counter.clone()), 100);
        let _second = wheel.insert(mock_waker(counter.clone()), 4085);

        for waker in wheel.advance(50) {
            waker.wake();
        }

        for waker in advance_to_next_expiration(&mut wheel).0 {
            waker.wake();
        }
        assert_eq!(wheel.now(), 100);
    }

    #[test]
    fn test_timing_wheel_nearest_wakeup_full_turn_away() {
        let mut wheel = TimingWheel::new();
        let counter = Arc::new(Mutex::new(0));

        let _first = wheel.insert(mock_waker(counter.clone()), 40);
        assert_eq!(wheel.advance(40).len(), 1);

        // Level 1, in the slot of the current tick
        let _full_turn = wheel.insert(mock_waker(counter.clone()), 40 + 4080);
        let _nearest = wheel.insert(mock_waker(counter.clone()), 40 + 100);
        assert_eq!(wheel.nearest_wakeup(), std::num::NonZeroU64::new(128)); // 140 is in the slot from 128 on
    }

    #[test]
    fn test_timing_wheel_early_wakeups() {
        for level in 0..NUM_LEVELS {
            for start in [0, 1, 63, 64, 100, 4095, 4096, 300_000] {
                for delay in [1u64 << (6 * level), (64 << (6 * level)) - 1] {
                    let mut wheel = TimingWheel::new();
                    wheel.advance(start);
                    let _handle = wheel.insert(mock_waker(Arc::new(Mutex::new(0))), start + delay);

                    let (expired, early_wakeups) = advance_to_next_expiration(&mut wheel);
                    assert_eq!(expired.len(), 1);
                    assert_eq!(wheel.now(), start + delay);
                    assert!(early_wakeups <= level); // At most one per level above 0
                }
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes minutes
    fn test_timing_wheel_matches_list_of_deadlines() {
        let mut seed: u64 = 1;
        let mut random = move |below: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % below
        };

        for run in 0..700 {
            // Every level, up to the last one
            let max_delay = (64u64 << (6 * (run % NUM_LEVELS as u64))) - 1;
            let mut wheel = TimingWheel::new();
            let mut timers: Vec<(u64, TimerHandle)> = Vec::new();

            for _ in 0..200 {
                let longest = 1 + random(max_delay);
                match random(4) {
                    0 | 1 => {
                        let delay = 1 + random(longest);
                        let deadline = wheel.now() + delay;
                        let waker = mock_waker(Arc::new(Mutex::new(0)));
                        timers.push((deadline, wheel.insert(waker, deadline)));
                    }
                    2 if !timers.is_empty() => {
                        #[allow(clippy::cast_possible_truncation)]
                        let index = random(timers.len() as u64) as usize;
                        wheel.remove(timers.swap_remove(index).1);
                    }
                    _ => {
                        wheel.advance(random(longest));
                        let now = wheel.now();
                        timers.retain(|(deadline, _)| *deadline > now);
                    }
                }

                let nearest = timers.iter().map(|(deadline, _)| *deadline).min();
                let wakeup = wheel.nearest_wakeup().map(std::num::NonZeroU64::get);
                assert_eq!(wakeup.is_some(), nearest.is_some());
                assert!(wakeup.is_none_or(|tick| tick > wheel.now()));
                assert!(wakeup <= nearest);
                assert_eq!(wheel.entries.len(), timers.len());
            }

            timers.sort_unstable_by_key(|(deadline, _)| *deadline);
            for same_deadline in timers.chunk_by(|a, b| a.0 == b.0) {
                let (expired, _) = advance_to_next_expiration(&mut wheel);
                assert_eq!(wheel.now(), same_deadline[0].0);
                assert_eq!(expired.len(), same_deadline.len());
            }
            assert!(wheel.is_empty());
        }
    }
}
