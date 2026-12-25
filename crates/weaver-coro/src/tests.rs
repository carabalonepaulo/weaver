use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const ORD: Ordering = Ordering::SeqCst;

fn counter() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, ORD);
    }
}

#[test]
fn basic_resume_yield() {
    let n = counter();
    let n2 = n.clone();
    let co = Coro::new(move |mut ctx: Context| {
        n2.fetch_add(1, ORD);
        ctx.suspend();
        n2.fetch_add(10, ORD);
        ctx.suspend();
        n2.fetch_add(100, ORD);
    })
    .unwrap();

    assert!(!in_coroutine());
    assert_eq!(co.status(), State::Suspended);

    assert_eq!(co.resume(), Ok(State::Suspended));
    assert_eq!(n.load(ORD), 1);
    assert_eq!(co.status(), State::Suspended);

    assert_eq!(co.resume(), Ok(State::Suspended));
    assert_eq!(n.load(ORD), 11);

    assert_eq!(co.resume(), Ok(State::Dead));
    assert_eq!(n.load(ORD), 111);
    assert!(!in_coroutine());
    assert!(matches!(co.take_outcome(), Some(Outcome::Completed)));
    assert!(co.take_outcome().is_none());
}

#[test]
fn state_rules() {
    let co = Coro::new(|_ctx: Context| {}).unwrap();
    assert_eq!(co.resume(), Ok(State::Dead));
    assert_eq!(co.resume(), Err(Error::InvalidState));
    assert_eq!(co.cancel(), Err(Error::InvalidState));
}

#[test]
fn nested() {
    let order = Arc::new(Mutex::new(Vec::<i32>::new()));
    let order_outer = order.clone();

    let outer = Coro::new(move |mut ctx: Context| {
        order_outer.lock().unwrap().push(1);

        let order_inner = order_outer.clone();
        let inner = Coro::new(move |mut ictx: Context| {
            order_inner.lock().unwrap().push(2);
            ictx.suspend();
            order_inner.lock().unwrap().push(4);
        })
        .unwrap();

        assert_eq!(inner.resume(), Ok(State::Suspended));
        order_outer.lock().unwrap().push(3);
        assert_eq!(inner.resume(), Ok(State::Dead));
        order_outer.lock().unwrap().push(5);

        ctx.suspend();
        order_outer.lock().unwrap().push(6);
    })
    .unwrap();

    assert_eq!(outer.resume(), Ok(State::Suspended));
    assert_eq!(outer.resume(), Ok(State::Dead));
    assert_eq!(*order.lock().unwrap(), vec![1, 2, 3, 4, 5, 6]);
}

#[test]
fn cancel_runs_destructors() {
    let dropped = counter();
    let d = DropCounter(dropped.clone());

    let co = Coro::new(move |mut ctx: Context| {
        let _d = d;
        ctx.suspend();
        ctx.suspend();
        unreachable!("cancelled coroutine must not continue");
    })
    .unwrap();

    assert_eq!(co.resume(), Ok(State::Suspended));
    assert_eq!(dropped.load(ORD), 0);

    assert_eq!(co.cancel(), Ok(State::Dead));
    assert_eq!(dropped.load(ORD), 1);
    assert!(matches!(co.take_outcome(), Some(Outcome::Cancelled)));

    assert_eq!(co.resume(), Err(Error::InvalidState));
    assert_eq!(co.cancel(), Err(Error::InvalidState));
}

#[test]
fn cancel_before_first_resume() {
    let ran = Arc::new(AtomicBool::new(false));
    let dropped = counter();
    let d = DropCounter(dropped.clone());
    let ran2 = ran.clone();

    let co = Coro::new(move |_ctx: Context| {
        ran2.store(true, ORD);
        drop(d);
    })
    .unwrap();

    assert_eq!(co.cancel(), Ok(State::Dead));
    assert!(!ran.load(ORD));
    assert_eq!(dropped.load(ORD), 1);
    assert!(matches!(co.take_outcome(), Some(Outcome::Cancelled)));
}

#[test]
fn panic_is_caught_at_trampoline() {
    let co = Coro::new(|_ctx: Context| {
        panic!("boom");
    })
    .unwrap();

    assert_eq!(co.resume(), Ok(State::Dead));
    match co.take_outcome() {
        Some(Outcome::Panicked(payload)) => {
            assert_eq!(payload.downcast_ref::<&str>(), Some(&"boom"));
        }
        other => panic!("expected Panicked, got {other:?}"),
    }
    assert!(!in_coroutine());
}

#[test]
fn panic_runs_destructors_too() {
    let dropped = counter();
    let d = DropCounter(dropped.clone());
    let co = Coro::new(move |_ctx: Context| {
        let _d = d;
        panic!("boom");
    })
    .unwrap();

    assert_eq!(co.resume(), Ok(State::Dead));
    assert_eq!(dropped.load(ORD), 1);
    assert!(matches!(co.take_outcome(), Some(Outcome::Panicked(_))));
}

#[test]
fn swallowing_cancel_and_suspending_again_unwinds_again() {
    let dropped = counter();
    let d = DropCounter(dropped.clone());

    let co = Coro::new(move |mut ctx: Context| {
        let _d = d;
        let caught = std::panic::catch_unwind(AssertUnwindSafe(|| ctx.suspend()));
        assert!(caught.is_err(), "cancel must reach catch_unwind as unwind");
        // Swallowed the cancellation payload; suspending again must unwind
        // again instead of parking forever.
        ctx.suspend();
        unreachable!("second suspend must also unwind");
    })
    .unwrap();

    assert_eq!(co.resume(), Ok(State::Suspended));
    assert_eq!(co.cancel(), Ok(State::Dead));
    assert_eq!(dropped.load(ORD), 1);
    assert!(matches!(co.take_outcome(), Some(Outcome::Cancelled)));
}

#[test]
fn drop_suspended_coro_cancels_and_runs_destructors() {
    let dropped = counter();
    let d = DropCounter(dropped.clone());

    let co = Coro::new(move |mut ctx: Context| {
        let _d = d;
        ctx.suspend();
    })
    .unwrap();

    assert_eq!(co.resume(), Ok(State::Suspended));
    assert_eq!(dropped.load(ORD), 0);
    drop(co);
    assert_eq!(dropped.load(ORD), 1);
}

#[test]
fn nested_cancel() {
    let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let dropped = counter();
    let d = DropCounter(dropped.clone());

    let log_outer = log.clone();
    let outer = Coro::new(move |mut ctx: Context| {
        log_outer.lock().unwrap().push("outer-start");

        let log_inner = log_outer.clone();
        let d = d;
        let inner = Coro::new(move |mut ictx: Context| {
            let _d = d;
            log_inner.lock().unwrap().push("inner-start");
            ictx.suspend();
            log_inner.lock().unwrap().push("inner-end");
        })
        .unwrap();

        assert_eq!(inner.resume(), Ok(State::Suspended));
        assert_eq!(inner.cancel(), Ok(State::Dead));
        log_outer.lock().unwrap().push("outer-after-cancel");

        ctx.suspend();
        log_outer.lock().unwrap().push("outer-end");
    })
    .unwrap();

    assert_eq!(outer.resume(), Ok(State::Suspended));
    assert_eq!(dropped.load(ORD), 1);
    assert_eq!(outer.resume(), Ok(State::Dead));
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            "outer-start",
            "inner-start",
            "outer-after-cancel",
            "outer-end"
        ]
    );
}

#[inline(never)]
fn consume_stack(depth: u8) -> u64 {
    let mut buf = [0u8; 192 * 1024];
    let mut i = 0;
    while i < buf.len() {
        unsafe { core::ptr::write_volatile(&mut buf[i], (i as u8).wrapping_add(depth)) };
        i += 512;
    }
    let mut sum = 0u64;
    let mut i = 0;
    while i < buf.len() {
        sum += unsafe { core::ptr::read_volatile(&buf[i]) } as u64;
        i += 512;
    }
    sum
}

#[test]
fn large_frame_grows_stack() {
    let seen = counter();
    let seen2 = seen.clone();

    let co = Coro::with_options(
        move |mut ctx: Context| {
            seen2.fetch_add(1, ORD);
            core::hint::black_box(consume_stack(1));
            ctx.suspend();
            seen2.fetch_add(1, ORD);
            core::hint::black_box(consume_stack(2));
        },
        Options {
            stack_reserve: 1024 * 1024,
            stack_commit: 4096,
        },
    )
    .unwrap();

    assert_eq!(co.resume(), Ok(State::Suspended));
    assert_eq!(seen.load(ORD), 1);

    #[cfg(windows)]
    {
        // The kernel moved StackLimit down while the 192 KiB frame ran.
        assert!(co.ctx_limit() < co.stack_initial_limit());
    }

    assert_eq!(co.resume(), Ok(State::Dead));
    assert_eq!(seen.load(ORD), 2);
}

#[test]
fn pool_reuse() {
    let runs = counter();
    let mut pool = Pool::new(PoolOptions {
        stack_reserve: 64 * 1024,
        stack_commit: 4096,
        max_idle: 64,
    });

    let r = runs.clone();
    let co = pool
        .acquire(move |mut ctx: Context| {
            r.fetch_add(1, ORD);
            ctx.suspend();
            r.fetch_add(10, ORD);
        })
        .unwrap();
    assert_eq!(pool.active_count(), 1);

    assert_eq!(co.resume(), Ok(State::Suspended));
    // A suspended coroutine is not releasable; it comes back untouched.
    let co = match pool.release(co) {
        Ok(()) => panic!("suspended coroutine was released"),
        Err((err, co)) => {
            assert_eq!(err, Error::InvalidState);
            co
        }
    };
    assert_eq!(pool.active_count(), 1);

    assert_eq!(co.resume(), Ok(State::Dead));
    assert!(pool.release(co).is_ok());
    assert_eq!(pool.active_count(), 0);
    assert_eq!(pool.idle_count(), 1);

    let r2 = runs.clone();
    let co2 = pool
        .acquire(move |mut ctx: Context| {
            r2.fetch_add(1, ORD);
            ctx.suspend();
            r2.fetch_add(10, ORD);
        })
        .unwrap();
    assert_eq!(pool.idle_count(), 0);
    assert_eq!(pool.active_count(), 1);

    assert_eq!(co2.resume(), Ok(State::Suspended));
    assert_eq!(co2.resume(), Ok(State::Dead));
    assert!(pool.release(co2).is_ok());
    assert_eq!(runs.load(ORD), 22);
    assert_eq!(pool.active_count(), 0);
    assert_eq!(pool.idle_count(), 1);
}

#[test]
fn pool_reuses_coro_shell_allocation() {
    let mut pool = Pool::new(PoolOptions {
        stack_reserve: 64 * 1024,
        stack_commit: 4096,
        max_idle: 4,
    });
    let co = pool.acquire(|_ctx: Context| {}).unwrap();
    let addr = (&*co) as *const Coro as usize;
    assert_eq!(co.resume(), Ok(State::Dead));
    assert!(pool.release(co).is_ok());

    let co2 = pool.acquire(|_ctx: Context| {}).unwrap();
    let addr2 = (&*co2) as *const Coro as usize;
    assert_eq!(addr, addr2, "Coro shell must be recycled");
    assert_eq!(co2.resume(), Ok(State::Dead));
    assert!(pool.release(co2).is_ok());
}

#[test]
fn pool_cap() {
    let mut pool = Pool::new(PoolOptions {
        max_idle: 2,
        ..PoolOptions::default()
    });

    let mut cos: Vec<Box<Coro>> = (0..3)
        .map(|_| pool.acquire(|_ctx: Context| {}).unwrap())
        .collect();
    assert_eq!(pool.active_count(), 3);

    for co in &mut cos {
        assert_eq!(co.resume(), Ok(State::Dead));
    }
    for co in cos.drain(..) {
        assert!(pool.release(co).is_ok());
    }

    assert_eq!(pool.active_count(), 0);
    assert_eq!(pool.idle_count(), 2);
}

#[test]
fn pool_no_cache_when_max_idle_zero() {
    let mut pool = Pool::new(PoolOptions {
        max_idle: 0,
        ..PoolOptions::default()
    });
    let co = pool.acquire(|_ctx: Context| {}).unwrap();
    assert_eq!(co.resume(), Ok(State::Dead));
    assert!(pool.release(co).is_ok());
    assert_eq!(pool.idle_count(), 0);
}

#[test]
fn pool_growth_and_reset() {
    let mut pool = Pool::new(PoolOptions {
        stack_reserve: 1024 * 1024,
        stack_commit: 4096,
        max_idle: 64,
    });

    let co = pool
        .acquire(move |mut ctx: Context| {
            core::hint::black_box(consume_stack(1));
            ctx.suspend();
            core::hint::black_box(consume_stack(2));
        })
        .unwrap();

    assert_eq!(co.resume(), Ok(State::Suspended));
    assert_eq!(co.resume(), Ok(State::Dead));
    assert!(pool.release(co).is_ok());

    // Reuse after the reset; the frame must run again without stale state.
    let co2 = pool
        .acquire(move |mut ctx: Context| {
            core::hint::black_box(consume_stack(3));
            ctx.suspend();
            core::hint::black_box(consume_stack(4));
        })
        .unwrap();
    assert_eq!(co2.resume(), Ok(State::Suspended));
    assert_eq!(co2.resume(), Ok(State::Dead));
    assert!(pool.release(co2).is_ok());
}

// --- FPU state across yields ---

#[repr(C, align(16))]
struct FpuState([u8; 512]);

impl FpuState {
    fn new() -> FpuState {
        FpuState([0; 512])
    }

    fn save(&mut self) {
        unsafe { sys::fxsave_state(self.0.as_mut_ptr()) };
    }

    fn restore(&self) {
        unsafe { sys::fxrstor_state(self.0.as_ptr()) };
    }

    fn rounding(&self) -> u32 {
        let mx = u32::from_le_bytes([self.0[24], self.0[25], self.0[26], self.0[27]]);
        (mx >> 13) & 3
    }

    fn set_rounding(&mut self, mode: u32) {
        let mut mx = u32::from_le_bytes([self.0[24], self.0[25], self.0[26], self.0[27]]);
        mx = (mx & !(3 << 13)) | ((mode & 3) << 13);
        self.0[24..28].copy_from_slice(&mx.to_le_bytes());
    }
}

struct FpuGuard(FpuState);

impl Drop for FpuGuard {
    fn drop(&mut self) {
        self.0.restore();
    }
}

#[test]
fn fpu_state_across_yield() {
    let mut original = FpuState::new();
    original.save();
    let _guard = FpuGuard(FpuState(original.0));

    // Start the coroutine with round-down.
    let mut down = FpuState(original.0);
    down.set_rounding(1);
    down.restore();

    let seen = Arc::new(Mutex::new(Vec::<u32>::new()));
    let seen2 = seen.clone();

    let co = Coro::new(move |mut ctx: Context| {
        let check = |seen: &Arc<Mutex<Vec<u32>>>| {
            let mut st = FpuState::new();
            st.save();
            seen.lock().unwrap().push(st.rounding());
        };
        check(&seen2);
        ctx.suspend();
        check(&seen2);
        ctx.suspend();
        check(&seen2);
    })
    .unwrap();

    // Change the creator's rounding mode after create; the coroutine must
    // keep its own captured state and the creator must get its state back on
    // yield.
    let mut up = FpuState(original.0);
    up.set_rounding(2);
    up.restore();

    for expected in [State::Suspended, State::Suspended, State::Dead] {
        assert_eq!(co.resume(), Ok(expected));
        let mut main = FpuState::new();
        main.save();
        assert_eq!(main.rounding(), 2);
    }

    assert_eq!(co.status(), State::Dead);
    assert_eq!(*seen.lock().unwrap(), vec![1, 1, 1]);
}

#[test]
fn migrate_across_threads() {
    use std::sync::mpsc;

    let co: Box<Coro> = Coro::new(|mut ctx: Context| {
        for _ in 0..200 {
            ctx.suspend();
        }
    })
    .unwrap();

    // Persistent worker threads: bounce the coroutine main -> t1 -> t2 -> main.
    type Msg = (Box<Coro>, Result<State, Error>);
    let (to_t1, from_main) = mpsc::channel::<Box<Coro>>();
    let (to_main, from_t1) = mpsc::channel::<Msg>();
    let t1 = std::thread::spawn(move || {
        for co in from_main {
            let r = co.resume();
            to_main.send((co, r)).unwrap();
        }
    });

    let (to_t2, from_t1_b) = mpsc::channel::<Box<Coro>>();
    let (to_main_from_t2, from_t2) = mpsc::channel::<Msg>();
    let t2 = std::thread::spawn(move || {
        for co in from_t1_b {
            let r = co.resume();
            to_main_from_t2.send((co, r)).unwrap();
        }
    });

    let mut co = co;
    for i in 0..100 {
        to_t1.send(co).unwrap();
        let (c, r) = from_t1.recv().unwrap();
        assert_eq!(r, Ok(State::Suspended), "t1 bounce {i}");
        co = c;
        to_t2.send(co).unwrap();
        let (c, r) = from_t2.recv().unwrap();
        assert_eq!(r, Ok(State::Suspended), "t2 bounce {i}");
        co = c;
    }
    drop(to_t1);
    drop(to_t2);
    t1.join().unwrap();
    t2.join().unwrap();

    // Finish on a brand new thread.
    let handle = std::thread::spawn(move || {
        let c = co;
        let r = c.resume();
        (c, r)
    });
    let (c, r) = handle.join().unwrap();
    assert_eq!(r, Ok(State::Dead));
    drop(c);
}

#[test]
fn stress_many_coroutines() {
    const N: usize = 2000;

    let opts = Options {
        stack_reserve: 64 * 1024,
        stack_commit: 4096,
    };

    let mut cos: Vec<Box<Coro>> = (0..N)
        .map(|_| {
            Coro::with_options(
                |mut ctx: Context| {
                    ctx.suspend();
                },
                opts,
            )
            .unwrap()
        })
        .collect();

    for co in &mut cos {
        assert_eq!(co.resume(), Ok(State::Suspended));
    }
    for co in &cos {
        assert_eq!(co.status(), State::Suspended);
    }
    for co in &mut cos {
        assert_eq!(co.resume(), Ok(State::Dead));
    }
    for co in &cos {
        assert_eq!(co.status(), State::Dead);
    }
}

#[test]
fn stress_pool_reuse() {
    const N: usize = 10_000;

    let mut pool = Pool::new(PoolOptions {
        stack_reserve: 64 * 1024,
        stack_commit: 4096,
        max_idle: 64,
    });

    for _ in 0..N {
        let co = pool.acquire(|_ctx: Context| {}).unwrap();
        assert_eq!(co.resume(), Ok(State::Dead));
        assert!(pool.release(co).is_ok());
    }

    assert_eq!(pool.active_count(), 0);
    assert!(pool.idle_count() <= 64);
}

#[test]
fn user_data_slot_roundtrip_and_pool_reset() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static SEEN: AtomicUsize = AtomicUsize::new(0);

    let mut pool = Pool::new(PoolOptions {
        stack_reserve: 64 * 1024,
        stack_commit: 4096,
        max_idle: 4,
    });

    let co = pool
        .acquire(|_ctx: Context| {
            // Raw coroutines start with a null runtime slot.
            assert!(crate::current_user_data().is_null());
            crate::set_current_user_data(0x1234 as *mut ());
            assert_eq!(crate::current_user_data(), 0x1234 as *mut ());
            SEEN.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    assert_eq!(co.resume(), Ok(State::Dead));
    assert!(pool.release(co).is_ok());

    // A recycled shell starts with the slot cleared again.
    let co2 = pool
        .acquire(|_ctx: Context| {
            assert!(crate::current_user_data().is_null());
            crate::set_current_user_data(0x5678 as *mut ());
            assert_eq!(crate::current_user_data(), 0x5678 as *mut ());
        })
        .unwrap();
    assert_eq!(co2.resume(), Ok(State::Dead));
    assert!(pool.release(co2).is_ok());
    assert_eq!(SEEN.load(Ordering::SeqCst), 1);

    // Outside any coroutine the slot reads as null.
    assert!(crate::current_user_data().is_null());
}
