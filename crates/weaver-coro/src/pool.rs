//! Explicit stack pool.
//!
//! Port of async/coro/pool.odin. The pool recycles the *stack allocation*
//! (reservation + guard + initial commit), never execution state:
//! [`Pool::acquire`] always returns a fresh logical coroutine (new entry, new
//! state). [`Pool::release`] only accepts dead coroutines; resetting the stack
//! decommits what the coroutine grew past the initial commit (Windows) or
//! returns the physical pages to the OS while keeping the guard page armed
//! (Linux).

use crate::{Context, Coro, DEFAULT_STACK_COMMIT, DEFAULT_STACK_RESERVE, Entry, Error, State, sys};

pub const DEFAULT_MAX_IDLE: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolOptions {
    pub stack_reserve: usize,
    pub stack_commit: usize,
    /// Maximum number of idle stacks cached. `0` disables caching.
    pub max_idle: usize,
}

impl Default for PoolOptions {
    fn default() -> Self {
        PoolOptions {
            stack_reserve: DEFAULT_STACK_RESERVE,
            stack_commit: DEFAULT_STACK_COMMIT,
            max_idle: DEFAULT_MAX_IDLE,
        }
    }
}

pub struct Pool {
    /// Idle coroutine shells (each with its stack already reset and attached).
    free: Vec<Box<Coro>>,
    active: usize,
    opts: PoolOptions,
}

impl Pool {
    pub fn new(opts: PoolOptions) -> Pool {
        let opts = PoolOptions {
            stack_reserve: if opts.stack_reserve == 0 {
                DEFAULT_STACK_RESERVE
            } else {
                opts.stack_reserve
            },
            stack_commit: if opts.stack_commit == 0 {
                DEFAULT_STACK_COMMIT
            } else {
                opts.stack_commit
            },
            max_idle: opts.max_idle,
        };
        Pool {
            free: Vec::new(),
            active: 0,
            opts,
        }
    }

    pub fn acquire<F>(&mut self, f: F) -> Result<Box<Coro>, Error>
    where
        F: FnOnce(Context) + Send + 'static,
    {
        self.acquire_entry(Box::new(f))
    }

    /// Acquires a coroutine for an already-boxed entry closure. When an idle
    /// shell is available it is reused directly (no `Box<Coro>` allocation)
    /// and the entry is stored without a second boxing pass.
    pub fn acquire_entry(&mut self, entry: Entry) -> Result<Box<Coro>, Error> {
        let mut coro = match self.free.pop() {
            Some(coro) => coro,
            None => {
                let stack = sys::stack_create(self.opts.stack_reserve, self.opts.stack_commit)?;
                Box::new(Coro::empty(Some(stack)))
            }
        };
        coro.reset(entry);
        self.active += 1;
        Ok(coro)
    }

    /// Releases a dead coroutine, recycling its shell and stack.
    ///
    /// Returns the error together with the coroutine for a coroutine that is
    /// not dead (or that does not belong to a pool acquire); the coroutine is
    /// left untouched in the failure case.
    pub fn release(&mut self, coro: Box<Coro>) -> Result<(), (Error, Box<Coro>)> {
        if coro.status() != State::Dead || self.active == 0 {
            return Err((Error::InvalidState, coro));
        }
        let mut coro = coro;
        let Some(stack) = coro.take_stack() else {
            return Err((Error::InvalidState, coro));
        };

        self.active -= 1;

        if self.opts.max_idle == 0 || self.free.len() >= self.opts.max_idle {
            sys::stack_destroy(stack);
            return Ok(());
        }

        match sys::stack_reset(&stack, coro.ctx_limit()) {
            Ok(()) => {
                coro.put_stack(stack);
                coro.clear_for_pool();
                self.free.push(coro);
                Ok(())
            }
            Err(err) => {
                // The stack is no longer reusable; free it rather than leak.
                sys::stack_destroy(stack);
                Err((err, coro))
            }
        }
    }

    pub fn idle_count(&self) -> usize {
        self.free.len()
    }

    pub fn active_count(&self) -> usize {
        self.active
    }

    pub fn options(&self) -> PoolOptions {
        self.opts
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        // Each pooled shell owns its stack; dropping the shell destroys it.
        self.free.clear();
    }
}
