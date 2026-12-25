//! Explicit stack pool.
//!
//! Port of async/coro/pool.odin. The pool recycles the *stack allocation*
//! (reservation + guard + initial commit), never execution state:
//! [`Pool::acquire`] always returns a fresh logical coroutine (new entry, new
//! state). [`Pool::release`] only accepts dead coroutines; resetting the stack
//! decommits what the coroutine grew past the initial commit (Windows) or
//! returns the physical pages to the OS while keeping the guard page armed
//! (Linux).

use crate::{Coro, Context, DEFAULT_STACK_COMMIT, DEFAULT_STACK_RESERVE, Error, State, sys};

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
    free: Vec<sys::Stack>,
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
        let stack = match self.free.pop() {
            Some(stack) => stack,
            None => sys::stack_create(self.opts.stack_reserve, self.opts.stack_commit)?,
        };
        self.active += 1;
        Ok(Coro::from_stack(stack, f))
    }

    /// Releases a dead coroutine, recycling its stack.
    ///
    /// Returns [`Error::InvalidState`] for a coroutine that is not dead (or
    /// that was already released, or does not belong to a pool acquire); the
    /// coroutine is left untouched in the failure case.
    pub fn release(&mut self, coro: &mut Coro) -> Result<(), Error> {
        if coro.status() != State::Dead || self.active == 0 {
            return Err(Error::InvalidState);
        }
        let Some(stack) = coro.take_stack() else {
            return Err(Error::InvalidState);
        };

        self.active -= 1;

        if self.opts.max_idle == 0 || self.free.len() >= self.opts.max_idle {
            sys::stack_destroy(stack);
            return Ok(());
        }

        match sys::stack_reset(&stack, coro.ctx_limit()) {
            Ok(()) => {
                self.free.push(stack);
                Ok(())
            }
            Err(err) => {
                // The stack is no longer reusable; free it rather than leak.
                sys::stack_destroy(stack);
                Err(err)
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
        for stack in self.free.drain(..) {
            sys::stack_destroy(stack);
        }
    }
}
