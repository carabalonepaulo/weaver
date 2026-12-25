// Linux x86_64 backend.
//
// Port of async/coro/{switch_amd64_sysv,stack_linux}.odin. Only rsp and the
// callee-saved GPRs are saved; fxsave/fxrstor still preserves MXCSR and the
// x87 control word (callee-saved on SysV).

use core::arch::global_asm;

pub const PAGE_SIZE: usize = 4096;

#[repr(C, align(16))]
pub struct Ctx {
    pub fpu: [u8; 512], // 0   FXSAVE area: x87, MXCSR, xmm0..15
    pub rsp: usize,     // 512
    pub rbx: usize,     // 520
    pub rbp: usize,     // 528
    pub r12: usize,     // 536
    pub r13: usize,     // 544   also carries `co` into the trampoline
    pub r14: usize,     // 552
    pub r15: usize,     // 560
}

impl Ctx {
    // Linux has no TEB stack-limit to track; stacks grow by faulting pages
    // of the whole demand-zero mapping.
    pub(crate) fn grown_limit(&self) -> usize {
        0
    }

    pub const ZERO: Ctx = Ctx {
        fpu: [0; 512],
        rsp: 0,
        rbx: 0,
        rbp: 0,
        r12: 0,
        r13: 0,
        r14: 0,
        r15: 0,
    };
}

const _: () = {
    assert!(core::mem::size_of::<Ctx>() == 576);
    assert!(core::mem::offset_of!(Ctx, fpu) == 0);
    assert!(core::mem::offset_of!(Ctx, rsp) == 512);
    assert!(core::mem::offset_of!(Ctx, r13) == 544);
};

global_asm!(
    ".text",
    ".globl coro_naked_switch",
    ".p2align 4",
    "coro_naked_switch:",
    "fxsave [rdi]",
    "mov [rdi + 512], rsp",
    "mov [rdi + 520], rbx",
    "mov [rdi + 528], rbp",
    "mov [rdi + 536], r12",
    "mov [rdi + 544], r13",
    "mov [rdi + 552], r14",
    "mov [rdi + 560], r15",
    "fxrstor [rsi]",
    "mov r15, [rsi + 560]",
    "mov r14, [rsi + 552]",
    "mov r13, [rsi + 544]",
    "mov r12, [rsi + 536]",
    "mov rbp, [rsi + 528]",
    "mov rbx, [rsi + 520]",
    // First argument for the trampoline (rdi), same slot convention as Odin.
    "mov rdi, [rsi + 544]",
    "mov rsp, [rsi + 512]",
    "ret",
);

unsafe extern "C" {
    fn coro_naked_switch(from: *mut Ctx, to: *mut Ctx);
}

#[inline]
pub unsafe fn switch_ctx(from: *mut Ctx, to: *mut Ctx) {
    unsafe { coro_naked_switch(from, to) }
}

#[inline]
pub unsafe fn fxsave_state(p: *mut u8) {
    unsafe {
        core::arch::asm!(
            "fxsave [{0}]",
            in(reg) p,
            options(nostack, preserves_flags),
        );
    }
}

#[allow(dead_code)] // used by the FPU regression test
#[inline]
pub unsafe fn fxrstor_state(p: *const u8) {
    unsafe {
        core::arch::asm!(
            "fxrstor [{0}]",
            in(reg) p,
            options(nostack, preserves_flags),
        );
    }
}

#[derive(Clone, Copy)]
pub struct Stack {
    pub base: usize,          // start of the mapping
    pub top: usize,           // base + reserve
    pub reserve: usize,
    pub initial_limit: usize, // first usable page (above the guard)
}

fn align_up_page(n: usize) -> usize {
    (n + PAGE_SIZE - 1) & !(PAGE_SIZE - 1)
}

pub fn stack_create(reserve: usize, commit: usize) -> Result<Stack, crate::Error> {
    if reserve == 0 || commit == 0 {
        return Err(crate::Error::InvalidArgument);
    }
    let reserve = align_up_page(reserve);
    let commit = align_up_page(commit);
    if commit > reserve || reserve < 2 * PAGE_SIZE {
        return Err(crate::Error::InvalidArgument);
    }

    unsafe {
        let addr = libc::mmap(
            core::ptr::null_mut(),
            reserve,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
            -1,
            0,
        );
        if addr == libc::MAP_FAILED {
            return Err(crate::Error::OutOfMemory);
        }
        let base = addr as usize;
        let top = base + reserve;
        let initial_limit = base + PAGE_SIZE;
        if libc::mprotect(addr, PAGE_SIZE, libc::PROT_NONE) != 0 {
            libc::munmap(addr, reserve);
            return Err(crate::Error::OutOfMemory);
        }

        Ok(Stack {
            base,
            top,
            reserve,
            initial_limit,
        })
    }
}

pub fn stack_destroy(stack: Stack) {
    if stack.base != 0 {
        unsafe {
            libc::munmap(stack.base as *mut _, stack.reserve);
        }
    }
}

// Linux has no TEB stack-limit to track. The whole mapping is demand-zero;
// MADV_DONTNEED returns the used physical pages to the OS and leaves the guard
// page armed.
pub fn stack_reset(stack: &Stack, _grown_limit: usize) -> Result<(), crate::Error> {
    let len = stack.top - stack.initial_limit;
    if len > 0 {
        let rc = unsafe {
            libc::madvise(
                stack.initial_limit as *mut _,
                len,
                libc::MADV_DONTNEED,
            )
        };
        if rc != 0 {
            return Err(crate::Error::OutOfMemory);
        }
    }
    Ok(())
}

// Synthetic initial frame at the top of the stack; the trampoline receives
// `co` in rdi via the r13 slot.
pub(crate) unsafe fn init_ctx(
    ctx: &mut Ctx,
    stack: &Stack,
    trampoline: usize,
    co: *mut core::ffi::c_void,
) {
    unsafe {
        *ctx = Ctx::ZERO;
        fxsave_state(ctx.fpu.as_mut_ptr());

        let frame = stack.top - 16;
        *(frame as *mut usize) = trampoline;

        ctx.rsp = frame;
        ctx.r13 = co as usize;
    }
}
