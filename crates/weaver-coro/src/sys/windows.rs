// Windows x86_64 backend.
//
// Port of async/coro/{switch_amd64_windows,stack_windows}.odin.
// The saved `rsp` points at the return address pushed by `call
// coro_naked_switch`; restoring `to.rsp` and executing `ret` resumes the other
// side right after its own call. A fresh coroutine gets a synthetic return
// address pointing at the trampoline, and TEB stack fields are swapped so
// stack growth / guard-page overflow detection / unwinding see the coroutine
// stack.

use core::arch::global_asm;

pub const PAGE_SIZE: usize = 4096;

// VirtualAlloc / VirtualFree constants.
const MEM_COMMIT: u32 = 0x1000;
const MEM_RESERVE: u32 = 0x2000;
const MEM_DECOMMIT: u32 = 0x4000;
const MEM_RELEASE: u32 = 0x8000;
const PAGE_NOACCESS: u32 = 0x01;
const PAGE_READWRITE: u32 = 0x04;
const PAGE_GUARD: u32 = 0x100;

// TEB.DeallocationStack on Windows x64 (same undocumented offset the Odin
// backend relies on).
const TEB_STACK_BASE: usize = 0x08;
const TEB_STACK_LIMIT: usize = 0x10;
const TEB_DEALLOCATION_STACK: usize = 0x1478;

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
    pub rdi: usize,     // 568
    pub rsi: usize,     // 576
    pub dealloc: usize, // 584   TEB.DeallocationStack
    pub limit: usize,   // 592   NtTib.StackLimit
    pub base: usize,    // 600   NtTib.StackBase
}

impl Ctx {
    pub(crate) fn grown_limit(&self) -> usize {
        self.limit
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
        rdi: 0,
        rsi: 0,
        dealloc: 0,
        limit: 0,
        base: 0,
    };
}

const _: () = {
    assert!(core::mem::size_of::<Ctx>() == 608);
    assert!(core::mem::offset_of!(Ctx, fpu) == 0);
    assert!(core::mem::offset_of!(Ctx, rsp) == 512);
    assert!(core::mem::offset_of!(Ctx, r13) == 544);
    assert!(core::mem::offset_of!(Ctx, rdi) == 568);
    assert!(core::mem::offset_of!(Ctx, dealloc) == 584);
    assert!(core::mem::offset_of!(Ctx, limit) == 592);
    assert!(core::mem::offset_of!(Ctx, base) == 600);
};

global_asm!(
    ".text",
    ".globl coro_naked_switch",
    ".p2align 4",
    "coro_naked_switch:",
    "fxsave [rcx]",
    "mov [rcx + 512], rsp",
    "mov [rcx + 520], rbx",
    "mov [rcx + 528], rbp",
    "mov [rcx + 536], r12",
    "mov [rcx + 544], r13",
    "mov [rcx + 552], r14",
    "mov [rcx + 560], r15",
    "mov [rcx + 568], rdi",
    "mov [rcx + 576], rsi",
    // Save the caller's TEB stack fields into `from`.
    "mov r10, qword ptr gs:[0x30]",
    "mov r11, qword ptr [r10 + 0x1478]",
    "mov [rcx + 584], r11",
    "mov r11, qword ptr [r10 + 0x10]",
    "mov [rcx + 592], r11",
    "mov r11, qword ptr [r10 + 0x08]",
    "mov [rcx + 600], r11",
    // Install the target's TEB stack fields.
    "mov r11, [rdx + 600]",
    "mov [r10 + 0x08], r11",
    "mov r11, [rdx + 592]",
    "mov [r10 + 0x10], r11",
    "mov r11, [rdx + 584]",
    "mov [r10 + 0x1478], r11",
    "fxrstor [rdx]",
    "mov r15, [rdx + 560]",
    "mov r14, [rdx + 552]",
    "mov r13, [rdx + 544]",
    "mov r12, [rdx + 536]",
    "mov rbp, [rdx + 528]",
    "mov rbx, [rdx + 520]",
    "mov rdi, [rdx + 568]",
    "mov rsi, [rdx + 576]",
    // First argument for the trampoline (rcx), same slot convention as Odin.
    "mov rcx, [rdx + 544]",
    "mov rsp, [rdx + 512]",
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
    pub base: usize,          // start of the reservation
    pub top: usize,           // base + reserve (page aligned)
    pub initial_limit: usize, // lowest committed non-guard page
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
    if commit + PAGE_SIZE > reserve {
        return Err(crate::Error::InvalidArgument);
    }

    unsafe {
        let base = VirtualAlloc(core::ptr::null_mut(), reserve, MEM_RESERVE, PAGE_NOACCESS);
        if base.is_null() {
            return Err(crate::Error::OutOfMemory);
        }
        let base = base as usize;
        let top = base + reserve;
        let initial_limit = top - commit;

        if VirtualAlloc(initial_limit as *mut _, commit, MEM_COMMIT, PAGE_READWRITE).is_null() {
            VirtualFree(base as *mut _, 0, MEM_RELEASE);
            return Err(crate::Error::OutOfMemory);
        }

        let guard_page = initial_limit - PAGE_SIZE;
        if VirtualAlloc(
            guard_page as *mut _,
            PAGE_SIZE,
            MEM_COMMIT,
            PAGE_READWRITE | PAGE_GUARD,
        )
        .is_null()
        {
            VirtualFree(base as *mut _, 0, MEM_RELEASE);
            return Err(crate::Error::OutOfMemory);
        }

        Ok(Stack {
            base,
            top,
            initial_limit,
        })
    }
}

pub fn stack_destroy(stack: Stack) {
    if stack.base != 0 {
        unsafe {
            VirtualFree(stack.base as *mut _, 0, MEM_RELEASE);
        }
    }
}

// Decommits everything the coroutine grew past `initial_limit`, re-arms the
// guard, and zeroes the initial commit area so a reused stack does not observe
// stale data.
pub fn stack_reset(stack: &Stack, grown_limit: usize) -> Result<(), crate::Error> {
    unsafe {
        if grown_limit < stack.initial_limit {
            let mut start = grown_limit.saturating_sub(PAGE_SIZE);
            if start < stack.base {
                start = stack.base;
            }
            let size = stack.initial_limit - start;
            if size > 0 && VirtualFree(start as *mut _, size, MEM_DECOMMIT) == 0 {
                return Err(crate::Error::OutOfMemory);
            }
            let guard_page = stack.initial_limit - PAGE_SIZE;
            if VirtualAlloc(
                guard_page as *mut _,
                PAGE_SIZE,
                MEM_COMMIT,
                PAGE_READWRITE | PAGE_GUARD,
            )
            .is_null()
            {
                return Err(crate::Error::OutOfMemory);
            }
        }

        let low = stack.initial_limit;
        let high = stack.top;
        if high > low {
            core::ptr::write_bytes(low as *mut u8, 0, high - low);
        }
        Ok(())
    }
}

// Builds the synthetic initial frame:
//   [ top - 16 : trampoline addr ][ top - 8 : ... ]
// On entry through `ret`, rsp == top - 8 (8 mod 16), the Windows x64 ABI
// requirement, and the trampoline receives `co` in rcx via the r13 slot.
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
        ctx.base = stack.top;
        ctx.limit = stack.initial_limit;
        ctx.dealloc = stack.base;
    }
}

unsafe extern "system" {
    fn VirtualAlloc(
        lp_address: *mut core::ffi::c_void,
        size: usize,
        allocation_type: u32,
        protect: u32,
    ) -> *mut core::ffi::c_void;
    fn VirtualFree(address: *mut core::ffi::c_void, size: usize, free_type: u32) -> i32;
}

// Silence unused-constant warnings on MSVC where the TEB offsets are only used
// inside the global asm block above.
const _: () = {
    let _ = TEB_STACK_BASE;
    let _ = TEB_STACK_LIMIT;
    let _ = TEB_DEALLOCATION_STACK;
};
