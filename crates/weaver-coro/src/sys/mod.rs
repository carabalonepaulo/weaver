// Platform backend: stack allocation + context switch.
//
// Both backends are a direct port of the Odin `coro` package
// (switch_amd64_windows.odin / switch_amd64_sysv.odin, stack_windows.odin /
// stack_linux.odin), using the same FXSAVE-based context and `ret` trick.

#[cfg(all(target_os = "windows", target_arch = "x86_64"))]
mod windows;
#[cfg(all(target_os = "windows", target_arch = "x86_64"))]
pub use windows::*;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod linux;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub use linux::*;

#[cfg(not(any(
    all(target_os = "windows", target_arch = "x86_64"),
    all(target_os = "linux", target_arch = "x86_64")
)))]
compile_error!("coro currently supports x86_64 Windows and x86_64 Linux only");
