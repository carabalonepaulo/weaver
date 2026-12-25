// Port of the Odin read_dir example: list a directory while another task
// yields cooperatively, then join both.
//
//   cargo run --release -p weaver --example read_dir [path]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use weaver::io::fs;
use weaver::prelude::*;

fn main() {
    let path = std::env::args().nth(1).unwrap_or_else(|| ".".to_string());
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(move || {
        let running = Arc::new(AtomicBool::new(true));

        let lister = {
            let running = running.clone();
            let path = path.clone();
            spawn(move || {
                let entries = fs::read_dir(&path).wait().unwrap();
                for entry in entries {
                    let kind = if entry.file_type().is_dir() {
                        "dir"
                    } else {
                        "file"
                    };
                    println!(
                        "[read_dir] file: {} / type: {kind}",
                        entry.file_name().to_string_lossy()
                    );
                }
                running.store(false, Ordering::SeqCst);
            })
        };

        let ticker = {
            let running = running.clone();
            spawn(move || {
                let mut count = 0;
                while running.load(Ordering::SeqCst) {
                    println!("[read_dir] {count}");
                    count += 1;
                    yield_now();
                }
            })
        };

        lister.join().wait().unwrap();
        ticker.join().wait().unwrap();
    });
}
