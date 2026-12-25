// Port of the Odin fs example: create/append a file, read it back, remove it.
//
//   cargo run --release -p weaver --example fs

use weaver::io::fs;
use weaver::prelude::*;

const FILE_NAME: &str = "hello.txt";

fn main() {
    let rt = Runtime::builder().worker_threads(1).build();
    let _ = std::fs::remove_file(FILE_NAME);
    rt.block_on(|| {
        let mut opts = fs::OpenOptions::new();
        opts.create(true).write(true).append(true);
        let file = opts.open(FILE_NAME).wait().unwrap();
        let text = b"hello world!";
        let n = file.write(text).wait().unwrap();
        println!("[write_file] {n}/{}", text.len());
        drop(file);

        let text = fs::read_to_string(FILE_NAME).wait().unwrap();
        println!("[read_file] {text}");
    });
    let _ = std::fs::remove_file(FILE_NAME);
}
