// Port of the Odin sock example: server accepts and closes; client connects,
// waits and reads (gets EOF).
//
//   cargo run --release -p weaver --example sock

use std::time::Duration;

use weaver::io::net::{TcpListener, TcpStream};
use weaver::prelude::*;

const ADDR: (&str, u16) = ("127.0.0.1", 5059);

fn main() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(ADDR).unwrap();
        println!("[server] listening on {}", listener.local_addr().unwrap());

        let server = spawn(move || {
            let (client, peer) = listener.accept().wait().unwrap();
            println!("[server] accepted {peer}");
            println!("[server] closing client");
            drop(client);
            println!("[server] closed");
        });

        let client = spawn(move || {
            sleep(Duration::from_millis(50)).wait();
            let client = TcpStream::connect(ADDR).unwrap();
            println!("[client] connected");
            println!("[client] waiting recv...");
            let mut buf = [0u8; 256];
            let n = client.read(&mut buf).wait().unwrap();
            println!("[client] recv returned: {n}");
            println!("[client] closed");
        });

        client.join().wait().unwrap();
        server.join().wait().unwrap();
    });
}
