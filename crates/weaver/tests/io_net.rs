use std::sync::Arc;
use std::time::Duration;

use weaver::io::net::{Shutdown, TcpListener, TcpStream, UdpSocket};
use weaver::prelude::*;
use weaver::select;

#[test]
fn tcp_echo_single_worker() {
    let rt = Runtime::builder().worker_threads(1).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();

        let server = spawn(move || {
            let (stream, peer) = listener.accept().wait().unwrap();
            assert_eq!(
                peer.ip(),
                std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
            );
            let mut buf = [0u8; 4];
            stream.read_exact(&mut buf).unwrap();
            assert_eq!(&buf, b"ping");
            stream.write_all(b"pong").unwrap();
            stream.shutdown(Shutdown::Write).unwrap();
        });

        let client = TcpStream::connect(addr).unwrap();
        client.set_nodelay(true).unwrap();
        client.write_all(b"ping").unwrap();
        let mut reply = [0u8; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"pong");
        // Server closed its side: next read returns 0 (EOF).
        let mut eof = [0u8; 1];
        assert_eq!(client.read(&mut eof).wait().unwrap(), 0);

        server.join().wait().unwrap();
    });
}

#[test]
fn tcp_echo_multi_worker_concurrent_clients() {
    let rt = Runtime::builder().worker_threads(4).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let clients = 8;

        let server = spawn(move || {
            let mut handlers = Vec::new();
            for _ in 0..clients {
                let (stream, _) = listener.accept().wait().unwrap();
                handlers.push(spawn(move || {
                    let mut buf = [0u8; 16];
                    loop {
                        let n = stream.read(&mut buf).wait().unwrap();
                        if n == 0 {
                            break;
                        }
                        stream.write_all(&buf[..n]).unwrap();
                    }
                }));
            }
            for h in handlers {
                h.join().wait().unwrap();
            }
        });

        let mut client_handles = Vec::new();
        for i in 0..clients {
            let addr = addr;
            client_handles.push(spawn(move || {
                let stream = TcpStream::connect(addr).unwrap();
                let msg = format!("hello-{i}");
                stream.write_all(msg.as_bytes()).unwrap();
                let mut buf = vec![0u8; msg.len()];
                stream.read_exact(&mut buf).unwrap();
                assert_eq!(buf, msg.as_bytes());
                stream.shutdown(Shutdown::Write).unwrap();
                i
            }));
        }

        for (i, h) in client_handles.into_iter().enumerate() {
            assert_eq!(h.join().wait().unwrap(), i);
        }
        server.join().wait().unwrap();
    });
}

#[test]
fn tcp_select_readiness_timeout_then_ready() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();

        // Nothing pending: readiness select times out.
        let timed_out = select! {_r = listener.readable() => { false }
                    _ = sleep(Duration::from_millis(15)) => { true }
        };
        assert!(timed_out);

        // A connection arrives after a delay: readiness arm wins.
        let connector = spawn(move || {
            sleep(Duration::from_millis(15)).wait();
            let _stream = TcpStream::connect(addr).unwrap();
        });

        let ready = select! {r = listener.readable() => { r.unwrap(); true }
                    _ = sleep(Duration::from_secs(5)) => { false }
        };
        assert!(ready);
        let (stream, _) = listener.accept().wait().unwrap();
        stream.shutdown(Shutdown::Both).unwrap();
        connector.join().wait().unwrap();
    });
}

#[test]
fn tcp_accept_cancel_while_waiting() {
    let rt = Runtime::builder().worker_threads(1).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let accepter = spawn(move || listener.accept().wait().unwrap());
        sleep(Duration::from_millis(10)).wait();
        accepter.cancel();
        let res = accepter.join().wait();
        assert!(matches!(res, Err(JoinError::Cancelled)));

        // The reactor is still healthy after the cancelled registration.
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let server = spawn(move || {
            let (stream, _) = listener.accept().wait().unwrap();
            stream.write_all(b"ok").unwrap();
        });
        let client = TcpStream::connect(addr).unwrap();
        let mut buf = [0u8; 2];
        client.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ok");
        server.join().wait().unwrap();
    });
}

#[test]
fn tcp_read_cancel_while_waiting() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server_stream, _) = listener.accept().wait().unwrap();

        let reader = spawn(move || {
            let mut buf = [0u8; 8];
            let n = server_stream.read(&mut buf).wait().unwrap();
            n
        });
        sleep(Duration::from_millis(10)).wait();
        reader.cancel();
        assert!(matches!(reader.join().wait(), Err(JoinError::Cancelled)));

        // The peer side of the cancelled read was closed by the unwind, so the
        // client write may fail with a broken pipe; either way the reactor
        // must remain usable for a fresh connection.
        let _ = client.write_all(b"still-alive");

        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let server = spawn(move || {
            let (stream, _) = listener.accept().wait().unwrap();
            stream.write_all(b"ok").unwrap();
        });
        let client = TcpStream::connect(addr).unwrap();
        let mut buf = [0u8; 2];
        client.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ok");
        server.join().wait().unwrap();
    });
}

#[test]
fn udp_send_recv() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let a = UdpSocket::bind(("127.0.0.1", 0)).unwrap();
        let b = UdpSocket::bind(("127.0.0.1", 0)).unwrap();
        let b_addr = b.local_addr().unwrap();
        let a_addr = a.local_addr().unwrap();

        let receiver = spawn(move || {
            let mut buf = [0u8; 32];
            let (n, from) = b.recv_from(&mut buf).wait().unwrap();
            assert_eq!(from, a_addr);
            let msg = std::str::from_utf8(&buf[..n]).unwrap().to_string();
            b.send_to(b"ack", from).wait().unwrap();
            msg
        });

        a.send_to(b"datagram", b_addr).wait().unwrap();
        let mut buf = [0u8; 16];
        let (n, from) = a.recv_from(&mut buf).wait().unwrap();
        assert_eq!(n, 3);
        assert_eq!(from, b_addr);
        assert_eq!(&buf[..3], b"ack");
        assert_eq!(receiver.join().wait().unwrap(), "datagram");
    });
}

#[test]
fn tcp_select_between_two_streams() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let l1 = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let a1 = l1.local_addr().unwrap();
        let l2 = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let a2 = l2.local_addr().unwrap();

        let c1 = TcpStream::connect(a1).unwrap();
        let s1 = {
            let (s, _) = l1.accept().wait().unwrap();
            s
        };
        let _c2 = TcpStream::connect(a2).unwrap();
        let s2 = {
            let (s, _) = l2.accept().wait().unwrap();
            s
        };

        // Only s2 receives data; select over both readable operations.
        let writer = spawn(move || {
            sleep(Duration::from_millis(10)).wait();
            _c2.write_all(b"z").unwrap();
        });
        let which = select! {_ = s1.readable() => { 0usize }
                    _ = s2.readable() => { 1usize }
                    _ = sleep(Duration::from_secs(5)) => { 2usize }
        };
        assert_eq!(which, 1);
        let mut buf = [0u8; 1];
        s2.read_exact(&mut buf).unwrap();
        assert_eq!(buf[0], b'z');
        writer.join().wait().unwrap();
        c1.shutdown(Shutdown::Both).unwrap();
        s1.shutdown(Shutdown::Both).unwrap();
    });
}

#[test]
fn tcp_select_readable_and_writable_same_stream() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().wait().unwrap();

        // Both arms wait on the same socket; the socket is writable, so the
        // writable arm must win (no poller AlreadyExists error).
        let which = select! {_ = server.readable() => { 0usize }
                    _ = server.writable() => { 1usize }
                    _ = sleep(Duration::from_secs(5)) => { 2usize }
        };
        assert_eq!(which, 1);

        drop(client);
        drop(server);
    });
}

#[test]
fn tcp_concurrent_reader_and_writer_tasks_on_same_stream() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().wait().unwrap();
        let server = Arc::new(server);

        let reader = {
            let server = server.clone();
            spawn(move || {
                let mut buf = [0u8; 4];
                server.read_exact(&mut buf).unwrap();
                buf
            })
        };
        // Let the reader park on READABLE first.
        sleep(Duration::from_millis(10)).wait();

        // The writer registers a WRITABLE wait on the same source while the
        // reader is parked; after the writable event is delivered the reactor
        // must re-arm READABLE for the remaining waiter or the reader hangs.
        let writer = {
            let server = server.clone();
            spawn(move || {
                server.writable().wait().unwrap();
                sleep(Duration::from_millis(5)).wait();
                server.write_all(b"pong").unwrap();
            })
        };
        sleep(Duration::from_millis(20)).wait();

        client.write_all(b"ping").unwrap();
        assert_eq!(reader.join().wait().unwrap(), *b"ping");
        writer.join().wait().unwrap();
        let mut reply = [0u8; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"pong");
    });
}

#[test]
fn tcp_multiple_readable_waiters_same_listener() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let listener = Arc::new(TcpListener::bind(("127.0.0.1", 0)).unwrap());
        let addr = listener.local_addr().unwrap();

        let ready = {
            let listener = listener.clone();
            spawn(move || {
                listener.readable().wait().unwrap();
            })
        };
        let accepter = {
            let listener = listener.clone();
            spawn(move || {
                let (stream, _) = listener.accept().wait().unwrap();
                stream
            })
        };
        sleep(Duration::from_millis(10)).wait();

        let client = TcpStream::connect(addr).unwrap();
        ready.join().wait().unwrap();
        let server_stream = accepter.join().wait().unwrap();

        client.write_all(b"hi").unwrap();
        let mut buf = [0u8; 2];
        server_stream.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"hi");
    });
}

#[test]
fn tcp_cancel_one_waiter_keeps_other_waiter_alive() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let listener = Arc::new(TcpListener::bind(("127.0.0.1", 0)).unwrap());
        let addr = listener.local_addr().unwrap();

        let doomed = {
            let listener = listener.clone();
            spawn(move || {
                listener.readable().wait().unwrap();
            })
        };
        let survivor = {
            let listener = listener.clone();
            spawn(move || {
                listener.readable().wait().unwrap();
                let (stream, _) = listener.accept().wait().unwrap();
                stream
            })
        };
        sleep(Duration::from_millis(10)).wait();

        doomed.cancel();
        assert!(matches!(doomed.join().wait(), Err(JoinError::Cancelled)));

        // The survivor's waiter must still be registered on the same source.
        let client = TcpStream::connect(addr).unwrap();
        let server_stream = survivor.join().wait().unwrap();
        client.write_all(b"ok").unwrap();
        let mut buf = [0u8; 2];
        server_stream.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ok");
    });
}

#[test]
fn tcp_select_read_op_and_body_uses_buf() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().wait().unwrap();

        let mut buf = [0u8; 4];
        let timed_out = select! {_n = server.read(&mut buf) => { false }
                    _ = sleep(Duration::from_millis(10)) => { true }
        };
        assert!(timed_out);
        assert_eq!(&buf, &[0u8; 4]);

        let writer = spawn(move || {
            sleep(Duration::from_millis(10)).wait();
            client.write_all(b"ping").unwrap();
        });
        let got: Vec<u8> = select! {n = server.read(&mut buf) => {
                        let n = n.unwrap();
                        buf[..n].to_vec()
                    }
                    _ = sleep(Duration::from_secs(5)) => { panic!("unexpected timeout") }
        };
        assert_eq!(got, b"ping");
        writer.join().wait().unwrap();
    });
}

#[test]
fn tcp_select_accept_op() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let connector = spawn(move || {
            sleep(Duration::from_millis(10)).wait();
            TcpStream::connect(addr).unwrap()
        });
        let (stream, _peer) = select! {r = listener.accept() => { r.unwrap() }
                    _ = sleep(Duration::from_secs(5)) => { panic!("unexpected timeout") }
        };
        let client = connector.join().wait().unwrap();
        client.write_all(b"hello").unwrap();
        let mut buf = [0u8; 5];
        stream.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"hello");
    });
}

#[test]
fn tcp_write_op_in_select() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().wait().unwrap();

        let n = select! {n = client.write(b"hello") => { n.unwrap() }
                    _ = sleep(Duration::from_secs(5)) => { panic!("unexpected timeout") }
        };
        assert_eq!(n, 5);
        let mut buf = [0u8; 5];
        server.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"hello");
    });
}

#[test]
fn tcp_read_exact_with_cancel_stops_on_token() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().wait().unwrap();

        let token = CancelToken::new();
        let canceller = {
            let token = token.clone();
            spawn(move || {
                sleep(Duration::from_millis(15)).wait();
                token.cancel();
            })
        };
        let mut buf = [0u8; 4];
        let err = server.read_exact_with_cancel(&mut buf, &token).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
        canceller.join().wait().unwrap();

        // Already-cancelled token: write_all_with_cancel returns immediately.
        let token2 = CancelToken::new();
        token2.cancel();
        let err = client.write_all_with_cancel(b"abc", &token2).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
    });
}
