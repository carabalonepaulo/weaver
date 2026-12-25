use std::sync::Arc;
use std::time::Duration;

use weaver::io::net::{Shutdown, TcpListener, TcpStream, UdpSocket};
use weaver::prelude::*;
use weaver::select;

#[test]
fn tcp_echo_single_worker() {
    let rt = Runtime::builder().worker_threads(1).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();

        let server = ctx.spawn(move |ctx: &mut Context| {
            let (stream, peer) = listener.accept().wait(ctx).unwrap();
            assert_eq!(peer.ip(), std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
            let mut buf = [0u8; 4];
            stream.read_exact(ctx, &mut buf).unwrap();
            assert_eq!(&buf, b"ping");
            stream.write_all(ctx, b"pong").unwrap();
            stream.shutdown(Shutdown::Write).unwrap();
        });

        let client = TcpStream::connect(ctx, addr).unwrap();
        client.set_nodelay(true).unwrap();
        client.write_all(ctx, b"ping").unwrap();
        let mut reply = [0u8; 4];
        client.read_exact(ctx, &mut reply).unwrap();
        assert_eq!(&reply, b"pong");
        // Server closed its side: next read returns 0 (EOF).
        let mut eof = [0u8; 1];
        assert_eq!(client.read(&mut eof).wait(ctx).unwrap(), 0);

        server.join().wait(ctx).unwrap();
    });
}

#[test]
fn tcp_echo_multi_worker_concurrent_clients() {
    let rt = Runtime::builder().worker_threads(4).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let clients = 8;

        let server = ctx.spawn(move |ctx: &mut Context| {
            let mut handlers = Vec::new();
            for _ in 0..clients {
                let (stream, _) = listener.accept().wait(ctx).unwrap();
                handlers.push(ctx.spawn(move |ctx: &mut Context| {
                    let mut buf = [0u8; 16];
                    loop {
                        let n = stream.read(&mut buf).wait(ctx).unwrap();
                        if n == 0 {
                            break;
                        }
                        stream.write_all(ctx, &buf[..n]).unwrap();
                    }
                }));
            }
            for h in handlers {
                h.join().wait(ctx).unwrap();
            }
        });

        let mut client_handles = Vec::new();
        for i in 0..clients {
            let addr = addr;
            client_handles.push(ctx.spawn(move |ctx: &mut Context| {
                let stream = TcpStream::connect(ctx, addr).unwrap();
                let msg = format!("hello-{i}");
                stream.write_all(ctx, msg.as_bytes()).unwrap();
                let mut buf = vec![0u8; msg.len()];
                stream.read_exact(ctx, &mut buf).unwrap();
                assert_eq!(buf, msg.as_bytes());
                stream.shutdown(Shutdown::Write).unwrap();
                i
            }));
        }

        for (i, h) in client_handles.into_iter().enumerate() {
            assert_eq!(h.join().wait(ctx).unwrap(), i);
        }
        server.join().wait(ctx).unwrap();
    });
}

#[test]
fn tcp_select_readiness_timeout_then_ready() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();

        // Nothing pending: readiness select times out.
        let timed_out = select!(ctx,
            _r = listener.readable() => { false }
            _ = ctx.sleep(Duration::from_millis(15)) => { true }
        );
        assert!(timed_out);

        // A connection arrives after a delay: readiness arm wins.
        let connector = ctx.spawn(move |ctx: &mut Context| {
            ctx.sleep(Duration::from_millis(15)).wait(ctx);
            let _stream = TcpStream::connect(ctx, addr).unwrap();
        });

        let ready = select!(ctx,
            r = listener.readable() => { r.unwrap(); true }
            _ = ctx.sleep(Duration::from_secs(5)) => { false }
        );
        assert!(ready);
        let (stream, _) = listener.accept().wait(ctx).unwrap();
        stream.shutdown(Shutdown::Both).unwrap();
        connector.join().wait(ctx).unwrap();
    });
}

#[test]
fn tcp_accept_cancel_while_waiting() {
    let rt = Runtime::builder().worker_threads(1).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let accepter = ctx.spawn(move |ctx: &mut Context| listener.accept().wait(ctx).unwrap());
        ctx.sleep(Duration::from_millis(10)).wait(ctx);
        accepter.cancel();
        let res = accepter.join().wait(ctx);
        assert!(matches!(res, Err(JoinError::Cancelled)));

        // The reactor is still healthy after the cancelled registration.
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let server = ctx.spawn(move |ctx: &mut Context| {
            let (stream, _) = listener.accept().wait(ctx).unwrap();
            stream.write_all(ctx, b"ok").unwrap();
        });
        let client = TcpStream::connect(ctx, addr).unwrap();
        let mut buf = [0u8; 2];
        client.read_exact(ctx, &mut buf).unwrap();
        assert_eq!(&buf, b"ok");
        server.join().wait(ctx).unwrap();
    });
}

#[test]
fn tcp_read_cancel_while_waiting() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(ctx, addr).unwrap();
        let (server_stream, _) = listener.accept().wait(ctx).unwrap();

        let reader = ctx.spawn(move |ctx: &mut Context| {
            let mut buf = [0u8; 8];
            let n = server_stream.read(&mut buf).wait(ctx).unwrap();
            n
        });
        ctx.sleep(Duration::from_millis(10)).wait(ctx);
        reader.cancel();
        assert!(matches!(reader.join().wait(ctx), Err(JoinError::Cancelled)));

        // The peer side of the cancelled read was closed by the unwind, so the
        // client write may fail with a broken pipe; either way the reactor
        // must remain usable for a fresh connection.
        let _ = client.write_all(ctx, b"still-alive");

        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let server = ctx.spawn(move |ctx: &mut Context| {
            let (stream, _) = listener.accept().wait(ctx).unwrap();
            stream.write_all(ctx, b"ok").unwrap();
        });
        let client = TcpStream::connect(ctx, addr).unwrap();
        let mut buf = [0u8; 2];
        client.read_exact(ctx, &mut buf).unwrap();
        assert_eq!(&buf, b"ok");
        server.join().wait(ctx).unwrap();
    });
}

#[test]
fn udp_send_recv() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|ctx: &mut Context| {
        let a = UdpSocket::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let b = UdpSocket::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let b_addr = b.local_addr().unwrap();
        let a_addr = a.local_addr().unwrap();

        let receiver = ctx.spawn(move |ctx: &mut Context| {
            let mut buf = [0u8; 32];
            let (n, from) = b.recv_from(&mut buf).wait(ctx).unwrap();
            assert_eq!(from, a_addr);
            let msg = std::str::from_utf8(&buf[..n]).unwrap().to_string();
            b.send_to(b"ack", from).wait(ctx).unwrap();
            msg
        });

        a.send_to(b"datagram", b_addr).wait(ctx).unwrap();
        let mut buf = [0u8; 16];
        let (n, from) = a.recv_from(&mut buf).wait(ctx).unwrap();
        assert_eq!(n, 3);
        assert_eq!(from, b_addr);
        assert_eq!(&buf[..3], b"ack");
        assert_eq!(receiver.join().wait(ctx).unwrap(), "datagram");
    });
}

#[test]
fn tcp_select_between_two_streams() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|ctx: &mut Context| {
        let l1 = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let a1 = l1.local_addr().unwrap();
        let l2 = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let a2 = l2.local_addr().unwrap();

        let c1 = TcpStream::connect(ctx, a1).unwrap();
        let s1 = {
            let (s, _) = l1.accept().wait(ctx).unwrap();
            s
        };
        let _c2 = TcpStream::connect(ctx, a2).unwrap();
        let s2 = {
            let (s, _) = l2.accept().wait(ctx).unwrap();
            s
        };

        // Only s2 receives data; select over both readable operations.
        let writer = ctx.spawn(move |ctx: &mut Context| {
            ctx.sleep(Duration::from_millis(10)).wait(ctx);
            _c2.write_all(ctx, b"z").unwrap();
        });
        let which = select!(ctx,
            _ = s1.readable() => { 0usize }
            _ = s2.readable() => { 1usize }
            _ = ctx.sleep(Duration::from_secs(5)) => { 2usize }
        );
        assert_eq!(which, 1);
        let mut buf = [0u8; 1];
        s2.read_exact(ctx, &mut buf).unwrap();
        assert_eq!(buf[0], b'z');
        writer.join().wait(ctx).unwrap();
        c1.shutdown(Shutdown::Both).unwrap();
        s1.shutdown(Shutdown::Both).unwrap();
    });
}

#[test]
fn tcp_select_readable_and_writable_same_stream() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(ctx, addr).unwrap();
        let (server, _) = listener.accept().wait(ctx).unwrap();

        // Both arms wait on the same socket; the socket is writable, so the
        // writable arm must win (no poller AlreadyExists error).
        let which = select!(ctx,
            _ = server.readable() => { 0usize }
            _ = server.writable() => { 1usize }
            _ = ctx.sleep(Duration::from_secs(5)) => { 2usize }
        );
        assert_eq!(which, 1);

        drop(client);
        drop(server);
    });
}

#[test]
fn tcp_concurrent_reader_and_writer_tasks_on_same_stream() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(ctx, addr).unwrap();
        let (server, _) = listener.accept().wait(ctx).unwrap();
        let server = Arc::new(server);

        let reader = {
            let server = server.clone();
            ctx.spawn(move |ctx: &mut Context| {
                let mut buf = [0u8; 4];
                server.read_exact(ctx, &mut buf).unwrap();
                buf
            })
        };
        // Let the reader park on READABLE first.
        ctx.sleep(Duration::from_millis(10)).wait(ctx);

        // The writer registers a WRITABLE wait on the same source while the
        // reader is parked; after the writable event is delivered the reactor
        // must re-arm READABLE for the remaining waiter or the reader hangs.
        let writer = {
            let server = server.clone();
            ctx.spawn(move |ctx: &mut Context| {
                server.writable().wait(ctx).unwrap();
                ctx.sleep(Duration::from_millis(5)).wait(ctx);
                server.write_all(ctx, b"pong").unwrap();
            })
        };
        ctx.sleep(Duration::from_millis(20)).wait(ctx);

        client.write_all(ctx, b"ping").unwrap();
        assert_eq!(reader.join().wait(ctx).unwrap(), *b"ping");
        writer.join().wait(ctx).unwrap();
        let mut reply = [0u8; 4];
        client.read_exact(ctx, &mut reply).unwrap();
        assert_eq!(&reply, b"pong");
    });
}

#[test]
fn tcp_multiple_readable_waiters_same_listener() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = Arc::new(TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap());
        let addr = listener.local_addr().unwrap();

        let ready = {
            let listener = listener.clone();
            ctx.spawn(move |ctx: &mut Context| {
                listener.readable().wait(ctx).unwrap();
            })
        };
        let accepter = {
            let listener = listener.clone();
            ctx.spawn(move |ctx: &mut Context| {
                let (stream, _) = listener.accept().wait(ctx).unwrap();
                stream
            })
        };
        ctx.sleep(Duration::from_millis(10)).wait(ctx);

        let client = TcpStream::connect(ctx, addr).unwrap();
        ready.join().wait(ctx).unwrap();
        let server_stream = accepter.join().wait(ctx).unwrap();

        client.write_all(ctx, b"hi").unwrap();
        let mut buf = [0u8; 2];
        server_stream.read_exact(ctx, &mut buf).unwrap();
        assert_eq!(&buf, b"hi");
    });
}

#[test]
fn tcp_cancel_one_waiter_keeps_other_waiter_alive() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = Arc::new(TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap());
        let addr = listener.local_addr().unwrap();

        let doomed = {
            let listener = listener.clone();
            ctx.spawn(move |ctx: &mut Context| {
                listener.readable().wait(ctx).unwrap();
            })
        };
        let survivor = {
            let listener = listener.clone();
            ctx.spawn(move |ctx: &mut Context| {
                listener.readable().wait(ctx).unwrap();
                let (stream, _) = listener.accept().wait(ctx).unwrap();
                stream
            })
        };
        ctx.sleep(Duration::from_millis(10)).wait(ctx);

        doomed.cancel();
        assert!(matches!(doomed.join().wait(ctx), Err(JoinError::Cancelled)));

        // The survivor's waiter must still be registered on the same source.
        let client = TcpStream::connect(ctx, addr).unwrap();
        let server_stream = survivor.join().wait(ctx).unwrap();
        client.write_all(ctx, b"ok").unwrap();
        let mut buf = [0u8; 2];
        server_stream.read_exact(ctx, &mut buf).unwrap();
        assert_eq!(&buf, b"ok");
    });
}

#[test]
fn tcp_select_read_op_and_body_uses_buf() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(ctx, addr).unwrap();
        let (server, _) = listener.accept().wait(ctx).unwrap();

        let mut buf = [0u8; 4];
        let timed_out = select!(ctx,
            _n = server.read(&mut buf) => { false }
            _ = ctx.sleep(Duration::from_millis(10)) => { true }
        );
        assert!(timed_out);
        assert_eq!(&buf, &[0u8; 4]);

        let writer = ctx.spawn(move |ctx: &mut Context| {
            ctx.sleep(Duration::from_millis(10)).wait(ctx);
            client.write_all(ctx, b"ping").unwrap();
        });
        let got: Vec<u8> = select!(ctx,
            n = server.read(&mut buf) => {
                let n = n.unwrap();
                buf[..n].to_vec()
            }
            _ = ctx.sleep(Duration::from_secs(5)) => { panic!("unexpected timeout") }
        );
        assert_eq!(got, b"ping");
        writer.join().wait(ctx).unwrap();
    });
}

#[test]
fn tcp_select_accept_op() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let connector = ctx.spawn(move |ctx: &mut Context| {
            ctx.sleep(Duration::from_millis(10)).wait(ctx);
            TcpStream::connect(ctx, addr).unwrap()
        });
        let (stream, _peer) = select!(ctx,
            r = listener.accept() => { r.unwrap() }
            _ = ctx.sleep(Duration::from_secs(5)) => { panic!("unexpected timeout") }
        );
        let client = connector.join().wait(ctx).unwrap();
        client.write_all(ctx, b"hello").unwrap();
        let mut buf = [0u8; 5];
        stream.read_exact(ctx, &mut buf).unwrap();
        assert_eq!(&buf, b"hello");
    });
}

#[test]
fn tcp_write_op_in_select() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(ctx, addr).unwrap();
        let (server, _) = listener.accept().wait(ctx).unwrap();

        let n = select!(ctx,
            n = client.write(b"hello") => { n.unwrap() }
            _ = ctx.sleep(Duration::from_secs(5)) => { panic!("unexpected timeout") }
        );
        assert_eq!(n, 5);
        let mut buf = [0u8; 5];
        server.read_exact(ctx, &mut buf).unwrap();
        assert_eq!(&buf, b"hello");
    });
}

#[test]
fn tcp_read_exact_with_cancel_stops_on_token() {
    let rt = Runtime::builder().worker_threads(2).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(ctx, addr).unwrap();
        let (server, _) = listener.accept().wait(ctx).unwrap();

        let token = CancelToken::new();
        let canceller = {
            let token = token.clone();
            ctx.spawn(move |ctx: &mut Context| {
                ctx.sleep(Duration::from_millis(15)).wait(ctx);
                token.cancel();
            })
        };
        let mut buf = [0u8; 4];
        let err = server
            .read_exact_with_cancel(ctx, &mut buf, &token)
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
        canceller.join().wait(ctx).unwrap();

        // Already-cancelled token: write_all_with_cancel returns immediately.
        let token2 = CancelToken::new();
        token2.cancel();
        let err = client
            .write_all_with_cancel(ctx, b"abc", &token2)
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
    });
}
