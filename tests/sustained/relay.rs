//! Add propagation delay to both directions of one loopback connection.
use std::{
    io::{Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    sync::mpsc::sync_channel,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

fn forward(mut source: TcpStream, mut target: TcpStream, delay: Duration) {
    // Timestamp chunks on arrival so pipelined traffic shares the delay.
    // Sleeping before each read would also throttle the byte rate.
    let (tx, rx) = sync_channel::<(Instant, Vec<u8>)>(256);
    thread::scope(|scope| {
        scope.spawn(move || {
            for (at, data) in rx {
                thread::sleep(at.saturating_duration_since(Instant::now()));
                target.write_all(&data).unwrap();
            }
            target.shutdown(Shutdown::Write).unwrap();
        });
        let mut buf = vec![0; 16_384];
        loop {
            let n = source.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            tx.send((Instant::now() + delay, buf[..n].to_vec()))
                .unwrap();
        }
        drop(tx);
    });
}

pub fn start(url: &str, rtt: Duration) -> (String, JoinHandle<()>) {
    let upstream: SocketAddr = url
        .strip_prefix("redis://")
        .unwrap()
        .trim_end_matches('/')
        .parse()
        .expect("use redis://127.0.0.1:PORT/ with a disposable Redis server");
    assert!(upstream.ip().is_loopback());
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let endpoint = format!("redis://{}/", listener.local_addr().unwrap());
    let task = thread::spawn(move || {
        let (client, _) = listener.accept().unwrap();
        drop(listener);
        let server = TcpStream::connect(upstream).unwrap();
        client.set_nodelay(true).unwrap();
        server.set_nodelay(true).unwrap();
        let requests = client.try_clone().unwrap();
        let sink = server.try_clone().unwrap();
        let sending = thread::spawn(move || forward(requests, sink, rtt / 2));
        forward(server, client, rtt / 2);
        sending.join().unwrap();
    });
    (endpoint, task)
}
