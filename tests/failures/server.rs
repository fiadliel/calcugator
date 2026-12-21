//! Own the server, data and sockets. Never connect to a configured Redis instance.
use calcugator::redis::{RedisConfig, RedisStore};
use std::{
    fs,
    io::{Read, Write},
    os::unix::{
        fs::{DirBuilderExt, symlink},
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    process::{Child, Command},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const TIMEOUT: Duration = Duration::from_secs(10);

pub struct Server {
    dir: PathBuf,
    child: Option<Child>,
}

impl Server {
    pub fn new() -> Self {
        // Keep paths short enough for macOS Unix sockets.
        let dir = PathBuf::from(format!("/tmp/calcugator-{:032x}", rand::random::<u128>()));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let mut server = Self { dir, child: None };
        server.start();
        server
    }

    pub fn start(&mut self) {
        assert!(self.child.is_none());
        let binary = std::env::var_os("REDIS_SERVER").unwrap_or_else(|| "redis-server".into());
        self.child = Some(
            Command::new(binary)
                .current_dir(&self.dir)
                .args([
                    "--port",
                    "0",
                    "--unixsocket",
                    "redis.sock",
                    "--unixsocketperm",
                    "700",
                    "--dir",
                    ".",
                    "--appendonly",
                    "yes",
                    "--appendfsync",
                    "always",
                    "--save",
                    "",
                    "--loglevel",
                    "warning",
                    "--logfile",
                    "redis.log",
                ])
                .spawn()
                .expect("start redis-server (or set REDIS_SERVER to its absolute path)"),
        );
        let start = Instant::now();
        loop {
            let status = self.child.as_mut().unwrap().try_wait().unwrap();
            assert!(
                status.is_none() && start.elapsed() < TIMEOUT,
                "Redis startup failed: {:?}",
                fs::read_to_string(self.dir.join("redis.log"))
            );
            if let Ok(mut conn) = self
                .client()
                .get_connection_with_timeout(Duration::from_secs(1))
                && redis::cmd("PING").query::<String>(&mut conn).as_deref() == Ok("PONG")
            {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn crash(&mut self) {
        let mut child = self.child.take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    }

    pub fn url(&self) -> String {
        format!("redis+unix://{}/redis.sock", self.dir.display())
    }

    pub fn client(&self) -> redis::Client {
        redis::Client::open(self.url()).unwrap()
    }

    pub fn store(&self) -> RedisStore {
        store(&self.url())
    }

    /// Move only the test namespace's monotonic clock floor.
    pub fn advance_to(&self, ms: u64) {
        let mut conn = self.client().get_connection().unwrap();
        let key = "calcugator:{test}:v1:clock";
        let previous: Option<u64> = redis::cmd("GET").arg(key).query(&mut conn).unwrap();
        assert!(previous.is_none_or(|old| ms >= old));
        redis::cmd("SET")
            .arg(key)
            .arg(ms)
            .query::<()>(&mut conn)
            .unwrap();
    }

    /// Interrupt exactly one call. Reconnects go directly to Redis.
    pub fn cut(&self, op: &'static str, point: Cut) -> (RedisStore, JoinHandle<()>) {
        let route = self.dir.join("once.sock");
        let listener = UnixListener::bind(&route).unwrap();
        let backend = self.dir.join("redis.sock");
        let store = store(&format!("redis+unix://{}", route.display()));
        let worker = thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            let start = Instant::now();
            let mut caller = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(e)
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            && start.elapsed() < TIMEOUT =>
                    {
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(e) => panic!("waiting for {op}: {e}"),
                }
            };
            caller.set_nonblocking(false).unwrap();
            // Switch the route before disconnecting. No race with an immediate retry.
            fs::remove_file(&route).unwrap();
            symlink(&backend, &route).unwrap();
            interrupt(&mut caller, &backend, op, point);
        });
        (store, worker)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

pub fn store(url: &str) -> RedisStore {
    RedisStore::new(RedisConfig {
        url,
        namespace: "test",
    })
    .unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cut {
    Before,
    After,
}

// Read one Redis response, retaining its original bytes for the caller.
struct Reply<'a> {
    socket: &'a mut UnixStream,
    bytes: Vec<u8>,
}

impl Read for Reply<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.socket.read(buf)?;
        self.bytes.extend_from_slice(&buf[..n]);
        Ok(n)
    }
}

fn interrupt(caller: &mut UnixStream, backend: &Path, op: &str, point: Cut) {
    use redis::{Parser, Value};
    let mut server = UnixStream::connect(backend).unwrap();
    for socket in [&*caller, &server] {
        socket.set_read_timeout(Some(TIMEOUT)).unwrap();
        socket.set_write_timeout(Some(TIMEOUT)).unwrap();
    }
    let mut parser = Parser::new();
    loop {
        let Value::Array(parts) = parser.parse_value(&mut *caller).unwrap() else {
            panic!("expected Redis command")
        };
        // EVALSHA, digest, key count, eight keys, operation.
        let target = matches!(&parts[0], Value::BulkString(cmd) if cmd.eq_ignore_ascii_case(b"EVALSHA"))
            && matches!(parts.get(11), Some(Value::BulkString(arg)) if arg == op.as_bytes());
        if target && point == Cut::Before {
            return;
        }
        let mut cmd = redis::Cmd::new();
        for part in parts {
            let Value::BulkString(bytes) = part else {
                panic!("expected bulk argument")
            };
            cmd.arg(bytes);
        }
        server.write_all(&cmd.get_packed_command()).unwrap();
        // Send one command at a time so this read cannot include a later reply.
        let mut reply = Reply {
            socket: &mut server,
            bytes: Vec::new(),
        };
        let response = Parser::new().parse_value(&mut reply).unwrap();
        if target {
            let Value::Array(fields) = response else {
                panic!("script failed: {response:?}")
            };
            let expected = match op {
                "reserve" => "reserved",
                "renew" => "open",
                "settle" | "settle_actual" => "committed",
                "sweep" => "swept",
                _ => panic!("unexpected operation {op}"),
            };
            assert_eq!(fields[0], Value::BulkString(expected.as_bytes().to_vec()));
            return;
        }
        caller.write_all(&reply.bytes).unwrap();
    }
}
