#![cfg(feature = "glommio-comp")]
use futures_util::{future::join_all, FutureExt};
use redis::{aio::LocalConnectionLike, AsyncConnectionConfig, LocalAsyncCommands};
use std::{
    collections::HashMap,
    fs,
    net::{TcpListener, TcpStream},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Server {
    child: Child,
    port: u16,
    directory: PathBuf,
}
impl Server {
    fn start() -> Self {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let directory = std::env::temp_dir().join(format!(
            "redis-glommio-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&directory).unwrap();
        let child =
            Command::new(std::env::var("REDIS_SERVER").unwrap_or_else(|_| "redis-server".into()))
                .args([
                    "--bind",
                    "127.0.0.1",
                    "--port",
                    &port.to_string(),
                    "--save",
                    "",
                    "--appendonly",
                    "no",
                    "--requirepass",
                    "local-test",
                    "--loglevel",
                    "warning",
                    "--unixsocket",
                ])
                .arg(directory.join("redis.sock"))
                .arg("--dir")
                .arg(&directory)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
        let mut server = Self {
            child,
            port,
            directory,
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while TcpStream::connect(("127.0.0.1", port)).is_err() {
            assert!(
                server.child.try_wait().unwrap().is_none(),
                "Redis exited before listening"
            );
            assert!(Instant::now() < deadline, "Redis startup timed out");
            thread::sleep(Duration::from_millis(5));
        }
        server
    }
    fn client(&self, protocol: u8) -> redis::Client {
        redis::Client::open(format!(
            "redis://:local-test@localhost:{}/2?protocol=resp{protocol}",
            self.port
        ))
        .unwrap()
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.directory);
    }
}

#[test]
fn native_auth_database_hashes_and_transactions() {
    let server = Server::start();
    glommio::LocalExecutor::default().run(async {
        assert!(tokio::runtime::Handle::try_current().is_err());
        let mut con = server
            .client(2)
            .get_multiplexed_glommio_connection()
            .await
            .unwrap();
        assert_eq!(con.get_db(), 2);
        let _: () = con
            .hset_multiple("catalog", &[("BTC", "one"), ("ETH", "two")])
            .await
            .unwrap();
        let values: HashMap<String, String> = con.hgetall("catalog").await.unwrap();
        assert_eq!(values.len(), 2);
        assert_eq!(values["BTC"], "one");
        let _: () = con.hset("catalog", "BTC", "updated").await.unwrap();
        let result: (String, u64) = redis::pipe()
            .atomic()
            .cmd("SET")
            .arg("number")
            .arg(1)
            .cmd("INCR")
            .arg("number")
            .query_local_async(&mut con)
            .await
            .unwrap();
        assert_eq!(result, ("OK".into(), 2));
        let result: (u64, String) = redis::pipe()
            .get("number")
            .hget("catalog", "BTC")
            .query_local_async(&mut con)
            .await
            .unwrap();
        assert_eq!(result, (2, "updated".into()));
        let error = con.get::<_, String>("catalog").await.unwrap_err();
        assert_eq!(error.code(), Some("WRONGTYPE"));
        let mut info = server.client(2).get_connection_info().clone();
        info.addr = redis::ConnectionAddr::Unix(server.directory.join("redis.sock"));
        let mut unix = redis::Client::open(info)
            .unwrap()
            .get_multiplexed_glommio_connection()
            .await
            .unwrap();
        assert_eq!(
            unix.hget::<_, _, String>("catalog", "BTC").await.unwrap(),
            "updated"
        );
    });
}

#[test]
fn clones_multiplex_concurrently_over_one_socket() {
    let server = Server::start();
    glommio::LocalExecutor::default().run(async {
        let con = server
            .client(2)
            .get_multiplexed_glommio_connection()
            .await
            .unwrap();
        let values = join_all((0..256).map(|n| {
            let mut con = con.clone();
            async move {
                let _: () = con.hset("shared", n, n).await.unwrap();
                let value: u64 = con.hget("shared", n).await.unwrap();
                assert_eq!(value, n);
                redis::cmd("CLIENT")
                    .arg("ID")
                    .query_local_async::<u64>(&mut con)
                    .await
                    .unwrap()
            }
        }))
        .await;
        assert!(values.iter().all(|value| *value == values[0]));
    });
}

#[test]
fn response_timeout_consumes_late_reply_without_corrupting_next_request() {
    let server = Server::start();
    glommio::LocalExecutor::default().run(async {
        let settings = AsyncConnectionConfig::new().set_response_timeout(Duration::from_millis(25));
        let mut con = server
            .client(2)
            .get_multiplexed_glommio_connection_with_config(&settings)
            .await
            .unwrap();
        let error = redis::cmd("BLPOP")
            .arg("queue")
            .arg(0)
            .query_local_async::<redis::Value>(&mut con)
            .await
            .unwrap_err();
        assert!(error.is_timeout(), "{error}");
        let mut other = server
            .client(2)
            .get_multiplexed_glommio_connection()
            .await
            .unwrap();
        let release = async {
            glommio::timer::sleep(Duration::from_millis(2)).await;
            let _: usize = other.lpush("queue", "late").await.unwrap();
        };
        let ping = async {
            assert_eq!(
                redis::cmd("PING")
                    .query_local_async::<String>(&mut con)
                    .await
                    .unwrap(),
                "PONG"
            );
        };
        futures_util::join!(release, ping);
        assert_eq!(
            con.set::<_, _, String>("after", "correct").await.unwrap(),
            "OK"
        );
        assert_eq!(con.get::<_, String>("after").await.unwrap(), "correct");
    });
}

#[test]
fn dropping_last_clone_closes_driver_with_pending_request() {
    let server = Server::start();
    glommio::LocalExecutor::default().run(async {
        let mut observer = server
            .client(2)
            .get_multiplexed_glommio_connection()
            .await
            .unwrap();
        let mut con = server
            .client(2)
            .get_multiplexed_glommio_connection()
            .await
            .unwrap();
        let id = redis::cmd("CLIENT")
            .arg("ID")
            .query_local_async::<u64>(&mut con)
            .await
            .unwrap();
        {
            let pending = async move {
                redis::cmd("BLPOP")
                    .arg("forever")
                    .arg(0)
                    .query_local_async::<redis::Value>(&mut con)
                    .await
            };
            let mut pending = std::pin::pin!(pending);
            assert!(pending.as_mut().now_or_never().is_none());
            glommio::timer::sleep(Duration::from_millis(5)).await;
        }
        glommio::timer::sleep(Duration::from_millis(5)).await;
        let list = redis::cmd("CLIENT")
            .arg("LIST")
            .query_local_async::<String>(&mut observer)
            .await
            .unwrap();
        assert!(!list.lines().any(|line| line
            .split_whitespace()
            .any(|field| field == format!("id={id}"))));
    });
}

#[test]
fn setup_deadline_covers_authentication_without_tokio() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = thread::spawn(move || {
        let (_socket, _) = listener.accept().unwrap();
        thread::sleep(Duration::from_millis(100));
    });
    glommio::LocalExecutor::default().run(async {
        let client = redis::Client::open(format!("redis://:local-test@127.0.0.1:{port}")).unwrap();
        let config = AsyncConnectionConfig::new().set_connection_timeout(Duration::from_millis(10));
        let error = client
            .get_multiplexed_glommio_connection_with_config(&config)
            .await
            .unwrap_err();
        assert!(error.is_timeout(), "{error}");
    });
    server.join().unwrap();
}

#[test]
fn resp3_pushes_use_existing_multiplexer() {
    let server = Server::start();
    glommio::LocalExecutor::default().run(async {
        let (tx, rx) = std::sync::mpsc::channel();
        let config = AsyncConnectionConfig::new().set_push_sender(tx);
        let mut con = server
            .client(3)
            .get_multiplexed_glommio_connection_with_config(&config)
            .await
            .unwrap();
        let _: redis::Value = redis::cmd("SUBSCRIBE")
            .arg("updates")
            .query_local_async(&mut con)
            .await
            .unwrap();
        let mut publisher = server
            .client(3)
            .get_multiplexed_glommio_connection()
            .await
            .unwrap();
        let _: usize = publisher.publish("updates", "payload").await.unwrap();
        glommio::timer::sleep(Duration::from_millis(10)).await;
        assert!(rx
            .try_iter()
            .any(|info| info.kind == redis::PushKind::Message));
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn existing_tokio_api_retains_send_and_multiplexing() {
    use redis::AsyncCommands;
    let server = Server::start();
    let mut con = server
        .client(2)
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    tokio::spawn(async move {
        let _: () = con.hset("tokio", "field", "value").await.unwrap();
        assert_eq!(
            con.hget::<_, _, String>("tokio", "field").await.unwrap(),
            "value"
        );
    })
    .await
    .unwrap();
}

#[test]
fn custom_dns_can_wake_from_another_thread() {
    struct Resolver(std::net::SocketAddr);
    impl redis::io::AsyncDNSResolver for Resolver {
        fn resolve<'a, 'b: 'a>(
            &'a self,
            _host: &'b str,
            _port: u16,
        ) -> redis::RedisFuture<'a, Box<dyn Iterator<Item = std::net::SocketAddr> + Send + 'a>>
        {
            let addr = self.0;
            Box::pin(async move {
                let (tx, rx) = tokio::sync::oneshot::channel();
                thread::spawn(move || {
                    thread::sleep(Duration::from_millis(5));
                    let _ = tx.send(addr);
                });
                let addr = rx
                    .await
                    .map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe))?;
                Ok(Box::new(std::iter::once(addr))
                    as Box<
                        dyn Iterator<Item = std::net::SocketAddr> + Send + 'a,
                    >)
            })
        }
    }
    let server = Server::start();
    glommio::LocalExecutor::default().run(async {
        let addr = (std::net::Ipv4Addr::LOCALHOST, server.port).into();
        let config = AsyncConnectionConfig::new()
            .set_dns_resolver(Resolver(addr))
            .set_connection_timeout(Duration::from_secs(2));
        let client = redis::Client::open("redis://:local-test@custom.invalid/2").unwrap();
        let mut con = client
            .get_multiplexed_glommio_connection_with_config(&config)
            .await
            .unwrap();
        assert_eq!(
            redis::cmd("PING")
                .query_local_async::<String>(&mut con)
                .await
                .unwrap(),
            "PONG"
        );
    });
}

#[cfg(feature = "glommio-rustls-comp")]
#[test]
fn native_tls_verifies_certificate_and_hostname() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let server = Server::start();
    let dir = &server.directory;
    let openssl = |args: &[&str]| {
        let status = Command::new("openssl")
            .args(args)
            .current_dir(dir)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(status.success());
    };
    openssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        "ca.key",
        "-out",
        "ca.crt",
        "-days",
        "1",
        "-subj",
        "/CN=Redis Glommio Test CA",
    ]);
    openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        "server.key",
        "-out",
        "server.csr",
        "-subj",
        "/CN=localhost",
    ]);
    fs::write(dir.join("server.ext"),"subjectAltName=DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n").unwrap();
    openssl(&[
        "x509",
        "-req",
        "-in",
        "server.csr",
        "-CA",
        "ca.crt",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-out",
        "server.crt",
        "-days",
        "1",
        "-extfile",
        "server.ext",
    ]);
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let directory = dir.join("tls");
    fs::create_dir(&directory).unwrap();
    let child =
        Command::new(std::env::var("REDIS_SERVER").unwrap_or_else(|_| "redis-server".into()))
            .args([
                "--bind",
                "127.0.0.1",
                "--port",
                "0",
                "--tls-port",
                &port.to_string(),
                "--tls-auth-clients",
                "no",
                "--requirepass",
                "local-test",
                "--save",
                "",
                "--appendonly",
                "no",
                "--tls-cert-file",
            ])
            .arg(dir.join("server.crt"))
            .arg("--tls-key-file")
            .arg(dir.join("server.key"))
            .arg("--tls-ca-cert-file")
            .arg(dir.join("ca.crt"))
            .arg("--dir")
            .arg(&directory)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
    let mut tls = Server {
        child,
        port,
        directory,
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(tls.child.try_wait().unwrap().is_none());
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(5));
    }
    let certificate = fs::read(dir.join("ca.crt")).unwrap();
    glommio::LocalExecutor::default().run(async {
        for (host, valid) in [("localhost", true), ("127.0.0.1", false)] {
            let client = redis::Client::build_with_tls(
                format!("rediss://:local-test@{host}:{port}/2"),
                redis::TlsCertificates {
                    client_tls: None,
                    root_cert: Some(certificate.clone()),
                },
            )
            .unwrap();
            let config = AsyncConnectionConfig::new()
                .set_connection_timeout(Duration::from_secs(2))
                .set_tcp_settings(redis::io::tcp::TcpSettings::default().set_nodelay(true));
            let con = client
                .get_multiplexed_glommio_connection_with_config(&config)
                .await;
            if valid {
                let mut con = con.unwrap();
                assert_eq!(
                    redis::cmd("PING")
                        .query_local_async::<String>(&mut con)
                        .await
                        .unwrap(),
                    "PONG"
                );
            } else {
                assert!(con.is_err());
            }
        }
    });
}
