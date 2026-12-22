# Glommio support

This fork is based on upstream redis-rs 0.32.7. Enable `glommio-comp` for
executor-local multiplexed connections, or `glommio-rustls-comp` for TLS.
The current Glommio dependency requires Linux and Rust 1.100.1.

```toml
redis = { git = "https://github.com/ellutionist/redis-glommio.git", branch = "main", features = ["glommio-comp"] }
```

```rust,ignore
use redis::LocalAsyncCommands;

glommio::LocalExecutor::default().run(async {
    let client = redis::Client::open("redis://127.0.0.1/2")?;
    let mut connection = client.get_multiplexed_glommio_connection().await?;
    let mut another = connection.clone();
    let _: () = connection.hset("catalog", "BTC", "value").await?;
    let value: String = another.hget("catalog", "BTC").await?;
    Ok::<_, redis::RedisError>(())
});
```

Clones share the existing redis-rs protocol multiplexer. TCP/Unix socket I/O,
TLS, response timers and the socket driver run on Glommio. Keep connections
and their clones on the creating executor. The last clone cancels the driver,
including when a blocking Redis command has an outstanding response.

Command methods come from the same command-generation macro as `AsyncCommands`.
They return concrete futures without additional boxing. Raw commands and
pipelines use `Cmd::query_local_async` and `Pipeline::query_local_async`.
Authentication, database selection, RESP2/RESP3 parsing, pipeline response
aggregation and RESP3 push delivery reuse the existing implementation.

`get_multiplexed_glommio_connection_with_config` accepts the existing
`AsyncConnectionConfig`: connection/response deadlines, TCP settings,
custom DNS resolver and RESP3 push sender. TLS uses the original rustls
certificate configuration, including custom roots and client certificates.
Configure rustls's crypto provider as in existing rustls applications.

The default DNS resolver runs the system resolver on Glommio's blocking
workers, as Tokio does for its system resolver. Redis commands never use
blocking workers. Custom resolvers receive a thread-safe notifier so foreign
reactors cannot retain Glommio task wakers.

The feature retains Tokio's I/O traits, codecs and channels, and enables
`tokio-comp` for compatibility with redis-rs's existing runtime feature layout.
The native connection path does not require or start a Tokio runtime. Use the
explicit Glommio connection constructor; the existing automatic and Tokio
constructors retain their previous behavior and `Send` guarantees.

The local API currently covers multiplexed commands, pipelines/transactions,
and configured RESP3 push delivery. It does not add local ConnectionManager,
cluster, sentinel, monitor or PubSub stream APIs.

## Validation

Integration tests start disposable Redis servers bound to loopback, with
persistence disabled. They require a `redis-server` executable; override its
path with `REDIS_SERVER`. TLS coverage also requires `openssl`.

```bash
REDIS_SERVER=/path/to/redis-server cargo +1.100.1 test -p redis \
  --test test_glommio --features glommio-rustls-comp -- --test-threads=1
```

The tests cover authentication, database selection, hashes, 256 concurrent
requests sharing one socket, pipelines/transactions, timeout recovery with
late replies, driver cleanup, RESP3 pushes, a custom resolver woken from
another thread, TLS certificate/hostname verification, and Tokio `Send` usage.
