//! Executor-local Redis connections backed by Glommio sockets and tasks.
//!
//! Clones share the original redis-rs multiplexer. The connection and its
//! driver remain on the executor that created them; no Tokio runtime is needed.
use super::{AsyncStream, MultiplexedConnection};
use crate::{
    AsyncConnectionConfig, Client, Cmd, ConnectionAddr, ErrorKind, Pipeline, RedisResult, Value,
};
use std::{
    future::Future,
    io,
    net::{IpAddr, SocketAddr, ToSocketAddrs},
    pin::Pin,
    rc::Rc,
    time::Duration,
};
use tokio_util::compat::FuturesAsyncReadCompatExt;

mod external;

/// A connection whose request futures may remain on their executor thread.
pub trait LocalConnectionLike {
    /// Send an encoded command and receive its response.
    fn req_packed_command<'a>(
        &'a mut self,
        cmd: &'a Cmd,
    ) -> impl Future<Output = RedisResult<Value>> + 'a;
    /// Send a pipeline and consume its complete sequence of responses.
    #[doc(hidden)]
    fn req_packed_commands<'a>(
        &'a mut self,
        cmd: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> impl Future<Output = RedisResult<Vec<Value>>> + 'a;
    /// Return the selected database.
    fn get_db(&self) -> i64;
}

/// Cloneable, executor-local handle to a shared asynchronous Redis connection.
///
/// The last clone cancels the socket driver. Outstanding request cancellation
/// uses redis-rs' existing response aggregation, so late replies cannot be
/// mistaken for the response to another request.
#[derive(Clone)]
pub struct GlommioMultiplexedConnection {
    inner: MultiplexedConnection,
    response_timeout: Option<Duration>,
    _driver: Rc<::glommio::Task<()>>,
}

impl std::fmt::Debug for GlommioMultiplexedConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlommioMultiplexedConnection")
            .field("inner", &self.inner)
            .finish()
    }
}

pub(crate) async fn timeout<T>(
    duration: Option<Duration>,
    future: impl Future<Output = RedisResult<T>>,
) -> RedisResult<T> {
    match duration {
        Some(duration) => ::glommio::timer::timeout(duration, async { Ok(future.await) })
            .await
            .map_err(|_| crate::RedisError::from(io::Error::from(io::ErrorKind::TimedOut)))?,
        None => future.await,
    }
}

impl GlommioMultiplexedConnection {
    /// Set the response deadline for subsequent requests through this clone.
    pub fn set_response_timeout(&mut self, duration: std::time::Duration) {
        self.response_timeout = Some(duration);
    }
}

impl LocalConnectionLike for GlommioMultiplexedConnection {
    fn req_packed_command<'a>(
        &'a mut self,
        cmd: &'a Cmd,
    ) -> impl Future<Output = RedisResult<Value>> + 'a {
        timeout(self.response_timeout, self.inner.send_packed_command(cmd))
    }
    fn req_packed_commands<'a>(
        &'a mut self,
        cmd: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> impl Future<Output = RedisResult<Vec<Value>>> + 'a {
        timeout(
            self.response_timeout,
            self.inner.send_packed_commands(cmd, offset, count),
        )
    }
    fn get_db(&self) -> i64 {
        super::ConnectionLike::get_db(&self.inner)
    }
}

impl Client {
    /// Connect on the current Glommio executor and start a shared socket driver.
    /// Use [`crate::LocalAsyncCommands`] or [`Cmd::query_local_async`] to send commands.
    pub async fn get_multiplexed_glommio_connection(
        &self,
    ) -> RedisResult<GlommioMultiplexedConnection> {
        self.get_multiplexed_glommio_connection_with_config(&AsyncConnectionConfig::default())
            .await
    }

    /// Connect on Glommio with the existing authentication, database, protocol,
    /// push, socket settings and deadlines from `AsyncConnectionConfig`.
    pub async fn get_multiplexed_glommio_connection_with_config(
        &self,
        config: &AsyncConnectionConfig,
    ) -> RedisResult<GlommioMultiplexedConnection> {
        timeout(config.connection_timeout, async {
            let stream = connect(&self.connection_info, config).await?;
            let response_timeout = config.response_timeout;
            let mut settings = config.clone();
            // A local timer wraps each public request, while the shared
            // multiplexer continues consuming timed-out requests' late replies.
            settings.response_timeout = None;
            let (inner, driver) = MultiplexedConnection::new_with_config(
                &self.connection_info.redis,
                stream,
                settings,
            )
            .await?;
            let driver = ::glommio::spawn_local(driver);
            Ok(GlommioMultiplexedConnection {
                inner,
                response_timeout,
                _driver: Rc::new(driver),
            })
        })
        .await
    }
}

async fn addresses(
    host: &str,
    port: u16,
    config: &AsyncConnectionConfig,
) -> RedisResult<Vec<SocketAddr>> {
    if let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    if let Some(resolver) = &config.dns_resolver {
        return Ok(external::wait(resolver.resolve(host, port))
            .await??
            .collect());
    }
    // Like Tokio's default DNS resolver, getaddrinfo runs outside the executor.
    // Redis socket reads/writes and the multiplexer never use blocking workers.
    let host = host.to_owned();
    Ok(::glommio::executor()
        .spawn_blocking(move || {
            (host.as_str(), port)
                .to_socket_addrs()
                .map(Iterator::collect)
        })
        .await?)
}

async fn connect_tcp(
    host: &str,
    port: u16,
    config: &AsyncConnectionConfig,
) -> RedisResult<::glommio::net::TcpStream> {
    let mut last_error = io::Error::new(
        io::ErrorKind::AddrNotAvailable,
        "Redis hostname resolved to no addresses",
    );
    for addr in addresses(host, port, config).await? {
        match ::glommio::net::TcpStream::connect(addr).await {
            Ok(stream) => {
                crate::io::tcp::apply_glommio_settings(&stream, &config.tcp_settings)?;
                return Ok(stream);
            }
            Err(error) => last_error = io::Error::from(error),
        }
    }
    Err(last_error.into())
}

async fn connect(
    info: &crate::ConnectionInfo,
    config: &AsyncConnectionConfig,
) -> RedisResult<Pin<Box<dyn AsyncStream>>> {
    match &info.addr {
        ConnectionAddr::Tcp(host, port) => {
            Ok(Box::pin(connect_tcp(host, *port, config).await?.compat()))
        }
        ConnectionAddr::TcpTls {
            host,
            port,
            insecure,
            tls_params,
        } => {
            #[cfg(feature = "glommio-rustls-comp")]
            {
                let connector = futures_rustls::TlsConnector::from(std::sync::Arc::new(
                    crate::connection::create_rustls_config(*insecure, tls_params.clone())?,
                ));
                let name = rustls::pki_types::ServerName::try_from(host.clone())
                    .map_err(|_| (ErrorKind::InvalidClientConfig, "invalid Redis TLS hostname"))?;
                let stream = connector
                    .connect(name, connect_tcp(host, *port, config).await?)
                    .await?;
                Ok(Box::pin(stream.compat()))
            }
            #[cfg(not(feature = "glommio-rustls-comp"))]
            {
                let _ = (host, port, insecure, tls_params);
                Err((
                    ErrorKind::InvalidClientConfig,
                    "Redis TLS requires glommio-rustls-comp",
                )
                    .into())
            }
        }
        ConnectionAddr::Unix(path) => {
            let stream = ::glommio::net::UnixStream::connect(path)
                .await
                .map_err(io::Error::from)?;
            Ok(Box::pin(stream.compat()))
        }
    }
}
