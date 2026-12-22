//! Wake compatibility for futures driven by another reactor or thread.
//!
//! Glommio task wakers must remain on their owning executor. External futures
//! receive a thread-safe UDP notifier; only native reactor I/O wakes the task.
use std::{
    future::Future,
    io,
    net::UdpSocket,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
};

struct ExternalWake(UdpSocket);

impl Wake for ExternalWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        loop {
            match self.0.send(&[1]) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                // A full queue already has a notification; an error after the
                // receiver was dropped belongs to a cancelled future.
                _ => return,
            }
        }
    }
}

/// Await an external future without lending another thread a local task waker.
/// Futures ready on their first poll need no socket or heap allocation.
pub async fn wait<F: Future>(future: F) -> io::Result<F::Output> {
    let mut future = pin!(future);
    let first = future.as_mut().poll(&mut Context::from_waker(
        futures_util::task::noop_waker_ref(),
    ));
    if let Poll::Ready(value) = first {
        return Ok(value);
    }

    let receiver = ::glommio::net::UdpSocket::bind("127.0.0.1:0")?;
    let sender = UdpSocket::bind("127.0.0.1:0")?;
    sender.connect(receiver.local_addr()?)?;
    sender.set_nonblocking(true)?;
    let waker = Waker::from(Arc::new(ExternalWake(sender)));
    let mut notification = [0; 1];
    loop {
        let polled = future.as_mut().poll(&mut Context::from_waker(&waker));
        match polled {
            Poll::Ready(value) => return Ok(value),
            Poll::Pending => {
                receiver.recv_from(&mut notification).await?;
            }
        }
    }
}
