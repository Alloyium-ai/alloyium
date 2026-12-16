//! Bounded queue whose admission limit can change without replacing its channel.
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::{mpsc, Notify};

struct State {
    limit: AtomicUsize,
    queued: AtomicUsize,
    changed: Notify,
}
pub struct Sender<T> {
    tx: mpsc::UnboundedSender<T>,
    state: Arc<State>,
}
pub struct Receiver<T> {
    rx: mpsc::UnboundedReceiver<T>,
    state: Arc<State>,
}
pub struct Limit(Arc<State>);

pub fn channel<T>(limit: usize) -> (Sender<T>, Receiver<T>, Limit) {
    let state = Arc::new(State {
        limit: AtomicUsize::new(limit),
        queued: AtomicUsize::new(0),
        changed: Notify::new(),
    });
    let (tx, rx) = mpsc::unbounded_channel();
    (
        Sender {
            tx,
            state: state.clone(),
        },
        Receiver {
            rx,
            state: state.clone(),
        },
        Limit(state),
    )
}
impl Limit {
    pub fn set(&self, limit: usize) {
        self.0.limit.store(limit, Ordering::Release);
        self.0.changed.notify_waiters();
    }
}
impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            state: self.state.clone(),
        }
    }
}
impl<T> Sender<T> {
    pub async fn send(&self, value: T) -> Result<(), mpsc::error::SendError<T>> {
        loop {
            let changed = self.state.changed.notified();
            // Register before checking capacity; receiving or increasing the live
            // bound cannot lose its wake-up between the check and the await.
            tokio::pin!(changed);
            changed.as_mut().enable();
            let reserved =
                self.state
                    .queued
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |queued| {
                        (queued < self.state.limit.load(Ordering::Acquire)).then_some(queued + 1)
                    });
            if reserved.is_ok() {
                return self.tx.send(value).map_err(|error| {
                    self.state.queued.fetch_sub(1, Ordering::AcqRel);
                    error
                });
            }
            if self.tx.is_closed() {
                return Err(mpsc::error::SendError(value));
            }
            tokio::select! { _ = changed => {}, _ = self.tx.closed() => return Err(mpsc::error::SendError(value)) }
        }
    }
}
impl<T> Receiver<T> {
    pub async fn recv(&mut self) -> Option<T> {
        let value = self.rx.recv().await;
        if value.is_some() {
            self.state.queued.fetch_sub(1, Ordering::AcqRel);
            self.state.changed.notify_waiters();
        }
        value
    }
}

#[cfg(test)]
mod tests {
    use super::channel;
    #[tokio::test(flavor = "current_thread")]
    async fn tunnel_queue_limits_change_live_without_losing_admitted_work() {
        let (tx, mut rx, limit) = channel(2);
        tx.send(1).await.unwrap();
        tx.send(2).await.unwrap();
        limit.set(1);
        let task = tokio::spawn(async move {
            tx.send(3).await.unwrap();
        });
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        assert_eq!(rx.recv().await, Some(1));
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        limit.set(2);
        task.await.unwrap();
        assert_eq!(rx.recv().await, Some(2));
        assert_eq!(rx.recv().await, Some(3));
    }
}
