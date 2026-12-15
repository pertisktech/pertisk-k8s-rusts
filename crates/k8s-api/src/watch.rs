//! Long-lived HTTP/3 watches.
//!
//! A watch is one GET that stays open. The apiserver writes a JSON object per
//! line (`{"type":"ADDED","object":...}`). Controllers reconcile on each event
//! instead of sleeping between polls.

use std::collections::VecDeque;
use std::sync::{mpsc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::client::{Client, WatchNote};
use crate::ApiError;

pub struct WatchStream {
    early: Mutex<VecDeque<Value>>,
    rx: mpsc::Receiver<WatchNote>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl WatchStream {
    pub fn recv_timeout(&self, timeout: Duration) -> Result<Value, ApiError> {
        if let Some(event) = self.early.lock().expect("watch").pop_front() {
            return Ok(event);
        }
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(ApiError::message("watch timed out"));
            }
            match self.rx.recv_timeout(remaining) {
                Ok(WatchNote::Event(event)) => return Ok(event),
                Ok(WatchNote::Ready) => continue,
                Ok(WatchNote::Failed(message)) => return Err(ApiError::message(message)),
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    return Err(ApiError::message("watch timed out"))
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(ApiError::message("watch closed"))
                }
            }
        }
    }
}

impl Drop for WatchStream {
    fn drop(&mut self) {
        self.stop.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

struct StopGuard {
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for StopGuard {
    fn drop(&mut self) {
        self.stop.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Client {
    /// Open one collection watch. The first call returns after the response headers.
    pub fn open_watch(&self, path: &str) -> Result<WatchStream, ApiError> {
        let (rx, stop, thread) = spawn_watch(self.clone(), &[path]);
        let mut early = VecDeque::new();
        if let Err(err) = wait_ready(1, &rx, &mut early) {
            drop(stop);
            let _ = thread.join();
            return Err(err);
        }
        Ok(WatchStream {
            early: Mutex::new(early),
            rx,
            stop: Some(stop),
            thread: Some(thread),
        })
    }

    /// Reconcile once, then again whenever a watched collection changes.
    /// Returns when the HTTP/3 streams close.
    pub fn follow(
        &self,
        paths: &[&str],
        mut reconcile: impl FnMut(&Client) -> Result<(), ApiError>,
    ) -> Result<(), ApiError> {
        if paths.is_empty() {
            return Err(ApiError::message("watch requires a path"));
        }
        let (rx, stop, thread) = spawn_watch(self.clone(), paths);
        let _guard = StopGuard {
            stop: Some(stop),
            thread: Some(thread),
        };
        let mut early = VecDeque::new();
        wait_ready(paths.len(), &rx, &mut early)?;
        reconcile(self)?;
        loop {
            match rx.recv() {
                Ok(WatchNote::Event(_)) => {
                    let mut failed = None;
                    loop {
                        match rx.try_recv() {
                            Ok(WatchNote::Event(_) | WatchNote::Ready) => {}
                            Ok(WatchNote::Failed(message)) => {
                                failed = Some(message);
                                break;
                            }
                            Err(mpsc::TryRecvError::Empty) => break,
                            Err(mpsc::TryRecvError::Disconnected) => {
                                return Err(ApiError::message("watch closed"));
                            }
                        }
                    }
                    reconcile(self)?;
                    if let Some(message) = failed {
                        return Err(ApiError::message(message));
                    }
                }
                Ok(WatchNote::Ready) => {}
                Ok(WatchNote::Failed(message)) => return Err(ApiError::message(message)),
                Err(_) => return Err(ApiError::message("watch closed")),
            }
        }
    }
}

fn spawn_watch(
    client: Client,
    paths: &[&str],
) -> (
    mpsc::Receiver<WatchNote>,
    tokio::sync::oneshot::Sender<()>,
    JoinHandle<()>,
) {
    let (tx, rx) = mpsc::channel();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let paths: Vec<String> = paths.iter().map(|path| (*path).to_string()).collect();
    let thread = std::thread::spawn(move || {
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(err) => {
                let _ = tx.send(WatchNote::Failed(err.to_string()));
                return;
            }
        };
        let result = runtime.block_on(client.stream_watches(&paths, tx.clone(), stop_rx));
        runtime.shutdown_timeout(Duration::from_secs(1));
        if let Err(err) = result {
            let _ = tx.send(WatchNote::Failed(err.to_string()));
        }
    });
    (rx, stop_tx, thread)
}

fn wait_ready(
    expected: usize,
    rx: &mpsc::Receiver<WatchNote>,
    early: &mut VecDeque<Value>,
) -> Result<(), ApiError> {
    wait_ready_for(expected, rx, early, Duration::from_secs(10))
}

fn wait_ready_for(
    expected: usize,
    rx: &mpsc::Receiver<WatchNote>,
    early: &mut VecDeque<Value>,
    timeout: Duration,
) -> Result<(), ApiError> {
    let mut ready = 0;
    let deadline = Instant::now() + timeout;
    while ready < expected {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(ApiError::Unreachable("timed out opening watch".into()));
        }
        match rx.recv_timeout(remaining) {
            Ok(WatchNote::Ready) => ready += 1,
            Ok(WatchNote::Event(event)) => early.push_back(event),
            Ok(WatchNote::Failed(message)) => return Err(ApiError::message(message)),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                return Err(ApiError::Unreachable("timed out opening watch".into()));
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err(ApiError::message("watch closed"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn stream_from(
        early: VecDeque<Value>,
        rx: mpsc::Receiver<WatchNote>,
        stop: Option<tokio::sync::oneshot::Sender<()>>,
        thread: Option<JoinHandle<()>>,
    ) -> WatchStream {
        WatchStream {
            early: Mutex::new(early),
            rx,
            stop,
            thread,
        }
    }

    #[test]
    fn wait_ready_buffers_early_events_then_succeeds() {
        let (tx, rx) = mpsc::channel();
        tx.send(WatchNote::Event(json!({"type":"ADDED"}))).unwrap();
        tx.send(WatchNote::Ready).unwrap();
        let mut early = VecDeque::new();
        wait_ready_for(1, &rx, &mut early, Duration::from_secs(1)).unwrap();
        assert_eq!(early.len(), 1);
        assert_eq!(early[0]["type"], "ADDED");
    }

    #[test]
    fn wait_ready_returns_failed() {
        let (tx, rx) = mpsc::channel();
        tx.send(WatchNote::Failed("boom".into())).unwrap();
        let mut early = VecDeque::new();
        let err = wait_ready_for(1, &rx, &mut early, Duration::from_secs(1)).unwrap_err();
        assert_eq!(err.to_string(), "boom");
    }

    #[test]
    fn wait_ready_times_out() {
        let (_tx, rx) = mpsc::channel::<WatchNote>();
        let mut early = VecDeque::new();
        let err = wait_ready_for(1, &rx, &mut early, Duration::from_millis(20)).unwrap_err();
        assert!(matches!(err, ApiError::Unreachable(msg) if msg.contains("timed out")));
    }

    #[test]
    fn wait_ready_closed_channel() {
        let (tx, rx) = mpsc::channel::<WatchNote>();
        drop(tx);
        let mut early = VecDeque::new();
        let err = wait_ready_for(1, &rx, &mut early, Duration::from_secs(1)).unwrap_err();
        assert_eq!(err.to_string(), "watch closed");
    }

    #[test]
    fn recv_timeout_drains_early_then_channel() {
        let (tx, rx) = mpsc::channel();
        let mut early = VecDeque::new();
        early.push_back(json!({"n":1}));
        let stream = stream_from(early, rx, None, None);
        assert_eq!(stream.recv_timeout(Duration::from_millis(50)).unwrap()["n"], 1);
        tx.send(WatchNote::Ready).unwrap();
        tx.send(WatchNote::Event(json!({"n":2}))).unwrap();
        assert_eq!(stream.recv_timeout(Duration::from_millis(50)).unwrap()["n"], 2);
    }

    #[test]
    fn recv_timeout_failed_and_timeout_and_closed() {
        let (tx, rx) = mpsc::channel();
        let stream = stream_from(VecDeque::new(), rx, None, None);
        tx.send(WatchNote::Failed("watch broken".into())).unwrap();
        assert_eq!(
            stream.recv_timeout(Duration::from_millis(50)).unwrap_err().to_string(),
            "watch broken"
        );

        let (tx, rx) = mpsc::channel::<WatchNote>();
        let stream = stream_from(VecDeque::new(), rx, None, None);
        let err = stream.recv_timeout(Duration::from_millis(20)).unwrap_err();
        assert_eq!(err.to_string(), "watch timed out");
        drop(tx);

        let (tx, rx) = mpsc::channel::<WatchNote>();
        drop(tx);
        let stream = stream_from(VecDeque::new(), rx, None, None);
        assert_eq!(
            stream.recv_timeout(Duration::from_millis(50)).unwrap_err().to_string(),
            "watch closed"
        );
    }

    #[test]
    fn drop_joins_background_thread() {
        let (tx, rx) = mpsc::channel::<WatchNote>();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
            let _ = stop_rx.blocking_recv();
            drop(tx);
        });
        let stream = stream_from(VecDeque::new(), rx, Some(stop_tx), Some(thread));
        drop(stream);
    }
}

