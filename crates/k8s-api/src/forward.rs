//! Userspace TCP forwarding for Services.
//!
//! Each TCP rule listens on `127.0.0.1` and copies bytes to the first endpoint.
//! UDP rules stay in the rules file. This does not install iptables or pf rules,
//! and it does not add the cluster IP to a local interface.

use std::collections::HashMap;
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Forward {
    pub local: SocketAddr,
    pub backend: SocketAddr,
}

struct Running {
    local: SocketAddr,
    backend: Arc<Mutex<SocketAddr>>,
    shutdown: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

pub fn program(rules: &str) -> Vec<Forward> {
    let desired = parse_tcp_rules(rules);
    let mut table = listeners().lock().unwrap_or_else(|err| err.into_inner());
    let stale: Vec<String> = table
        .keys()
        .filter(|key| !desired.contains_key(*key))
        .cloned()
        .collect();
    let mut stopped = Vec::new();
    for key in stale {
        if let Some(mut running) = table.remove(&key) {
            running.shutdown.store(true, Ordering::Relaxed);
            if let Some(thread) = running.thread.take() {
                stopped.push(thread);
            }
        }
    }
    let mut forwards = Vec::new();
    for (key, backend) in desired {
        if let Some(running) = table.get(&key) {
            *running.backend.lock().unwrap_or_else(|err| err.into_inner()) = backend;
            forwards.push(Forward {
                local: running.local,
                backend,
            });
            continue;
        }
        let listener = match TcpListener::bind("127.0.0.1:0") {
            Ok(listener) => listener,
            Err(_) => continue,
        };
        let Ok(local) = listener.local_addr() else {
            continue;
        };
        listener.set_nonblocking(true).ok();
        let backend_slot = Arc::new(Mutex::new(backend));
        let shutdown = Arc::new(AtomicBool::new(false));
        let slot = Arc::clone(&backend_slot);
        let stop = Arc::clone(&shutdown);
        let thread = std::thread::spawn(move || accept_loop(listener, slot, stop));
        table.insert(
            key,
            Running {
                local,
                backend: backend_slot,
                shutdown,
                thread: Some(thread),
            },
        );
        forwards.push(Forward { local, backend });
    }
    drop(table);
    for thread in stopped {
        let _ = thread.join();
    }
    forwards.sort_by_key(|forward| forward.local);
    forwards
}

fn listeners() -> &'static Mutex<HashMap<String, Running>> {
    static LISTENERS: OnceLock<Mutex<HashMap<String, Running>>> = OnceLock::new();
    LISTENERS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn accept_loop(listener: TcpListener, backend: Arc<Mutex<SocketAddr>>, shutdown: Arc<AtomicBool>) {
    while !shutdown.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((inbound, _)) => {
                let _ = inbound.set_nonblocking(false);
                let target = *backend.lock().unwrap_or_else(|err| err.into_inner());
                std::thread::spawn(move || {
                    if let Ok(outbound) = TcpStream::connect_timeout(&target, Duration::from_millis(500)) {
                        bridge(inbound, outbound);
                    }
                });
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock || err.kind() == io::ErrorKind::TimedOut => {
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(_) => break,
        }
    }
}

fn bridge(mut left: TcpStream, mut right: TcpStream) {
    let _ = left.set_read_timeout(None);
    let _ = right.set_read_timeout(None);
    let mut to_backend = match left.try_clone() {
        Ok(stream) => stream,
        Err(_) => return,
    };
    let mut from_client = match right.try_clone() {
        Ok(stream) => stream,
        Err(_) => return,
    };
    std::thread::spawn(move || {
        let _ = io::copy(&mut to_backend, &mut from_client);
        let _ = from_client.shutdown(std::net::Shutdown::Write);
    });
    let _ = io::copy(&mut right, &mut left);
    let _ = left.shutdown(std::net::Shutdown::Write);
}

fn parse_tcp_rules(rules: &str) -> HashMap<String, SocketAddr> {
    let mut desired = HashMap::new();
    for line in rules.lines() {
        let Some((key, backend)) = parse_tcp_rule(line) else {
            continue;
        };
        desired.insert(key, backend);
    }
    desired
}

fn parse_tcp_rule(line: &str) -> Option<(String, SocketAddr)> {
    let rest = line.strip_prefix("SERVICE ")?;
    let (left, right) = rest.split_once(" -> ")?;
    let mut parts = left.split_whitespace();
    let service = parts.next()?;
    let cluster = parts.next()?;
    let (_address, protocol) = cluster.rsplit_once('/')?;
    if !protocol.eq_ignore_ascii_case("TCP") {
        return None;
    }
    let backend = right.split(',').next()?.trim();
    let (endpoint, _node) = backend.rsplit_once('@')?;
    let backend = endpoint.parse().ok()?;
    Some((format!("{service} {cluster}"), backend))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    #[test]
    fn tcp_service_forwards_bytes_to_the_endpoint() {
        let backend = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = backend.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let (mut socket, _) = backend.accept().unwrap();
            let mut buf = [0u8; 4];
            socket.read_exact(&mut buf).unwrap();
            socket.write_all(&buf).unwrap();
        });
        let rules = format!(
            "SERVICE default/echo 10.96.0.20:{port}/TCP -> 127.0.0.1:{port}@control-plane\nSERVICE kube-system/dns 10.96.0.10:53/UDP -> 10.244.0.8:53@control-plane\n"
        );
        let forwards = program(&rules);
        assert_eq!(forwards.len(), 1, "{forwards:?}");
        assert_eq!(forwards[0].backend.port(), port);
        let mut client = TcpStream::connect(forwards[0].local).unwrap();
        client.write_all(b"ping").unwrap();
        let mut buf = [0u8; 4];
        client.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ping");
        let again = program(&rules);
        assert_eq!(again[0].local, forwards[0].local);
    }
}
