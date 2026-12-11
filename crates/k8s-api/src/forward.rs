//! Userspace forwarding for Services.
//!
//! Each TCP rule copies bytes to the first endpoint. Each UDP rule relays
//! datagrams to the first endpoint. A UDP client gets its own upstream socket,
//! so each reply goes back to the client that sent the request. A client that is
//! idle for `UDP_IDLE` is dropped.
//!
//! By default a rule listens on `127.0.0.1` with a random port. With
//! `bind_cluster_ips`, it listens on its ClusterIP and port instead, which needs
//! `crate::alias` to have added that address to the loopback interface first.
//! This does not install iptables or pf rules.

use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};
use std::io;
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const UDP_IDLE: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(200);
const MAX_DATAGRAM: usize = 65_536;
const LOOPBACK: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Tcp,
    Udp,
}

impl Protocol {
    pub fn name(self) -> &'static str {
        match self {
            Self::Tcp => "TCP",
            Self::Udp => "UDP",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Forward {
    pub protocol: Protocol,
    pub local: SocketAddr,
    pub backend: SocketAddr,
}

struct Rule {
    protocol: Protocol,
    /// The ClusterIP and port from the rule, when the rule has one.
    listen: Option<SocketAddr>,
    backend: SocketAddr,
}

struct Running {
    protocol: Protocol,
    local: SocketAddr,
    backend: Arc<Mutex<SocketAddr>>,
    shutdown: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

/// ClusterIPs that have a listener rule. The caller adds them to the loopback interface
/// before `program` with `bind_cluster_ips` set.
pub fn cluster_ips(rules: &str) -> BTreeSet<Ipv4Addr> {
    parse_rules(rules)
        .values()
        .filter_map(|rule| match rule.listen {
            Some(SocketAddr::V4(addr)) => Some(*addr.ip()),
            _ => None,
        })
        .collect()
}

/// Start or update one listener per rule. With `bind_cluster_ips`, a rule listens on its
/// ClusterIP and port; otherwise it listens on `127.0.0.1` with a random port.
pub fn program(rules: &str, bind_cluster_ips: bool) -> Vec<Forward> {
    let desired = parse_rules(rules);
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
    for (key, rule) in desired {
        if let Some(running) = table.get(&key) {
            *running.backend.lock().unwrap_or_else(|err| err.into_inner()) = rule.backend;
            forwards.push(Forward {
                protocol: running.protocol,
                local: running.local,
                backend: rule.backend,
            });
            continue;
        }
        let bind = match rule.listen {
            Some(listen) if bind_cluster_ips => listen,
            _ => LOOPBACK,
        };
        let Some(running) = start(rule.protocol, bind, rule.backend) else {
            continue;
        };
        forwards.push(Forward {
            protocol: running.protocol,
            local: running.local,
            backend: rule.backend,
        });
        table.insert(key, running);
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

fn start(protocol: Protocol, bind: SocketAddr, backend: SocketAddr) -> Option<Running> {
    let backend_slot = Arc::new(Mutex::new(backend));
    let shutdown = Arc::new(AtomicBool::new(false));
    let slot = Arc::clone(&backend_slot);
    let stop = Arc::clone(&shutdown);
    let (local, thread) = match protocol {
        Protocol::Tcp => {
            let listener = TcpListener::bind(bind).ok()?;
            let local = listener.local_addr().ok()?;
            listener.set_nonblocking(true).ok()?;
            (local, std::thread::spawn(move || accept_loop(listener, slot, stop)))
        }
        Protocol::Udp => {
            let socket = UdpSocket::bind(bind).ok()?;
            let local = socket.local_addr().ok()?;
            socket.set_read_timeout(Some(POLL)).ok()?;
            (local, std::thread::spawn(move || udp_loop(socket, slot, stop)))
        }
    };
    Some(Running {
        protocol,
        local,
        backend: backend_slot,
        shutdown,
        thread: Some(thread),
    })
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
            Err(err) if is_timeout(&err) => {
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(_) => break,
        }
    }
}

fn udp_loop(listener: UdpSocket, backend: Arc<Mutex<SocketAddr>>, shutdown: Arc<AtomicBool>) {
    let mut flows: HashMap<SocketAddr, Flow> = HashMap::new();
    let mut buf = vec![0u8; MAX_DATAGRAM];
    while !shutdown.load(Ordering::Relaxed) {
        let (len, client) = match listener.recv_from(&mut buf) {
            Ok(received) => received,
            Err(err) if is_timeout(&err) => continue,
            Err(_) => break,
        };
        let target = *backend.lock().unwrap_or_else(|err| err.into_inner());
        // Drop flows that went idle or that point at an older endpoint.
        flows.retain(|_, flow| flow.backend == target && flow.is_alive());
        let flow = match flows.entry(client) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => match Flow::open(&listener, client, target) {
                Ok(flow) => entry.insert(flow),
                Err(_) => continue,
            },
        };
        flow.touch();
        let _ = flow.upstream.send(&buf[..len]);
    }
}

/// One UDP client talking to one endpoint through its own socket.
struct Flow {
    backend: SocketAddr,
    upstream: Arc<UdpSocket>,
    last_seen: Arc<Mutex<Instant>>,
    stop: Arc<AtomicBool>,
}

impl Flow {
    fn open(listener: &UdpSocket, client: SocketAddr, backend: SocketAddr) -> io::Result<Self> {
        let upstream = UdpSocket::bind("127.0.0.1:0")?;
        upstream.connect(backend)?;
        upstream.set_read_timeout(Some(POLL))?;
        let upstream = Arc::new(upstream);
        let last_seen = Arc::new(Mutex::new(Instant::now()));
        let stop = Arc::new(AtomicBool::new(false));
        let reply = listener.try_clone()?;
        let (up, seen, halt) = (Arc::clone(&upstream), Arc::clone(&last_seen), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut buf = vec![0u8; MAX_DATAGRAM];
            while !halt.load(Ordering::Relaxed) {
                match up.recv(&mut buf) {
                    Ok(len) => {
                        *seen.lock().unwrap_or_else(|err| err.into_inner()) = Instant::now();
                        let _ = reply.send_to(&buf[..len], client);
                    }
                    Err(err) => {
                        // A refused send (ICMP unreachable) returns at once; do not spin on it.
                        if !is_timeout(&err) {
                            std::thread::sleep(Duration::from_millis(20));
                        }
                        let idle = seen
                            .lock()
                            .unwrap_or_else(|err| err.into_inner())
                            .elapsed();
                        if idle > UDP_IDLE {
                            break;
                        }
                    }
                }
            }
            halt.store(true, Ordering::Relaxed);
        });
        Ok(Self {
            backend,
            upstream,
            last_seen,
            stop,
        })
    }

    fn touch(&self) {
        *self.last_seen.lock().unwrap_or_else(|err| err.into_inner()) = Instant::now();
    }

    fn is_alive(&self) -> bool {
        !self.stop.load(Ordering::Relaxed)
    }
}

impl Drop for Flow {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

fn is_timeout(err: &io::Error) -> bool {
    matches!(err.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut)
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

fn parse_rules(rules: &str) -> HashMap<String, Rule> {
    let mut desired = HashMap::new();
    for line in rules.lines() {
        let Some((key, rule)) = parse_rule(line) else {
            continue;
        };
        desired.insert(key, rule);
    }
    desired
}

fn parse_rule(line: &str) -> Option<(String, Rule)> {
    let rest = line.strip_prefix("SERVICE ")?;
    let (left, right) = rest.split_once(" -> ")?;
    let mut parts = left.split_whitespace();
    let service = parts.next()?;
    let cluster = parts.next()?;
    let (address, protocol) = cluster.rsplit_once('/')?;
    let protocol = if protocol.eq_ignore_ascii_case("TCP") {
        Protocol::Tcp
    } else if protocol.eq_ignore_ascii_case("UDP") {
        Protocol::Udp
    } else {
        return None;
    };
    let listen = address.parse().ok();
    let backend = right.split(',').next()?.trim();
    let (endpoint, _node) = backend.rsplit_once('@')?;
    let backend = endpoint.parse().ok()?;
    Some((
        format!("{service} {cluster}"),
        Rule {
            protocol,
            listen,
            backend,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    // The listener table is process-wide and `program` drops rules it was not given,
    // so every forwarding check lives in this one test.
    #[test]
    fn services_forward_tcp_and_udp_to_their_endpoints() {
        let tcp_backend = TcpListener::bind("127.0.0.1:0").unwrap();
        let tcp_port = tcp_backend.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let (mut socket, _) = tcp_backend.accept().unwrap();
            let mut buf = [0u8; 4];
            socket.read_exact(&mut buf).unwrap();
            socket.write_all(&buf).unwrap();
        });

        let udp_backend = UdpSocket::bind("127.0.0.1:0").unwrap();
        let udp_port = udp_backend.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let mut buf = [0u8; 512];
            while let Ok((len, from)) = udp_backend.recv_from(&mut buf) {
                let mut reply = b"echo:".to_vec();
                reply.extend_from_slice(&buf[..len]);
                let _ = udp_backend.send_to(&reply, from);
            }
        });

        let rules = format!(
            "SERVICE default/echo 10.96.0.20:{tcp_port}/TCP -> 127.0.0.1:{tcp_port}@control-plane\n\
             SERVICE kube-system/dns 10.96.0.10:{udp_port}/UDP -> 127.0.0.1:{udp_port}@control-plane\n"
        );
        let forwards = program(&rules, false);
        assert_eq!(forwards.len(), 2, "{forwards:?}");
        let tcp = forwards.iter().find(|f| f.protocol == Protocol::Tcp).unwrap();
        let udp = forwards.iter().find(|f| f.protocol == Protocol::Udp).unwrap();
        assert_eq!(tcp.backend.port(), tcp_port);
        assert_eq!(udp.backend.port(), udp_port);

        let mut client = TcpStream::connect(tcp.local).unwrap();
        client.write_all(b"ping").unwrap();
        let mut buf = [0u8; 4];
        client.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ping");

        let first = UdpSocket::bind("127.0.0.1:0").unwrap();
        let second = UdpSocket::bind("127.0.0.1:0").unwrap();
        for socket in [&first, &second] {
            socket.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        }
        first.send_to(b"one", udp.local).unwrap();
        second.send_to(b"two", udp.local).unwrap();
        let mut reply = [0u8; 64];
        let (len, _) = first.recv_from(&mut reply).unwrap();
        assert_eq!(&reply[..len], b"echo:one");
        let (len, _) = second.recv_from(&mut reply).unwrap();
        assert_eq!(&reply[..len], b"echo:two");

        let again = program(&rules, false);
        assert_eq!(again.iter().find(|f| f.protocol == Protocol::Tcp).unwrap().local, tcp.local);
        assert_eq!(again.iter().find(|f| f.protocol == Protocol::Udp).unwrap().local, udp.local);
    }

    #[test]
    fn cluster_ips_come_from_rules_with_ports_and_endpoints() {
        let rules = "SERVICE default/echo 10.96.0.20:7/TCP -> 10.244.0.8:7@control-plane\n\
                     SERVICE kube-system/dns 10.96.0.10:53/UDP -> 10.244.0.8:53@control-plane\n\
                     SERVICE default/headless None:80/TCP -> no endpoints\n\
                     SERVICE default/empty 10.96.0.30 -> no endpoints\n";
        let ips = cluster_ips(rules);
        assert_eq!(
            ips.into_iter().map(|ip| ip.to_string()).collect::<Vec<_>>(),
            ["10.96.0.10", "10.96.0.20"]
        );
    }
}
