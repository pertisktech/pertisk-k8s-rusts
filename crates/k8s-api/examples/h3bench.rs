//! HTTP/3 client benchmark against a live kube-apiserver.
//!
//! `cargo run --release -p k8s-api --example h3bench -- <kubeconfig> [path] [n] [concurrency]`

use std::time::{Duration, Instant};

fn stats(label: &str, mut samples: Vec<Duration>, wall: Duration) {
    samples.sort();
    let n = samples.len();
    let ms = |d: Duration| d.as_secs_f64() * 1000.0;
    let avg = samples.iter().map(|d| ms(*d)).sum::<f64>() / n as f64;
    println!(
        "{label:<34} n={n:<5} avg={avg:>7.2}ms p50={:>7.2}ms p99={:>7.2}ms rps={:>8.0}",
        ms(samples[n / 2]),
        ms(samples[(n * 99 / 100).min(n - 1)]),
        n as f64 / wall.as_secs_f64(),
    );
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let kubeconfig = args.first().expect("kubeconfig path");
    let path = args.get(1).map(String::as_str).unwrap_or("/api/v1/namespaces/default");
    let n: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(200);
    let concurrency: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(16);
    let client = k8s_api::Client::from_kubeconfig_file(std::path::Path::new(kubeconfig)).expect("kubeconfig");

    let (status, body) = client.request("GET", path, b"", Duration::from_secs(10)).expect("warmup");
    println!("GET {path} -> {status}, {} bytes, server {}", body.len(), client.addr);

    let mut samples = Vec::with_capacity(n);
    let wall = Instant::now();
    for _ in 0..n {
        let start = Instant::now();
        let (status, _) = client.request("GET", path, b"", Duration::from_secs(10)).expect("request");
        assert!(status < 400, "status {status}");
        samples.push(start.elapsed());
    }
    stats("sequential", samples, wall.elapsed());

    let per = n.div_ceil(concurrency);
    let wall = Instant::now();
    let handles: Vec<_> = (0..concurrency)
        .map(|_| {
            let client = client.clone();
            let path = path.to_string();
            std::thread::spawn(move || {
                let mut samples = Vec::with_capacity(per);
                for _ in 0..per {
                    let start = Instant::now();
                    let (status, _) = client.request("GET", &path, b"", Duration::from_secs(10)).expect("request");
                    assert!(status < 400, "status {status}");
                    samples.push(start.elapsed());
                }
                samples
            })
        })
        .collect();
    let samples: Vec<Duration> = handles.into_iter().flat_map(|h| h.join().unwrap()).collect();
    stats(&format!("concurrent x{concurrency}"), samples, wall.elapsed());
}
