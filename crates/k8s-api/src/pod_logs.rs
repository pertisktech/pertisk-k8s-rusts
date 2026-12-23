//! Container logs in the CRI file format (`<RFC3339Nano> <stream> <P|F> <msg>`)
//! under `/var/log/pods/<ns>_<pod>_<uid>/<container>/0.log`: reading with the
//! upstream `PodLogOptions`, and size-based rotation.

use std::fs;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub const LOG_ROOT: &str = "/var/log/pods";
/// Upstream KubeletConfiguration defaults.
const DEFAULT_MAX_SIZE: u64 = 10 * 1024 * 1024;
const DEFAULT_MAX_FILES: usize = 5;
const CURRENT: &str = "0.log";

#[derive(Debug, Default, Clone, PartialEq)]
pub struct LogOptions {
    pub container: Option<String>,
    pub tail_lines: Option<usize>,
    /// Unix seconds; older lines are skipped.
    pub since_secs: Option<u64>,
    pub limit_bytes: Option<usize>,
    pub timestamps: bool,
}

impl LogOptions {
    pub fn from_query(query: &str, now_secs: u64) -> Self {
        let value = |key: &str| crate::exec::query_value(query, key);
        let since_secs = value("sinceSeconds")
            .and_then(|s| s.parse::<u64>().ok())
            .map(|s| now_secs.saturating_sub(s))
            .or_else(|| value("sinceTime").and_then(|t| crate::kubectl::parse_rfc3339_secs(&t)));
        Self {
            container: value("container").filter(|c| !c.is_empty()),
            // Upstream treats a negative tailLines as "all".
            tail_lines: value("tailLines")
                .and_then(|s| s.parse::<i64>().ok())
                .filter(|n| *n >= 0)
                .map(|n| n as usize),
            since_secs,
            limit_bytes: value("limitBytes")
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|n| *n > 0),
            timestamps: crate::exec::query_flag(query, "timestamps"),
        }
    }
}

struct Record<'a> {
    timestamp: &'a str,
    message: &'a str,
    partial: bool,
}

fn parse_record(line: &str) -> Record<'_> {
    let mut parts = line.splitn(4, ' ');
    if let (Some(ts), Some("stdout" | "stderr"), Some(tag @ ("P" | "F")), message) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    {
        return Record {
            timestamp: ts,
            message: message.unwrap_or(""),
            partial: tag == "P",
        };
    }
    Record { timestamp: "", message: line, partial: false }
}

fn older_than(timestamp: &str, since: Option<u64>) -> bool {
    since.is_some_and(|since| {
        crate::kubectl::parse_rfc3339_secs(timestamp).is_some_and(|secs| secs < since)
    })
}

/// Joins partial records into lines and applies `since` / `timestamps`.
struct Renderer<'o> {
    out: Vec<u8>,
    opts: &'o LogOptions,
    at_line_start: bool,
    skipping: bool,
}

impl Renderer<'_> {
    fn push(&mut self, line: &str) {
        let record = parse_record(line);
        if self.at_line_start {
            self.skipping = older_than(record.timestamp, self.opts.since_secs);
            if !self.skipping && self.opts.timestamps && !record.timestamp.is_empty() {
                self.out.extend_from_slice(record.timestamp.as_bytes());
                self.out.push(b' ');
            }
        }
        if !self.skipping {
            self.out.extend_from_slice(record.message.as_bytes());
            if !record.partial {
                self.out.push(b'\n');
            }
        }
        self.at_line_start = !record.partial;
    }

    fn full(&self) -> bool {
        self.opts.limit_bytes.is_some_and(|limit| self.out.len() >= limit)
    }
}

/// Log files of each matching container, oldest first. Rotated files
/// (`0.log.<YYYYMMDD-HHMMSS>`) sort by name before the live `0.log`.
fn container_logs(root: &Path, namespace: &str, pod: &str, container: Option<&str>) -> Vec<Vec<PathBuf>> {
    let prefix = format!("{namespace}_{pod}_");
    let mut pod_dirs: Vec<PathBuf> = fs::read_dir(root)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with(&prefix))
        .map(|e| e.path())
        .collect();
    pod_dirs.sort();
    let mut out = Vec::new();
    for pod_dir in pod_dirs {
        let mut dirs: Vec<PathBuf> = fs::read_dir(&pod_dir)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .filter(|p| container.is_none_or(|c| p.file_name().is_some_and(|n| n == c)))
            .collect();
        dirs.sort();
        for dir in dirs {
            let files = log_files(&dir);
            if !files.is_empty() {
                out.push(files);
            }
        }
    }
    out
}

fn log_files(dir: &Path) -> Vec<PathBuf> {
    let mut rotated = rotated_files(dir);
    let current = dir.join(CURRENT);
    if current.is_file() {
        rotated.push(current);
    }
    rotated
}

fn rotated_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("0.log.") && !n.ends_with(".tmp"))
        })
        .collect();
    files.sort();
    files
}

/// Calls `visit` for each line from the end of `path`; stops when it returns false.
fn for_each_line_rev(path: &Path, mut visit: impl FnMut(&str) -> bool) -> bool {
    const CHUNK: u64 = 64 * 1024;
    let Ok(mut file) = fs::File::open(path) else {
        return true;
    };
    let Ok(mut pos) = file.seek(SeekFrom::End(0)) else {
        return true;
    };
    let mut carry: Vec<u8> = Vec::new();
    while pos > 0 {
        let start = pos.saturating_sub(CHUNK);
        let mut buf = vec![0u8; (pos - start) as usize];
        if file.seek(SeekFrom::Start(start)).is_err() || file.read_exact(&mut buf).is_err() {
            return true;
        }
        buf.extend_from_slice(&carry);
        let mut end = buf.len();
        while let Some(nl) = buf[..end].iter().rposition(|b| *b == b'\n') {
            let line = &buf[nl + 1..end];
            if !line.is_empty() && !visit(&String::from_utf8_lossy(line)) {
                return false;
            }
            end = nl;
        }
        carry = buf[..end].to_vec();
        pos = start;
    }
    carry.is_empty() || visit(&String::from_utf8_lossy(&carry))
}

/// The newest records holding the last `lines` complete lines, oldest first.
fn tail_records(files: &[PathBuf], lines: usize, since: Option<u64>) -> Vec<String> {
    let mut records = Vec::new();
    let mut complete = 0usize;
    for path in files.iter().rev() {
        let more = for_each_line_rev(path, |line| {
            let record = parse_record(line);
            if !record.partial {
                if complete == lines {
                    return false;
                }
                complete += 1;
            }
            if older_than(record.timestamp, since) {
                return false;
            }
            records.push(line.to_string());
            true
        });
        if !more {
            break;
        }
    }
    records.reverse();
    records
}

pub fn read_pod_logs(root: &Path, namespace: &str, pod: &str, opts: &LogOptions) -> Vec<u8> {
    let mut renderer = Renderer { out: Vec::new(), opts, at_line_start: true, skipping: false };
    let mut containers = container_logs(root, namespace, pod, opts.container.as_deref());
    if containers.is_empty() {
        let legacy = std::env::temp_dir().join("pertisk-cri").join(format!("{namespace}-{pod}"));
        let mut files: Vec<PathBuf> = fs::read_dir(legacy)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|e| e == "log"))
            .collect();
        files.sort();
        if !files.is_empty() {
            containers.push(files);
        }
    }
    'containers: for files in containers {
        renderer.at_line_start = true;
        if let Some(lines) = opts.tail_lines {
            for line in tail_records(&files, lines, opts.since_secs) {
                renderer.push(&line);
                if renderer.full() {
                    break 'containers;
                }
            }
            continue;
        }
        for path in files {
            let Ok(file) = fs::File::open(&path) else { continue };
            let mut reader = BufReader::new(file);
            let mut buf = Vec::new();
            loop {
                buf.clear();
                match reader.read_until(b'\n', &mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
                let line = String::from_utf8_lossy(&buf);
                let line = line.trim_end_matches('\n');
                if line.is_empty() {
                    continue;
                }
                renderer.push(line);
                if renderer.full() {
                    break 'containers;
                }
            }
        }
    }
    let mut out = renderer.out;
    if let Some(limit) = opts.limit_bytes {
        out.truncate(limit);
    }
    out
}

/// `containerLogMaxSize` / `containerLogMaxFiles` from a KubeletConfiguration.
fn config_limits(text: &str) -> (u64, usize) {
    let field = |key: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(key))
            .map(|v| v.trim().trim_matches('"').to_string())
    };
    let size = field("containerLogMaxSize:")
        .and_then(|v| parse_size(&v))
        .filter(|n| *n > 0)
        .unwrap_or(DEFAULT_MAX_SIZE);
    let files = field("containerLogMaxFiles:")
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n >= 2)
        .unwrap_or(DEFAULT_MAX_FILES);
    (size, files)
}

fn parse_size(value: &str) -> Option<u64> {
    let split = value.find(|c: char| !c.is_ascii_digit()).unwrap_or(value.len());
    let (number, unit) = value.split_at(split);
    let number: u64 = number.parse().ok()?;
    let factor: u64 = match unit {
        "" => 1,
        "Ki" => 1 << 10,
        "Mi" => 1 << 20,
        "Gi" => 1 << 30,
        "K" | "k" => 1_000,
        "M" => 1_000_000,
        "G" => 1_000_000_000,
        _ => return None,
    };
    number.checked_mul(factor)
}

fn rotation_stamp(now_secs: u64) -> String {
    let rfc = crate::store::unix_secs_rfc3339(now_secs as i64);
    let digits: String = rfc.chars().filter(|c| c.is_ascii_digit()).collect();
    let (date, time) = digits.split_at(8.min(digits.len()));
    format!("{date}-{time}")
}

/// Rotate every container log under `root` that exceeds `max_size`, keeping
/// `max_files` files per container (the live one included). Returns how many
/// logs were rotated.
pub fn rotate(root: &Path, max_size: u64, max_files: usize, now_secs: u64) -> usize {
    let mut rotated = 0;
    for pod_dir in fs::read_dir(root).into_iter().flatten().flatten() {
        for dir in fs::read_dir(pod_dir.path()).into_iter().flatten().flatten() {
            let dir = dir.path();
            let current = dir.join(CURRENT);
            if fs::metadata(&current).is_ok_and(|m| m.len() > max_size) {
                let target = dir.join(format!("{CURRENT}.{}", rotation_stamp(now_secs)));
                if !target.exists() && rotate_one(&current, &target, max_size).is_ok() {
                    rotated += 1;
                }
            }
            let old = rotated_files(&dir);
            let keep = max_files.saturating_sub(1);
            for path in old.iter().take(old.len().saturating_sub(keep)) {
                let _ = fs::remove_file(path);
            }
        }
    }
    rotated
}

/// containerd writes CRI logs with O_APPEND and `crictl` cannot ask it to
/// reopen them, so rotation is copy-then-truncate: lines written between the
/// two steps are lost. Only the last `max_size` bytes are kept.
fn rotate_one(current: &Path, target: &Path, max_size: u64) -> std::io::Result<()> {
    let mut src = fs::File::open(current)?;
    let len = src.metadata()?.len();
    let start = len.saturating_sub(max_size);
    src.seek(SeekFrom::Start(start))?;
    let mut reader = BufReader::new(src);
    if start > 0 {
        let mut skipped = Vec::new();
        reader.read_until(b'\n', &mut skipped)?;
    }
    let tmp = target.with_extension("tmp");
    {
        let mut dst = fs::File::create(&tmp)?;
        std::io::copy(&mut reader, &mut dst)?;
        dst.flush()?;
    }
    fs::rename(&tmp, target)?;
    fs::OpenOptions::new().write(true).open(current)?.set_len(0)
}

/// Rotate using limits from `<root_dir>/kubelet.yaml`.
pub fn rotate_from_config(root_dir: &Path) -> usize {
    let text = fs::read_to_string(root_dir.join("kubelet.yaml")).unwrap_or_default();
    let (size, files) = config_limits(&text);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    rotate(Path::new(LOG_ROOT), size, files, now)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            use std::sync::atomic::{AtomicUsize, Ordering};
            static N: AtomicUsize = AtomicUsize::new(0);
            let dir = std::env::temp_dir().join(format!(
                "pod-logs-test-{}-{}",
                std::process::id(),
                N.fetch_add(1, Ordering::SeqCst)
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_log(dir: &Path, name: &str, lines: &[&str]) {
        fs::create_dir_all(dir).unwrap();
        let mut text = lines.join("\n");
        text.push('\n');
        fs::write(dir.join(name), text).unwrap();
    }

    fn fixture() -> (TempDir, PathBuf) {
        let root = TempDir::new();
        let pod = root.path().join("ns_web_uid1");
        write_log(
            &pod.join("app"),
            "0.log.20261222-100000",
            &[
                "2026-12-22T10:00:00.1Z stdout F one",
                "2026-12-22T10:00:01.123456789Z stdout F two",
            ],
        );
        write_log(
            &pod.join("app"),
            "0.log",
            &[
                "2026-12-22T10:00:02Z stderr F three",
                "2026-12-22T10:00:03Z stdout P fo",
                "2026-12-22T10:00:03Z stdout F ur",
                "2026-12-22T10:00:04Z stdout F five",
            ],
        );
        write_log(&pod.join("side"), "0.log", &["2026-12-22T10:00:05Z stdout F sidecar"]);
        let root_path = root.path().to_path_buf();
        (root, root_path)
    }

    fn read(root: &Path, query: &str) -> String {
        let now = crate::kubectl::parse_rfc3339_secs("2026-12-22T10:00:10Z").unwrap();
        String::from_utf8(read_pod_logs(root, "ns", "web", &LogOptions::from_query(query, now))).unwrap()
    }

    #[test]
    fn reads_rotated_then_live_and_joins_partial_lines() {
        let (_tmp, root) = fixture();
        assert_eq!(read(&root, "container=app"), "one\ntwo\nthree\nfour\nfive\n");
        assert_eq!(read(&root, ""), "one\ntwo\nthree\nfour\nfive\nsidecar\n");
        assert_eq!(read(&root, "container=nope"), "");
    }

    #[test]
    fn tail_since_limit_and_timestamps() {
        let (_tmp, root) = fixture();
        assert_eq!(read(&root, "container=app&tailLines=2"), "four\nfive\n");
        assert_eq!(read(&root, "container=app&tailLines=4"), "two\nthree\nfour\nfive\n");
        assert_eq!(read(&root, "container=app&tailLines=0"), "");
        assert_eq!(read(&root, "container=app&tailLines=-1"), "one\ntwo\nthree\nfour\nfive\n");
        assert_eq!(read(&root, "container=app&sinceSeconds=7"), "four\nfive\n");
        assert_eq!(
            read(&root, "container=app&sinceTime=2026-12-22T10%3A00%3A02Z&tailLines=10"),
            "three\nfour\nfive\n"
        );
        assert_eq!(read(&root, "container=app&limitBytes=6"), "one\ntw");
        assert_eq!(
            read(&root, "container=app&tailLines=1&timestamps=true"),
            "2026-12-22T10:00:04Z five\n"
        );
    }

    #[test]
    fn tail_reads_backwards_across_chunk_boundaries() {
        let root = TempDir::new();
        let dir = root.path().join("ns_web_uid1").join("app");
        let lines: Vec<String> = (0..20_000)
            .map(|i| format!("2026-12-22T10:00:00Z stdout F line-{i:05}"))
            .collect();
        let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
        write_log(&dir, "0.log", &refs);
        assert_eq!(read(root.path(), "tailLines=3"), "line-19997\nline-19998\nline-19999\n");
        assert_eq!(read(root.path(), "").lines().count(), 20_000);
    }

    #[test]
    fn rotation_keeps_the_tail_truncates_live_and_prunes() {
        let root = TempDir::new();
        let dir = root.path().join("ns_web_uid1").join("app");
        let lines: Vec<String> = (0..100).map(|i| format!("2026-12-22T10:00:00Z stdout F line-{i:03}")).collect();
        let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
        write_log(&dir, "0.log", &refs);
        for stamp in ["20261222-090000", "20261222-090100", "20261222-090200"] {
            fs::write(dir.join(format!("0.log.{stamp}")), "old\n").unwrap();
        }
        let now = crate::kubectl::parse_rfc3339_secs("2026-12-22T10:30:00Z").unwrap();
        assert_eq!(rotate(root.path(), 400, 3, now), 1);
        assert_eq!(fs::metadata(dir.join("0.log")).unwrap().len(), 0);
        let rotated = rotated_files(&dir);
        let names: Vec<String> = rotated
            .iter()
            .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["0.log.20261222-090200", "0.log.20261222-103000"]);
        let kept = fs::read_to_string(dir.join("0.log.20261222-103000")).unwrap();
        assert!(kept.len() <= 400 && kept.starts_with("2026-12-22T10:00:00Z"));
        assert!(kept.ends_with("line-099\n"));
        assert_eq!(rotate(root.path(), 400, 3, now), 0, "small live log is left alone");
        assert_eq!(
            read(root.path(), "tailLines=1"),
            "line-099\n",
            "reads continue into the rotated file"
        );
    }

    #[test]
    fn limits_come_from_kubelet_config() {
        assert_eq!(config_limits(""), (DEFAULT_MAX_SIZE, DEFAULT_MAX_FILES));
        assert_eq!(
            config_limits("containerLogMaxSize: 50Mi\ncontainerLogMaxFiles: 3\n"),
            (50 << 20, 3)
        );
        assert_eq!(config_limits("containerLogMaxSize: \"1M\"\n").0, 1_000_000);
        assert_eq!(parse_size("bogus"), None);
    }
}
