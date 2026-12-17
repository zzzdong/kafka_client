//! Mixed Rust + Java consumer-group interoperability tests (D-03 / Q-07).
//!
//! Two members share one topic (2 partitions, 8 keyed records):
//!
//! * Scenario A ("Java first"): the Java consumer joins first and therefore
//!   leads the group; the Rust consumer joins afterwards as a follower and
//!   decodes the assignment computed by Java's eager `StickyAssignor`.
//! * Scenario B ("Rust first"): the Rust consumer joins first and leads; the
//!   Java consumer joins afterwards as a follower and decodes the assignment
//!   computed by the Rust leader.
//!
//! What is asserted (per D-03):
//!
//! * both implementations speak the same classic consumer-group protocol
//!   (`sticky` protocol name, standard `owned_partitions` / assignment layout)
//!   and complete the rebalance without protocol errors;
//! * the two members' partition assignments are non-empty, disjoint and cover
//!   every partition;
//! * every produced `(partition, offset)` is consumed exactly once across both
//!   members — no loss, no duplicate — including after the Java member leaves
//!   and the Rust member takes over its partition.
//!
//! Cross-implementation stickiness is intentionally **not** asserted: Java's
//! eager `StickyAssignor` keeps its previous assignment in its private
//! `user_data` and leaves the standard `owned_partitions` empty, so only wire
//! compatibility and assignment legality are checked.
//!
//! Offset hand-off: the Java helper runs with `enable.auto.commit=false` and
//! commits its delivered positions after every poll batch (and in
//! `onPartitionsRevoked`); the Rust consumer commits delivered positions on
//! its auto-commit interval and before every rebalance. That is what makes the
//! eager rebalance hand-off deterministic: whichever member loses a partition
//! after delivering records has already committed up to its delivered offset.
//! In Scenario A the records are produced *before* Java joins and Rust joins
//! later, so Java (joining first, with `auto.offset.reset=earliest`) normally
//! consumes all 8 records before the rebalance completes and Rust resumes from
//! Java's committed offsets (consuming 0); whichever way the race goes, the
//! union/disjoint assertions must hold. In Scenario B the records are produced
//! after the mixed assignment has settled, so both members consume their own
//! partition concurrently (4 + 4).
//!
//! Environment gating: the tests only run when `KAFKA_INTEROP_JAVA=1` is set
//! and a `java`/`javac` toolchain plus the `kafka-clients` jar are available;
//! otherwise they print `SKIP ...` and return successfully, so normal CI
//! without a JVM stays green. See the report / run instructions:
//!
//! ```text
//! KAFKA_INTEROP_JAVA=1 JAVA_HOME=/usr/lib/jvm/java-27-openjdk \
//! KAFKA_BOOTSTRAP=127.0.0.1:9092 KAFKA_CLUSTER_SIZE=1 RUST_TEST_THREADS=1 \
//!   cargo test --features integration_tests --test java_interop -- --nocapture
//! ```
//!
//! Optional overrides for non-Debian layouts:
//! `KAFKA_INTEROP_KAFKA_LIBS=/path/to/kafka/libs` (a directory containing
//! `kafka-clients-*.jar` and its dependencies) or
//! `KAFKA_INTEROP_KAFKA_JAR=/path/to/kafka-clients.jar` (its parent directory
//! is put on the classpath as a wildcard).
//!
//! Cleanup: the Java source is compiled into a unique directory under
//! `std::env::temp_dir()` that is removed on drop; the JVM is stopped via a
//! stop file (graceful LeaveGroup) and is killed + reaped if it does not exit;
//! the unique topic and consumer group are deleted at the end of each test.

#![cfg(feature = "integration_tests")]

mod common;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::{build_test_client, compose, run_with_timeout};
use kafka_client::{
    Client, Consumer, ConsumerConfig, KafkaErrorCode, PartitionAssignmentStrategy, ProducerConfig,
    ProducerRecord,
};
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const PARTITION_COUNT: i32 = 2;
const RECORD_COUNT: usize = 8;

// ============================================================================
// Small utilities
// ============================================================================

static UNIQUE_COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = UNIQUE_COUNTER.fetch_add(1, Ordering::SeqCst);
    format!("{prefix}-{}-{nanos}-{seq}", std::process::id())
}

fn bootstrap_string() -> String {
    std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "127.0.0.1:29092".to_string())
}

fn full_partition_set() -> BTreeSet<i32> {
    (0..PARTITION_COUNT).collect()
}

/// A unique directory under `std::env::temp_dir()` that is removed on drop.
/// It holds the compiled Java classes and the stop-file handshake.
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let seq = UNIQUE_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path =
            std::env::temp_dir().join(format!("{prefix}-{}-{nanos}-{seq}", std::process::id()));
        std::fs::create_dir_all(&path)
            .unwrap_or_else(|e| panic!("failed to create temp dir {}: {e}", path.display()));
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!(
                "  cleanup: failed to remove temp dir {}: {error}",
                self.path.display()
            );
        }
    }
}

// ============================================================================
// Java toolchain discovery + fixture compilation
// ============================================================================

struct JavaToolchain {
    java: PathBuf,
    javac: PathBuf,
    /// Directory containing `kafka-clients-*.jar` and its dependencies; put on
    /// the classpath as `<dir>/*`.
    libs_dir: PathBuf,
}

fn dir_has_kafka_clients(dir: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        name.starts_with("kafka-clients-") && name.ends_with(".jar")
    })
}

fn find_kafka_libs() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("KAFKA_INTEROP_KAFKA_LIBS") {
        let dir = PathBuf::from(dir);
        return dir_has_kafka_clients(&dir).then_some(dir);
    }
    if let Some(jar) = std::env::var_os("KAFKA_INTEROP_KAFKA_JAR") {
        let jar = PathBuf::from(jar);
        if jar.is_file() {
            return jar.parent().map(Path::to_path_buf);
        }
        return None;
    }
    let default = PathBuf::from("/usr/share/kafka/libs");
    dir_has_kafka_clients(&default).then_some(default)
}

/// Resolve the Java toolchain, or return `None` (after printing why) so the
/// test can skip without failing when the environment does not opt in.
fn java_toolchain() -> Option<JavaToolchain> {
    if std::env::var("KAFKA_INTEROP_JAVA").ok().as_deref() != Some("1") {
        println!(
            "SKIP java interop test: set KAFKA_INTEROP_JAVA=1 (plus java/javac and kafka-clients) to enable"
        );
        return None;
    }

    let java_home = std::env::var_os("JAVA_HOME").map(PathBuf::from);
    let (java, javac) = match &java_home {
        Some(home) => (home.join("bin/java"), home.join("bin/javac")),
        None => (PathBuf::from("java"), PathBuf::from("javac")),
    };
    for (label, tool) in [("java", &java), ("javac", &javac)] {
        let runnable = std::process::Command::new(tool)
            .arg("-version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false);
        if !runnable {
            println!(
                "SKIP java interop test: `{label}` not found or not runnable ({})",
                tool.display()
            );
            return None;
        }
    }

    let Some(libs_dir) = find_kafka_libs() else {
        println!(
            "SKIP java interop test: kafka-clients jar not found (checked KAFKA_INTEROP_KAFKA_LIBS, \
             KAFKA_INTEROP_KAFKA_JAR and /usr/share/kafka/libs)"
        );
        return None;
    };

    Some(JavaToolchain {
        java,
        javac,
        libs_dir,
    })
}

fn fixture_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/interop/InteropConsumer.java")
}

/// Compile the Java fixture into `<temp>/classes` and return that directory.
async fn compile_fixture(toolchain: &JavaToolchain, temp: &TempDir) -> PathBuf {
    let classes = temp.path().join("classes");
    std::fs::create_dir_all(&classes)
        .unwrap_or_else(|e| panic!("failed to create {}: {e}", classes.display()));
    let source = fixture_path();
    assert!(
        source.is_file(),
        "Java fixture not found at {}",
        source.display()
    );
    let output = Command::new(&toolchain.javac)
        .arg("-encoding")
        .arg("UTF-8")
        .arg("-d")
        .arg(&classes)
        .arg("-cp")
        .arg(format!("{}/*", toolchain.libs_dir.display()))
        .arg(&source)
        .output()
        .await
        .expect("failed to spawn javac");
    assert!(
        output.status.success(),
        "javac failed (status {:?})\n--- stdout ---\n{}\n--- stderr ---\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    println!("  compiled {} -> {}", source.display(), classes.display());
    classes
}

// ============================================================================
// Java consumer process: spawn, line parsing, stop/kill+wait
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StreamKind {
    Stdout,
    Stderr,
}

struct JavaLine {
    stream: StreamKind,
    text: String,
}

fn spawn_line_reader<R>(
    reader: R,
    stream: StreamKind,
    tx: mpsc::UnboundedSender<JavaLine>,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(reader).lines();
        loop {
            match lines.next_line().await {
                Ok(Some(text)) => {
                    if tx.send(JavaLine { stream, text }).is_err() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    let _ = tx.send(JavaLine {
                        stream,
                        text: format!("<read error: {error}>"),
                    });
                    break;
                }
            }
        }
    })
}

/// Parse `[topic:0,topic:1]` into the sorted, deduplicated partition list for
/// `expected_topic`. Empty assignments (`[]`) parse to an empty list.
fn parse_partition_list(rest: &str, expected_topic: &str) -> Option<Vec<i32>> {
    let inner = rest.trim().strip_prefix('[')?.strip_suffix(']')?;
    let mut partitions = Vec::new();
    for item in inner.split(',') {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        let (topic, partition) = item.split_once(':')?;
        if topic.trim() != expected_topic {
            continue;
        }
        partitions.push(partition.trim().parse::<i32>().ok()?);
    }
    partitions.sort_unstable();
    partitions.dedup();
    Some(partitions)
}

/// Handle to a running `InteropConsumer` JVM. Output is read by dedicated
/// tasks (stdout and stderr separately, so neither pipe can block the JVM) and
/// delivered as lines over a channel.
struct JavaProc {
    child: Child,
    rx: mpsc::UnboundedReceiver<JavaLine>,
    stdout_task: Option<JoinHandle<()>>,
    stderr_task: Option<JoinHandle<()>>,
    topic: String,
    /// Every stdout/stderr line seen so far, for failure diagnostics.
    log: Vec<String>,
    /// Latest `JAVA ASSIGNED [...]` partition set.
    assigned: Option<Vec<i32>>,
    /// Latest `JAVA REVOKED [...]` partition set.
    revoked: Option<Vec<i32>>,
    /// Every `JAVA RECORD topic:partition:offset` line, in arrival order.
    records: Vec<(i32, i64)>,
    /// `JAVA WARN` / `JAVA ERROR` lines (for example a failed handoff commit);
    /// a clean run must not produce any.
    warnings: Vec<String>,
}

impl JavaProc {
    async fn spawn(
        toolchain: &JavaToolchain,
        classes: &Path,
        bootstrap: &str,
        topic: &str,
        group: &str,
        max_seconds: u64,
        stop_file: &Path,
    ) -> Self {
        let classpath = format!("{}:{}/*", classes.display(), toolchain.libs_dir.display());
        let mut child = Command::new(&toolchain.java)
            .arg("-cp")
            .arg(classpath)
            .arg("InteropConsumer")
            .arg(bootstrap)
            .arg(topic)
            .arg(group)
            .arg(max_seconds.to_string())
            .arg(stop_file)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap_or_else(|e| panic!("failed to spawn java consumer: {e}"));
        let stdout = child.stdout.take().expect("java stdout is piped");
        let stderr = child.stderr.take().expect("java stderr is piped");
        let (tx, rx) = mpsc::unbounded_channel();
        let stdout_task = spawn_line_reader(stdout, StreamKind::Stdout, tx.clone());
        let stderr_task = spawn_line_reader(stderr, StreamKind::Stderr, tx);
        println!(
            "  spawned java consumer: {bootstrap} topic={topic} group={group} stop_file={}",
            stop_file.display()
        );
        Self {
            child,
            rx,
            stdout_task: Some(stdout_task),
            stderr_task: Some(stderr_task),
            topic: topic.to_string(),
            log: Vec::new(),
            assigned: None,
            revoked: None,
            records: Vec::new(),
            warnings: Vec::new(),
        }
    }

    fn process_line(&mut self, stream: StreamKind, text: String) {
        let tag = match stream {
            StreamKind::Stdout => "out",
            StreamKind::Stderr => "err",
        };
        match stream {
            StreamKind::Stdout => println!("  [java] {text}"),
            StreamKind::Stderr => eprintln!("  [java stderr] {text}"),
        }
        self.log.push(format!("{tag}: {text}"));
        if stream != StreamKind::Stdout {
            return;
        }

        if text.starts_with("JAVA WARN ") || text.starts_with("JAVA ERROR ") {
            self.warnings.push(text.clone());
            return;
        }

        if let Some(rest) = text.strip_prefix("JAVA ASSIGNED ") {
            match parse_partition_list(rest, &self.topic) {
                Some(parts) => self.assigned = Some(parts),
                None => self
                    .log
                    .push(format!("unparsable JAVA ASSIGNED line: {text}")),
            }
        } else if let Some(rest) = text.strip_prefix("JAVA REVOKED ") {
            match parse_partition_list(rest, &self.topic) {
                Some(parts) => self.revoked = Some(parts),
                None => self
                    .log
                    .push(format!("unparsable JAVA REVOKED line: {text}")),
            }
        } else if let Some(rest) = text.strip_prefix("JAVA RECORD ") {
            let token = rest.split_whitespace().next().unwrap_or_default();
            let mut fields = token.splitn(3, ':');
            let (Some(record_topic), Some(partition), Some(offset)) =
                (fields.next(), fields.next(), fields.next())
            else {
                self.log
                    .push(format!("unparsable JAVA RECORD line: {text}"));
                return;
            };
            if record_topic != self.topic {
                self.log
                    .push(format!("JAVA RECORD for unexpected topic: {text}"));
                return;
            }
            match (partition.parse::<i32>(), offset.parse::<i64>()) {
                (Ok(partition), Ok(offset)) => self.records.push((partition, offset)),
                _ => self
                    .log
                    .push(format!("unparsable JAVA RECORD offsets: {text}")),
            }
        }
    }

    /// Parse every line already queued in the channel (non-blocking).
    fn drain(&mut self) {
        while let Ok(line) = self.rx.try_recv() {
            self.process_line(line.stream, line.text);
        }
    }

    /// Wait (bounded) until `predicate` holds for the Java consumer state,
    /// draining output as it arrives. Returns `false` on timeout.
    async fn wait_until<F>(&mut self, timeout: Duration, mut predicate: F) -> bool
    where
        F: FnMut(&Self) -> bool,
    {
        let deadline = Instant::now() + timeout;
        loop {
            self.drain();
            if predicate(self) {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let wait = (deadline - now).min(Duration::from_millis(50));
            match tokio::time::timeout(wait, self.rx.recv()).await {
                Ok(Some(line)) => self.process_line(line.stream, line.text),
                Ok(None) => tokio::time::sleep(Duration::from_millis(20)).await,
                Err(_) => {}
            }
        }
    }

    fn assigned_set(&self) -> Option<BTreeSet<i32>> {
        self.assigned
            .as_ref()
            .map(|parts| parts.iter().copied().collect())
    }

    fn consumed_set(&self) -> BTreeSet<(i32, i64)> {
        self.records.iter().copied().collect()
    }

    /// Wait (bounded) for the Java consumer to exit on its own, draining its
    /// output. Returns `None` if it is still running at the deadline.
    async fn wait_exit(&mut self, timeout: Duration) -> Option<std::process::ExitStatus> {
        let deadline = Instant::now() + timeout;
        loop {
            self.drain();
            match self.child.try_wait() {
                Ok(Some(status)) => {
                    // Let the reader tasks drain whatever is still in the pipes.
                    if let Some(handle) = self.stdout_task.take() {
                        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
                    }
                    if let Some(handle) = self.stderr_task.take() {
                        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
                    }
                    self.drain();
                    return Some(status);
                }
                Ok(None) => {}
                Err(error) => {
                    self.log.push(format!("try_wait failed: {error}"));
                    return None;
                }
            }
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            let wait = (deadline - now).min(Duration::from_millis(50));
            match tokio::time::timeout(wait, self.rx.recv()).await {
                Ok(Some(line)) => self.process_line(line.stream, line.text),
                Ok(None) => tokio::time::sleep(Duration::from_millis(20)).await,
                Err(_) => {}
            }
        }
    }

    /// Kill (if still alive) and reap the JVM, then collect any remaining
    /// output. Safe to call after `wait_exit` already reaped the child.
    async fn shutdown(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.start_kill();
            let _ = self.child.wait().await;
        }
        if let Some(handle) = self.stdout_task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
        }
        if let Some(handle) = self.stderr_task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
        }
        self.drain();
    }

    fn diagnostics(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "  java assigned={:?} revoked={:?}\n  java records={:?}\n",
            self.assigned, self.revoked, self.records
        ));
        out.push_str("  java log:\n");
        for line in &self.log {
            out.push_str("    ");
            out.push_str(line);
            out.push('\n');
        }
        out
    }
}

impl Drop for JavaProc {
    fn drop(&mut self) {
        // Never leave a JVM behind if an assertion panics before shutdown().
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.start_kill();
        }
    }
}

// ============================================================================
// Rust consumer helpers
// ============================================================================

fn interop_consumer_config(group: &str) -> ConsumerConfig {
    ConsumerConfig::new()
        .with_group_id(group)
        .with_earliest()
        .with_assignment_strategy(PartitionAssignmentStrategy::Sticky)
        .with_auto_commit(true)
        .with_auto_commit_interval(Duration::from_millis(500))
        .with_min_bytes(0)
        .with_max_bytes(1024 * 1024)
        .with_max_wait(Duration::from_millis(500))
        .with_heartbeat_interval(Duration::from_millis(500))
        .with_session_timeout(Duration::from_secs(10))
        .with_rebalance_timeout(Duration::from_secs(15))
        .with_max_poll_interval(Duration::from_secs(60))
        .with_retries(3)
        .with_retry_backoff(Duration::from_millis(100))
}

async fn rust_assignment(consumer: &Consumer, topic: &str) -> BTreeSet<i32> {
    let assignment = consumer
        .group()
        .assignment()
        .await
        .unwrap_or_else(|e| panic!("failed to query Rust consumer assignment: {e}"));
    assignment
        .get(topic)
        .map(|partitions| partitions.iter().copied().collect())
        .unwrap_or_default()
}

async fn poll_rust(
    consumer: &mut Consumer,
    records: &mut Vec<(i32, i64)>,
    errors: &mut Vec<String>,
    timeout: Duration,
) {
    match consumer.poll_timeout(timeout).await {
        Ok(batch) => {
            for record in batch {
                records.push((record.partition, record.offset));
            }
        }
        Err(error) => errors.push(error.to_string()),
    }
}

/// Produce `count` keyed records (`key-0..`, `val-0..`) and return the
/// `(partition, offset)` set assigned by the broker. With two partitions the
/// Kafka murmur2 hash maps the 8 keys 4/4, so both partitions get data.
async fn produce_keyed(client: &Client, topic: &str, count: usize) -> BTreeSet<(i32, i64)> {
    let producer = client
        .producer(
            ProducerConfig::new()
                .with_timeout(15_000)
                .with_retries(10)
                .with_linger(1),
        )
        .await
        .expect("failed to create producer");
    let mut expected = BTreeSet::new();
    for i in 0..count {
        let record = ProducerRecord::new(topic, bytes::Bytes::from(format!("val-{i}")))
            .with_key(bytes::Bytes::from(format!("key-{i}")));
        let meta = producer
            .send(record)
            .await
            .unwrap_or_else(|e| panic!("failed to produce record {i} to '{topic}': {e}"));
        assert_eq!(meta.topic, topic);
        assert!(
            meta.offset >= 0,
            "record {i} was acknowledged with negative offset {}",
            meta.offset
        );
        expected.insert((meta.partition, meta.offset));
    }
    producer.flush().await.expect("flush producer");
    println!("  produced {count} keyed records: {expected:?}");
    expected
}

// ============================================================================
// Mixed-group state machine
// ============================================================================

struct MixedRun {
    rust_records: Vec<(i32, i64)>,
    rust_errors: Vec<String>,
    /// `(rust partitions, java partitions)` once both members hold a non-empty,
    /// disjoint, full cover of the topic; captured once and stable afterwards.
    mixed: Option<(BTreeSet<i32>, BTreeSet<i32>)>,
}

impl MixedRun {
    fn new() -> Self {
        Self {
            rust_records: Vec::new(),
            rust_errors: Vec::new(),
            mixed: None,
        }
    }
}

/// Observe both members' current partition sets, returning them only when the
/// mixed-group assignment is valid: both non-empty, disjoint, and together
/// covering all partitions.
async fn observe_mixed_assignment(
    consumer: &Consumer,
    java: &mut JavaProc,
    topic: &str,
) -> Option<(BTreeSet<i32>, BTreeSet<i32>)> {
    java.drain();
    let rust = rust_assignment(consumer, topic).await;
    let java_assigned = java.assigned_set()?;
    if rust.is_empty() || java_assigned.is_empty() {
        return None;
    }
    if !rust.is_disjoint(&java_assigned) {
        return None;
    }
    let union: BTreeSet<i32> = rust.union(&java_assigned).copied().collect();
    (union == full_partition_set()).then_some((rust, java_assigned))
}

/// Drive both consumers until:
///   1. the mixed assignment has been observed (see
///      [`observe_mixed_assignment`]), and
///   2. the union of `(partition, offset)` delivered to Rust and Java equals
///      `expected`, with no duplicate delivery on either side.
///
/// With `expected` empty this simply waits for the mixed assignment to settle;
/// with `expected` non-empty it waits for the records. Polls Rust with a short
/// timeout and drains Java output on every iteration, so progress is event
/// driven rather than a fixed sleep.
async fn drive_until(
    consumer: &mut Consumer,
    java: &mut JavaProc,
    topic: &str,
    expected: &BTreeSet<(i32, i64)>,
    mut run: MixedRun,
    timeout: Duration,
) -> MixedRun {
    let started = Instant::now();
    loop {
        poll_rust(
            consumer,
            &mut run.rust_records,
            &mut run.rust_errors,
            Duration::from_millis(100),
        )
        .await;
        java.drain();

        if run.mixed.is_none() {
            run.mixed = observe_mixed_assignment(consumer, java, topic).await;
        }

        let rust_set: BTreeSet<(i32, i64)> = run.rust_records.iter().copied().collect();
        let java_set = java.consumed_set();
        let union: BTreeSet<(i32, i64)> = rust_set.union(&java_set).copied().collect();
        let complete = run.mixed.is_some()
            && &union == expected
            && rust_set.len() == run.rust_records.len()
            && java_set.len() == java.records.len()
            && rust_set.is_disjoint(&java_set);
        if complete {
            return run;
        }

        if started.elapsed() >= timeout {
            panic!(
                "mixed-group condition not reached within {timeout:?}\n\
                 expected={expected:?}\n\
                 rust_records={:?}\n\
                 java_records={:?}\n\
                 rust_errors={:?}\n\
                 mixed={:?}\n{}",
                run.rust_records,
                java.records,
                run.rust_errors,
                run.mixed,
                java.diagnostics()
            );
        }
    }
}

/// Continue polling both members for `window` to catch any late duplicate or
/// re-delivery (for example in-flight fetches racing a rebalance).
async fn grace_window(
    consumer: &mut Consumer,
    java: &mut JavaProc,
    run: &mut MixedRun,
    window: Duration,
) {
    let end = Instant::now() + window;
    while Instant::now() < end {
        poll_rust(
            consumer,
            &mut run.rust_records,
            &mut run.rust_errors,
            Duration::from_millis(100),
        )
        .await;
        java.drain();
    }
}

fn assert_delivery(
    label: &str,
    expected: &BTreeSet<(i32, i64)>,
    rust: &[(i32, i64)],
    java: &[(i32, i64)],
) {
    let rust_set: BTreeSet<(i32, i64)> = rust.iter().copied().collect();
    let java_set: BTreeSet<(i32, i64)> = java.iter().copied().collect();
    assert_eq!(
        rust_set.len(),
        rust.len(),
        "{label}: Rust re-delivered a record (records={rust:?})"
    );
    assert_eq!(
        java_set.len(),
        java.len(),
        "{label}: Java re-delivered a record (records={java:?})"
    );
    assert!(
        rust_set.is_disjoint(&java_set),
        "{label}: both members consumed the same record(s): {:?}",
        rust_set.intersection(&java_set).collect::<Vec<_>>()
    );
    let union: BTreeSet<(i32, i64)> = rust_set.union(&java_set).copied().collect();
    assert_eq!(
        &union,
        expected,
        "{label}: consumed set differs from produced set; missing={:?}, unexpected={:?}",
        expected.difference(&union).collect::<Vec<_>>(),
        union.difference(expected).collect::<Vec<_>>()
    );
}

// ============================================================================
// Cleanup: stop the JVM, close the consumer, delete the group and topic
// ============================================================================

/// Stop the JVM (kill + reap if it is still alive, even after a graceful
/// stop-file exit attempt), delete the unique topic and group. Best effort with
/// retries and diagnostic prints so a cleanup hiccup never hides the test
/// result; the unique names keep leftovers from colliding with later runs.
async fn cleanup(client: &Client, topic: &str, group: &str, java: &mut JavaProc) {
    java.shutdown().await;

    let admin = client.admin();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match admin.delete_topic(topic).await {
            Ok(result) if result.is_success() => {
                println!("  cleanup: topic '{topic}' deleted");
                break;
            }
            Ok(result) if result.error_code == KafkaErrorCode::UNKNOWN_TOPIC_OR_PARTITION => {
                println!("  cleanup: topic '{topic}' already gone");
                break;
            }
            Ok(result) if Instant::now() < deadline => {
                eprintln!(
                    "  cleanup: delete_topic({topic}) returned {} ({:?}); retrying",
                    result.error_code, result.error_message
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Ok(result) => {
                eprintln!(
                    "  cleanup: failed to delete topic '{topic}': {} ({:?})",
                    result.error_code, result.error_message
                );
                break;
            }
            Err(error) if Instant::now() < deadline => {
                eprintln!("  cleanup: delete_topic({topic}) request failed: {error}; retrying");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(error) => {
                eprintln!("  cleanup: failed to delete topic '{topic}': {error}");
                break;
            }
        }
    }

    // Both members leave the group gracefully; the coordinator may take a
    // moment to mark the group empty before DeleteGroups accepts it.
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match admin.delete_group(group).await {
            Ok(()) => {
                println!("  cleanup: group '{group}' deleted");
                break;
            }
            Err(error) if Instant::now() < deadline => {
                eprintln!("  cleanup: delete_group({group}) failed: {error}; retrying");
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Err(error) => {
                eprintln!("  cleanup: failed to delete group '{group}': {error}");
                break;
            }
        }
    }
}

// ============================================================================
// Scenario A — Java joins first (Java leader), Rust follows
// ============================================================================

#[tokio::test]
async fn java_first_mixed_group_assigns_and_consumes_exactly_once() {
    run_with_timeout(async {
        let Some(toolchain) = java_toolchain() else {
            return;
        };
        compose::ensure(&compose::clusters::SINGLE_NODE).await;
        let client = build_test_client().await;

        let temp = TempDir::new("kafka-interop-java-first");
        let classes = compile_fixture(&toolchain, &temp).await;

        let topic = unique("tc-java-interop-java-first");
        let group = unique("cg-java-interop-java-first");
        common::create_topic(&client, &topic, PARTITION_COUNT).await;

        // The 8 keyed records exist before Java joins. Java is the sole member
        // at first, so with `auto.offset.reset=earliest` it delivers them and
        // commits the delivered offsets; when Rust joins, the eager rebalance
        // hands one partition to Rust starting at those committed offsets.
        let expected = produce_keyed(&client, &topic, RECORD_COUNT).await;
        assert_eq!(expected.len(), RECORD_COUNT);
        let partitions_with_data: BTreeSet<i32> =
            expected.iter().map(|(partition, _)| *partition).collect();
        assert_eq!(
            partitions_with_data,
            full_partition_set(),
            "expected keyed records on both partitions"
        );

        let stop_file = temp.path().join("stop-java-first");
        let mut java = JavaProc::spawn(
            &toolchain,
            &classes,
            &bootstrap_string(),
            &topic,
            &group,
            45,
            &stop_file,
        )
        .await;

        // Java joins first: wait until it holds both partitions as sole member.
        let assigned = java
            .wait_until(Duration::from_secs(20), |proc| {
                proc.assigned_set().is_some_and(|set| set == full_partition_set())
            })
            .await;
        assert!(
            assigned,
            "Java did not receive both partitions as the sole group member\n{}",
            java.diagnostics()
        );
        println!("  Java holds both partitions; joining with the Rust consumer");

        // Rust joins as follower; `subscribe` returns once its (post-rebalance)
        // assignment and offset initialization are complete.
        let mut consumer = client
            .consumer(interop_consumer_config(&group))
            .expect("failed to create Rust consumer");
        tokio::time::timeout(
            Duration::from_secs(25),
            consumer.subscribe(vec![topic.clone()]),
        )
        .await
        .expect("Rust subscribe must not hang while joining the Java-led group")
        .expect("Rust subscribe failed");

        // Wait for the mixed assignment + all 8 records, then listen for a
        // little longer to catch any duplicate re-delivery.
        let mut run = drive_until(
            &mut consumer,
            &mut java,
            &topic,
            &expected,
            MixedRun::new(),
            Duration::from_secs(25),
        )
        .await;
        assert!(
            run.rust_errors.is_empty(),
            "Rust poll reported errors during the mixed-group run: {:?}\n{}",
            run.rust_errors,
            java.diagnostics()
        );
        let (rust_assigned, java_assigned) = run
            .mixed
            .clone()
            .expect("mixed assignment must have been observed");
        println!(
            "  mixed assignment: rust={rust_assigned:?} java={java_assigned:?}; rust records={} java records={}",
            run.rust_records.len(),
            java.records.len()
        );

        grace_window(&mut consumer, &mut java, &mut run, Duration::from_millis(1200)).await;
        let mixed_before_stop = observe_mixed_assignment(&consumer, &mut java, &topic).await;
        assert_eq!(
            mixed_before_stop,
            Some((rust_assigned.clone(), java_assigned.clone())),
            "mixed assignment changed before the Java member stopped\n{}",
            java.diagnostics()
        );

        // Ask Java to leave gracefully; it commits/leaves inside close().
        std::fs::write(&stop_file, b"stop\n").expect("write stop file");
        let java_exit = java.wait_exit(Duration::from_secs(10)).await;
        let java_exit_ok = java_exit.as_ref().is_some_and(|status| status.success());
        let java_exit_desc = java_exit.as_ref().map(|status| status.to_string());

        // After Java leaves, the Rust member must take over BOTH partitions and
        // must not re-deliver records that Java already delivered + committed.
        let takeover_deadline = Instant::now() + Duration::from_secs(12);
        let mut rust_final_assignment = rust_assignment(&consumer, &topic).await;
        while rust_final_assignment != full_partition_set() {
            poll_rust(
                &mut consumer,
                &mut run.rust_records,
                &mut run.rust_errors,
                Duration::from_millis(100),
            )
            .await;
            java.drain();
            rust_final_assignment = rust_assignment(&consumer, &topic).await;
            if Instant::now() >= takeover_deadline {
                break;
            }
        }
        // Catch any duplicate re-delivery after the takeover.
        grace_window(&mut consumer, &mut java, &mut run, Duration::from_millis(1200)).await;

        let final_rust = run.rust_records.clone();
        let final_java = java.records.clone();
        let final_rust_errors = run.rust_errors.clone();
        let java_diag = java.diagnostics();

        if let Err(error) = consumer.close().await {
            eprintln!("  cleanup: Rust consumer.close() failed: {error}");
        }
        cleanup(&client, &topic, &group, &mut java).await;
        // Include warnings emitted during the graceful shutdown/revoke commit.
        let java_warnings = java.warnings.clone();

        // --- assertions (after cleanup so resources are released either way) ---
        let label = "java-first";
        assert!(
            java_exit_ok,
            "{label}: Java consumer did not exit cleanly (status={java_exit_desc:?})\n{java_diag}"
        );
        assert!(
            final_rust_errors.is_empty(),
            "{label}: Rust poll reported errors: {final_rust_errors:?}\n{java_diag}"
        );
        assert!(
            java_warnings.is_empty(),
            "{label}: Java consumer reported warnings/errors (for example a failed handoff commit): {java_warnings:?}\n{java_diag}"
        );
        assert_eq!(
            rust_assigned.len(),
            1,
            "{label}: Rust must hold exactly one partition while mixed"
        );
        assert_eq!(
            java_assigned.len(),
            1,
            "{label}: Java must hold exactly one partition while mixed"
        );
        assert_eq!(
            rust_final_assignment,
            full_partition_set(),
            "{label}: Rust must take over all partitions after Java leaves\n{java_diag}"
        );
        assert_delivery(label, &expected, &final_rust, &final_java);
        println!(
            "  PASS {label}: rust={:?} java={:?} (mixed rust={rust_assigned:?} java={java_assigned:?}, takeover rust={rust_final_assignment:?})",
            final_rust, final_java
        );
    })
    .await;
}

// ============================================================================
// Scenario B — Rust joins first (Rust leader), Java follows
// ============================================================================

#[tokio::test]
async fn rust_first_mixed_group_assigns_and_consumes_exactly_once() {
    run_with_timeout(async {
        let Some(toolchain) = java_toolchain() else {
            return;
        };
        compose::ensure(&compose::clusters::SINGLE_NODE).await;
        let client = build_test_client().await;

        let temp = TempDir::new("kafka-interop-rust-first");
        let classes = compile_fixture(&toolchain, &temp).await;

        let topic = unique("tc-java-interop-rust-first");
        let group = unique("cg-java-interop-rust-first");
        common::create_topic(&client, &topic, PARTITION_COUNT).await;

        // Rust joins first as the sole member -> leader with both partitions.
        let mut consumer = client
            .consumer(interop_consumer_config(&group))
            .expect("failed to create Rust consumer");
        tokio::time::timeout(
            Duration::from_secs(25),
            consumer.subscribe(vec![topic.clone()]),
        )
        .await
        .expect("Rust subscribe must not hang")
        .expect("Rust subscribe failed");
        let initial_assignment = rust_assignment(&consumer, &topic).await;
        assert_eq!(
            initial_assignment,
            full_partition_set(),
            "Rust must hold both partitions as the sole group member"
        );

        let stop_file = temp.path().join("stop-rust-first");
        let mut java = JavaProc::spawn(
            &toolchain,
            &classes,
            &bootstrap_string(),
            &topic,
            &group,
            45,
            &stop_file,
        )
        .await;

        // Wait until the rebalance triggered by Java's join has settled: Rust
        // (leader) computed the assignment, Java (follower) decoded it, both
        // hold one disjoint partition.
        let mut run = drive_until(
            &mut consumer,
            &mut java,
            &topic,
            &BTreeSet::new(),
            MixedRun::new(),
            Duration::from_secs(25),
        )
        .await;
        assert!(
            run.rust_errors.is_empty(),
            "Rust poll reported errors while rebalancing with Java: {:?}\n{}",
            run.rust_errors,
            java.diagnostics()
        );
        let (rust_assigned, java_assigned) = run
            .mixed
            .clone()
            .expect("mixed assignment must have been observed");
        println!(
            "  mixed assignment: rust={rust_assigned:?} java={java_assigned:?}; producing {RECORD_COUNT} records now"
        );

        // Produce only after both members hold their final partitions, so both
        // consume concurrently from `earliest` with no prior records/offsets.
        let expected = produce_keyed(&client, &topic, RECORD_COUNT).await;
        assert_eq!(expected.len(), RECORD_COUNT);
        let partitions_with_data: BTreeSet<i32> =
            expected.iter().map(|(partition, _)| *partition).collect();
        assert_eq!(
            partitions_with_data,
            full_partition_set(),
            "expected keyed records on both partitions"
        );

        run = drive_until(
            &mut consumer,
            &mut java,
            &topic,
            &expected,
            run,
            Duration::from_secs(20),
        )
        .await;
        assert!(
            run.rust_errors.is_empty(),
            "Rust poll reported errors while consuming: {:?}\n{}",
            run.rust_errors,
            java.diagnostics()
        );
        println!(
            "  consumed: rust={} java={} records",
            run.rust_records.len(),
            java.records.len()
        );
        // Both implementations must actually have fetched and decoded records
        // from the partition the Rust leader assigned to them.
        assert!(
            !run.rust_records.is_empty(),
            "Rust leader consumed no records; expected its partition's 4\n{}",
            java.diagnostics()
        );
        assert!(
            !java.records.is_empty(),
            "Java follower consumed no records; expected its partition's 4\n{}",
            java.diagnostics()
        );

        // Listen for duplicate re-delivery in the mixed state.
        grace_window(&mut consumer, &mut java, &mut run, Duration::from_millis(1200)).await;

        // Stop Java gracefully; then Rust takes over both partitions and must
        // not re-deliver anything either member already committed.
        std::fs::write(&stop_file, b"stop\n").expect("write stop file");
        let java_exit = java.wait_exit(Duration::from_secs(10)).await;
        let java_exit_ok = java_exit.as_ref().is_some_and(|status| status.success());
        let java_exit_desc = java_exit.as_ref().map(|status| status.to_string());

        let takeover_deadline = Instant::now() + Duration::from_secs(12);
        let mut rust_final_assignment = rust_assignment(&consumer, &topic).await;
        while rust_final_assignment != full_partition_set() {
            poll_rust(
                &mut consumer,
                &mut run.rust_records,
                &mut run.rust_errors,
                Duration::from_millis(100),
            )
            .await;
            java.drain();
            rust_final_assignment = rust_assignment(&consumer, &topic).await;
            if Instant::now() >= takeover_deadline {
                break;
            }
        }
        grace_window(&mut consumer, &mut java, &mut run, Duration::from_millis(1200)).await;

        let final_rust = run.rust_records.clone();
        let final_java = java.records.clone();
        let final_rust_errors = run.rust_errors.clone();
        let java_diag = java.diagnostics();

        if let Err(error) = consumer.close().await {
            eprintln!("  cleanup: Rust consumer.close() failed: {error}");
        }
        cleanup(&client, &topic, &group, &mut java).await;
        // Include warnings emitted during the graceful shutdown/revoke commit.
        let java_warnings = java.warnings.clone();

        // --- assertions (after cleanup so resources are released either way) ---
        let label = "rust-first";
        assert!(
            java_exit_ok,
            "{label}: Java consumer did not exit cleanly (status={java_exit_desc:?})\n{java_diag}"
        );
        assert!(
            final_rust_errors.is_empty(),
            "{label}: Rust poll reported errors: {final_rust_errors:?}\n{java_diag}"
        );
        assert!(
            java_warnings.is_empty(),
            "{label}: Java consumer reported warnings/errors (for example a failed handoff commit): {java_warnings:?}\n{java_diag}"
        );
        assert_eq!(
            rust_assigned.len(),
            1,
            "{label}: Rust must hold exactly one partition while mixed"
        );
        assert_eq!(
            java_assigned.len(),
            1,
            "{label}: Java must hold exactly one partition while mixed"
        );
        assert_eq!(
            rust_final_assignment,
            full_partition_set(),
            "{label}: Rust must take over all partitions after Java leaves\n{java_diag}"
        );
        assert!(
            !final_rust.is_empty() && !final_java.is_empty(),
            "{label}: both members must consume in this scenario (rust={final_rust:?}, java={final_java:?})\n{java_diag}"
        );
        assert_delivery(label, &expected, &final_rust, &final_java);
        println!(
            "  PASS {label}: rust={:?} java={:?} (mixed rust={rust_assigned:?} java={java_assigned:?}, takeover rust={rust_final_assignment:?})",
            final_rust, final_java
        );
    })
    .await;
}
