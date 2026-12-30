//! The metrics server as it runs under the binary's starter, reached on the
//! metrics socket as a scraper reaches it.

use std::collections::BTreeSet;
use std::io::{Read as _, Write as _};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustix::process::{Pid, Signal, kill_process};
use sha2::{Digest as _, Sha256};
use strum::VariantArray;
use taipe_core::clock::{Clock as _, SystemClock};
use taipe_metrics::ResponseDecoder;
use taipe_server::Process;
use tempfile::TempDir;

mod support;

use support::{BIN, Server, WITHIN};

const GET: &[u8] = b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n";

fn socket(dir: &Path) -> PathBuf {
    dir.join("metrics.sock")
}

fn data(dir: &TempDir) {
    std::fs::create_dir(dir.path().join("data")).unwrap();
}

/// Starts a server with a metrics socket under `dir`, configured with
/// `extra` besides, once the starter has bound the socket: it reports
/// `starting` after it took every listener.
fn started(dir: &Path, extra: &str) -> Server {
    let server = Server::start_with_metrics(dir, extra);
    server.reported("starting", 1);
    server
}

/// The most a test reads of an answer, far past any the metrics server
/// makes.
const MOST: usize = 16 << 20;

/// Reads all `stream` is sent until the server ends the connection.
fn read_to_end(stream: &mut UnixStream) -> String {
    read_answer(stream).unwrap()
}

/// Reads all `stream` is sent until the server ends the connection, failing
/// if a read waits past [`WITHIN`] or the answer runs past [`MOST`] bytes.
fn read_answer(stream: &mut UnixStream) -> std::io::Result<String> {
    stream.set_read_timeout(Some(WITHIN))?;
    let mut answer = String::new();
    (&*stream)
        .take(u64::try_from(MOST).unwrap() + 1)
        .read_to_string(&mut answer)?;
    if answer.len() > MOST {
        return Err(std::io::Error::other(format!(
            "an answer past {MOST} bytes"
        )));
    }
    Ok(answer)
}

/// Scrapes the metrics socket under `dir` and returns the decoded body of the
/// answer, which must be a 200.
fn scrape(dir: &Path) -> String {
    let mut stream = UnixStream::connect(socket(dir)).unwrap();
    stream.write_all(GET).unwrap();
    let answer = read_to_end(&mut stream);
    let decoded = ResponseDecoder::decode_all(answer.as_bytes(), MOST).unwrap();
    assert_eq!(decoded.status, 200);
    String::from_utf8(decoded.body).unwrap()
}

/// Scrapes the metrics socket under `dir` as [`scrape`] does, and returns
/// the decoded body, or `None` if the connection failed or the answer is not
/// a complete 200, as when the metrics server was killed during the scrape.
fn tried_scrape(dir: &Path) -> Option<String> {
    let mut stream = UnixStream::connect(socket(dir)).ok()?;
    stream.write_all(GET).ok()?;
    let answer = read_answer(&mut stream).ok()?;
    let decoded = ResponseDecoder::decode_all(answer.as_bytes(), MOST).ok()?;
    (decoded.status == 200)
        .then(|| String::from_utf8(decoded.body).ok())
        .flatten()
}

fn has(body: &str, line: &str) -> bool {
    body.lines().any(|sample| sample == line)
}

fn expected_server_memory_max(configured: u64) -> u64 {
    let own = std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|text| {
            text.lines()
                .find_map(|line| line.strip_prefix("0::"))
                .map(|rel| Path::new("/sys/fs/cgroup").join(rel.trim_start_matches('/')))
        })
        .and_then(|dir| std::fs::read_to_string(dir.join("memory.max")).ok())
        .and_then(|text| text.trim().parse::<u64>().ok());
    own.map_or(configured, |cap| configured.min(cap))
}

/// Waits until processes spawned as `role` reported themselves sandboxed
/// `count` times.
fn sandboxed(server: &Server, role: &str, count: usize) {
    support::wait_for(
        || {
            server
                .lines
                .lock()
                .unwrap()
                .iter()
                .filter(|line| line["role"] == role && line["fields"]["message"] == "sandboxed")
                .count()
                >= count
        },
        "sandboxed processes",
    );
}

fn stop_and_wait(server: Server) -> Vec<serde_json::Value> {
    let starter = i32::try_from(server.starter.id()).unwrap();
    kill_process(Pid::from_raw(starter).unwrap(), Signal::TERM).unwrap();
    let lines = Arc::clone(&server.lines);
    assert!(server.wait().success());
    lines.lock().unwrap().clone()
}

#[test]
fn a_scrape_returns_the_starters_metrics_and_the_build() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    let server = started(
        dir.path(),
        "[starter]\nbuild_label = \"r1 \\\"rc\\\"\\\\x\"\n",
    );
    let body = scrape(dir.path());
    let digest = hex::encode(Sha256::digest(std::fs::read(BIN).unwrap()));
    assert!(
        has(
            &body,
            &format!(
                "taipe_build_info{{sha256=\"{digest}\",version=\"{}\",label=\"r1 \\\"rc\\\"\\\\x\"}} 1",
                taipe_core::VERSION
            )
        ),
        "{body}"
    );
    for line in [
        "taipe_starter_process_starts_total{process=\"indexer\"} 1",
        "taipe_starter_process_running{process=\"metrics\"} 1",
        "taipe_starter_process_starts_total{process=\"backup\"} 0",
    ] {
        assert!(has(&body, line), "{line} in {body}");
    }
    assert!(
        body.lines()
            .any(|line| line.starts_with("# TYPE taipe_starter_chaos_injections_total counter")),
        "{body}"
    );
    let lines = stop_and_wait(server);
    assert!(!socket(dir.path()).exists());
    assert!(
        lines
            .iter()
            .any(|line| line["fields"]["message"] == "asked to stop"
                && line["fields"]["role"] == "metrics")
    );
}

#[test]
fn without_a_metrics_socket_no_metrics_server_runs() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    let server = Server::start(dir.path(), "");
    let starting = server.reported("starting", 1);
    assert_eq!(starting[0]["fields"]["metrics"], false);
    let spawned = server.reported("spawned", 11);
    let lines = stop_and_wait(server);
    let roles: BTreeSet<&str> = lines
        .iter()
        .filter(|line| line["fields"]["message"] == "spawned")
        .map(|line| line["fields"]["role"].as_str().unwrap())
        .collect();
    assert_eq!(roles.len(), spawned.len(), "{roles:?}");
    assert!(!roles.contains("metrics"), "{roles:?}");
    assert!(!socket(dir.path()).exists());
}

#[test]
fn the_metrics_server_is_restarted_alone_after_a_kill_and_serves_again() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    let server = started(dir.path(), "");
    scrape(dir.path());
    let indexer = server.pid_of("indexer");
    let killed = server.pid_of("metrics");
    kill_process(Pid::from_raw(killed).unwrap(), Signal::KILL).unwrap();
    sandboxed(&server, "metrics", 2);
    assert_ne!(server.pid_of("metrics"), killed);
    let body = scrape(dir.path());
    for line in [
        "taipe_starter_process_starts_total{process=\"metrics\"} 2",
        "taipe_starter_process_exits_failed_total{process=\"metrics\",reason=\"signal\"} 1",
        "taipe_starter_process_running{process=\"metrics\"} 1",
        "taipe_starter_process_starts_total{process=\"indexer\"} 1",
    ] {
        assert!(has(&body, line), "{line} in {body}");
    }
    assert_eq!(server.pid_of("indexer"), indexer);
    let restarting = server.reported("restarting", 1);
    assert_eq!(restarting[0]["fields"]["group"], "metrics");
}

#[test]
fn a_stalled_client_is_dropped_and_does_not_stop_the_next() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    let _server = started(dir.path(), "");
    let mut stalled = UnixStream::connect(socket(dir.path())).unwrap();
    stalled.write_all(b"GET /metr").unwrap();
    let body = scrape(dir.path());
    assert!(body.contains("taipe_build_info"), "{body}");
    stalled.set_nonblocking(true).unwrap();
    let still_open = stalled.read(&mut [0]).unwrap_err();
    assert_eq!(still_open.kind(), std::io::ErrorKind::WouldBlock);
    stalled.set_nonblocking(false).unwrap();
    assert_eq!(read_to_end(&mut stalled), "");
}

#[test]
fn chaos_kills_the_metrics_server_by_its_weight() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    let server = started(
        dir.path(),
        "[chaos]\nmode = \"on\"\ninterval = \"200ms\"\nsettle = \"1s\"\nseed = 7\n\
         [chaos.kill]\nmetrics = 1\n",
    );
    let injected = server.reported("injecting a fault", 1);
    assert_eq!(injected[0]["fields"]["role"], "metrics");
    assert_eq!(injected[0]["fields"]["fault"], "kill");
    sandboxed(&server, "metrics", 2);
    let counted = |body: &str| {
        body.lines().any(|line| {
            line.starts_with(
                "taipe_starter_chaos_injections_total{process=\"metrics\",fault=\"kill\"}",
            ) && !line.ends_with(" 0")
        })
    };
    support::wait_for(
        || tried_scrape(dir.path()).is_some_and(|body| counted(&body)),
        "a scrape that counts the kills chaos injected into the metrics server",
    );
}

#[test]
fn chaos_accepts_a_weight_under_each_fault_for_the_metrics_server() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    let server = started(
        dir.path(),
        "[chaos]\nmode = \"leashed\"\ninterval = \"50ms\"\nsettle = \"0s\"\nseed = 7\n\
         [chaos.kill]\nmetrics = 1\n[chaos.stop]\nmetrics = 1\n\
         [chaos.slow]\nmetrics = 1\n[chaos.squeeze]\nmetrics = 1\n",
    );
    let drawn = server.reported("would inject a fault", 1);
    assert_eq!(drawn[0]["fields"]["role"], "metrics");
}

#[test]
fn the_metrics_server_holds_no_page_descriptor_once_narrowed() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    let server = started(dir.path(), "");
    sandboxed(&server, "metrics", 1);
    let fds = format!("/proc/{}/fd", server.pid_of("metrics"));
    let pages: Vec<PathBuf> = std::fs::read_dir(&fds)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            std::fs::read_link(path)
                .is_ok_and(|target| target.to_string_lossy().starts_with("/memfd:taipe-table"))
        })
        .collect();
    assert!(pages.is_empty(), "{pages:?}");
    let body = scrape(dir.path());
    assert!(
        has(
            &body,
            "taipe_starter_process_running{process=\"indexer\"} 1"
        ),
        "{body}"
    );
}

#[test]
fn the_metrics_server_is_handed_the_socket_and_every_other_page_read_only() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    let server = started(dir.path(), "");
    sandboxed(&server, "metrics", 1);
    let environ = std::fs::read(format!("/proc/{}/environ", server.pid_of("metrics"))).unwrap();
    let fds = environ
        .split(|&byte| byte == 0)
        .map(|var| String::from_utf8_lossy(var).into_owned())
        .find_map(|var| var.strip_prefix("TAIPE_FDS=").map(str::to_owned))
        .unwrap();
    let handed: BTreeSet<&str> = fds
        .split(',')
        .map(|named| named.split_once(':').unwrap().0)
        .collect();
    let mut expected: BTreeSet<String> = ["control", "config", "metrics", "heartbeat", "listener"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    expected.insert("metrics-starter".to_owned());
    expected.insert("topic-manifest".to_owned());
    for owner in ["starter", "ingest-worker", "indexer", "query-worker"] {
        expected.insert(format!("topic-metrics-{owner}"));
    }
    for process in Process::VARIANTS {
        if !matches!(process, Process::Metrics | Process::Backup | Process::Web) {
            expected.insert(format!("metrics-{}", process.name()));
        }
    }
    let expected: BTreeSet<&str> = expected.iter().map(String::as_str).collect();
    assert_eq!(handed, expected);
    let starter = server.starter.id();
    for (name, number) in fds.split(',').map(|named| named.split_once(':').unwrap()) {
        if name.starts_with("metrics") || name.starts_with("topic-") {
            let info = std::fs::read_to_string(format!("/proc/{starter}/fdinfo/{number}")).unwrap();
            let flags = info
                .lines()
                .find_map(|line| line.strip_prefix("flags:"))
                .unwrap();
            let access = u32::from_str_radix(flags.trim(), 8).unwrap() & 0o3;
            let opened = if name == "metrics" { 0o2 } else { 0o0 };
            assert_eq!(access, opened, "{name}");
        }
    }
}

#[test]
fn a_build_label_of_4096_bytes_is_served_whole() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    let label = "é".repeat(2048);
    let _server = started(
        dir.path(),
        &format!("[starter]\nbuild_label = \"{label}\"\n"),
    );
    let body = scrape(dir.path());
    assert!(
        body.lines()
            .any(|line| line.starts_with("taipe_build_info{")
                && line.contains(&format!("label=\"{label}\"}}"))),
        "{body}"
    );
}

/// Returns the count of the histogram samples `name` of `process` in
/// `body`, or 0 if there is none.
fn observations(body: &str, name: &str, process: &str) -> u64 {
    let prefix = format!("{name}_count{{process=\"{process}\"}} ");
    body.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .map_or(0, |count| count.parse().unwrap())
}

#[compio::test]
async fn a_scrape_shows_what_the_ingest_front_the_ingest_worker_and_the_indexer_did() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    support::register(dir.path());
    let server = started(dir.path(), "[checkpoints]\nevery = \"10ms\"\n");
    let line = support::prompt("u-1", "2026-01-01T00:00:00Z", "needle");
    let mut collector = support::Collector::connect(&server).await;
    collector
        .append(taipe_core::log::Head::empty(0), &line)
        .await;
    collector.finish().await;

    let counted = [
        "taipe_ingest_requests_total{process=\"ingest-front\"} 1".to_owned(),
        "taipe_ingest_appends_total{process=\"ingest-worker\"} 1".to_owned(),
        "taipe_ingest_entries_total{process=\"ingest-worker\"} 1".to_owned(),
        format!(
            "taipe_ingest_line_bytes_total{{process=\"ingest-worker\"}} {}",
            line.len()
        ),
        "taipe_index_entries_total{process=\"indexer\"} 1".to_owned(),
        format!(
            "taipe_index_line_bytes_total{{process=\"indexer\"}} {}",
            line.len()
        ),
        "taipe_index_docs_total{process=\"indexer\"} 1".to_owned(),
    ];
    let checkpoints = "taipe_storage_checkpoint_duration_seconds";
    let deadline = SystemClock.now() + WITHIN;
    let body = loop {
        let body = scrape(dir.path());
        if counted.iter().all(|line| has(&body, line))
            && observations(&body, checkpoints, "ingest-worker") > 0
            && observations(&body, checkpoints, "indexer") > 0
        {
            break body;
        }
        assert!(SystemClock.now() < deadline, "{body}");
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    assert!(
        has(
            &body,
            "taipe_ingest_commit_duration_seconds_count{process=\"ingest-worker\"} 1"
        ),
        "{body}"
    );
    stop_and_wait(server);
}

/// Searches until the indexer has indexed the one doc, so only the last
/// search has a candidate, a doc checked and a hit.
#[compio::test]
async fn a_scrape_shows_what_the_query_front_and_the_query_worker_did() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    support::register(dir.path());
    let server = started(dir.path(), "");
    let issued = support::ran(support::admin(dir.path()).args([
        "identity",
        "issue",
        "agent",
        "--allow",
        "topic=read,search",
    ]));
    support::succeeded(&issued);
    let credential = dir.path().join("agent.json");
    std::fs::write(&credential, &issued.stdout).unwrap();
    let mut collector = support::Collector::connect(&server).await;
    let line = support::prompt("u-1", "2026-01-01T00:00:00Z", "a needle here");
    collector
        .append(taipe_core::log::Head::empty(0), &line)
        .await;
    collector.finish().await;

    let address = server.address("query");
    let mut dial = support::Polling::new(
        taipe::TcpDial {
            server: address.to_string(),
            addresses: vec![address],
            credential: taipe_client::Credential::load(&credential).unwrap(),
            random: Arc::new(taipe_wire::OsRandom),
            clock: std::rc::Rc::new(SystemClock),
        },
        &credential,
    );
    let deadline = SystemClock.now() + WITHIN;
    let mut searches = 0;
    loop {
        searches += 1;
        let (ok, out, err) = support::query_cli(&mut dial, &["search", "needle"]);
        if ok && out.contains("needle") {
            break;
        }
        assert!(SystemClock.now() < deadline, "never found: {out}{err}");
        std::thread::sleep(std::time::Duration::from_millis(100));
    }

    let body = scrape(dir.path());
    for line in [
        format!(
            "taipe_query_requests_total{{process=\"query-front\",method=\"search\"}} {searches}"
        ),
        format!("taipe_query_wait_duration_seconds_count{{process=\"query-front\"}} {searches}"),
        format!(
            "taipe_query_run_duration_seconds_count{{process=\"query-worker\",method=\"search\"}} {searches}"
        ),
        "taipe_query_candidates_total{process=\"query-worker\"} 1".to_owned(),
        "taipe_query_docs_checked_total{process=\"query-worker\"} 1".to_owned(),
        "taipe_query_hits_total{process=\"query-worker\"} 1".to_owned(),
    ] {
        assert!(has(&body, &line), "{line} in {body}");
    }
    let failed: Vec<&str> = body
        .lines()
        .filter(|sample| sample.starts_with("taipe_query_requests_failed_total{"))
        .filter(|sample| !sample.ends_with(" 0"))
        .collect();
    assert!(failed.is_empty(), "{failed:?}");
    stop_and_wait(server);
}

#[test]
fn in_restore_mode_the_metrics_server_runs_with_its_socket() {
    let dir = TempDir::new().unwrap();
    let listening = format!(
        "backup = \"{}\"\nmetrics = \"{}\"\n",
        dir.path().join("backup.sock").display(),
        socket(dir.path()).display()
    );
    let server = Server::start_restoring_listening(
        dir.path(),
        &listening,
        "[starter]\ncgroups = \"off\"\n[resources]\nmemory = 4294967296\n\
         [resources.indexer]\nmemory = 1073741824\n\
         [resources.query-acl]\nmemory = 67108864\n",
    );
    server.reported("starting", 1);
    let body = scrape(dir.path());
    let server_memory_max = format!(
        "taipe_starter_cgroup_memory_max_bytes{{process=\"starter\",cgroup=\"server\"}} {}",
        expected_server_memory_max(4_294_967_296)
    );
    for line in [
        "taipe_starter_process_running{process=\"metrics\"} 1",
        "taipe_starter_process_starts_total{process=\"ingest-front\"} 0",
        "taipe_starter_process_starts_total{process=\"query-acl\"} 0",
        server_memory_max.as_str(),
        "taipe_starter_cgroup_memory_max_bytes{process=\"starter\",cgroup=\"indexer\"} 1073741824",
        "taipe_starter_cgroup_memory_max_bytes{process=\"starter\",cgroup=\"query-acl\"} 67108864",
        "taipe_starter_cgroup_cpu_usage_seconds_total{process=\"starter\",cgroup=\"server\"} 0.000000",
    ] {
        assert!(has(&body, line), "{line} in {body}");
    }
}

#[test]
fn cgroup_metrics_and_status_scrape_work_together() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    let server = started(
        dir.path(),
        "[starter]\ncgroups = \"off\"\n[resources]\nmemory = 4294967296\n\
         [resources.indexer]\nmemory = 1073741824\n",
    );
    let body = scrape(dir.path());
    let server_memory_max = format!(
        "taipe_starter_cgroup_memory_max_bytes{{process=\"starter\",cgroup=\"server\"}} {}",
        expected_server_memory_max(4_294_967_296)
    );
    for line in [
        server_memory_max.as_str(),
        "taipe_starter_cgroup_memory_max_bytes{process=\"starter\",cgroup=\"indexer\"} 1073741824",
        "taipe_starter_cgroup_memory_current_bytes{process=\"starter\",cgroup=\"server\"} 0",
        "taipe_starter_cgroup_memory_peak_bytes{process=\"starter\",cgroup=\"indexer\"} 0",
        "taipe_starter_cgroup_oom_kills_total{process=\"starter\",cgroup=\"server\"} 0",
        "taipe_starter_cgroup_cpu_usage_seconds_total{process=\"starter\",cgroup=\"server\"} 0.000000",
        "taipe_starter_cgroup_cpu_throttled_periods_total{process=\"starter\",cgroup=\"indexer\"} 0",
        "taipe_starter_cgroup_cpu_throttled_seconds_total{process=\"starter\",cgroup=\"indexer\"} 0.000000",
        "taipe_starter_cgroup_memory_pressure_seconds_total{process=\"starter\",cgroup=\"server\",kind=\"some\"} 0.000000",
        "taipe_starter_cgroup_io_pressure_seconds_total{process=\"starter\",cgroup=\"server\",kind=\"full\"} 0.000000",
    ] {
        assert!(has(&body, line), "{line} in {body}");
    }

    let output = std::process::Command::new(BIN)
        .args(["status", "--config"])
        .arg(dir.path().join("server.toml"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "status failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let records: Vec<serde_json::Value> = std::str::from_utf8(&output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let server_record = records
        .iter()
        .find(|record| record["kind"] == "server")
        .unwrap();
    assert_eq!(server_record["processes"], true, "{server_record}");
    let processes: Vec<&str> = records
        .iter()
        .filter(|record| record["kind"] == "process")
        .map(|record| record["name"].as_str().unwrap())
        .collect();
    assert_eq!(processes.len(), Process::VARIANTS.len(), "{processes:?}");

    stop_and_wait(server);
}

#[test]
fn a_process_that_cannot_serve_reads_as_not_serving_beside_those_that_serve() {
    let dir = TempDir::new().unwrap();
    support::write_format(&dir.path().join("data"));
    std::fs::create_dir_all(dir.path().join("data/control/registry/control.db")).unwrap();
    let _server = started(dir.path(), "[starter]\ncgroups = \"off\"\n");
    support::wait_for(
        || {
            tried_scrape(dir.path()).is_some_and(|body| {
                has(
                    &body,
                    "taipe_starter_process_not_serving{process=\"ingest-acl\"} 1",
                ) && has(
                    &body,
                    "taipe_starter_process_not_serving{process=\"indexer\"} 0",
                )
            })
        },
        "the ingest ACL server read as not serving and the indexer as serving",
    );
}

#[test]
fn per_topic_storage_metrics_respect_cap_and_close_memfds_before_narrowing() {
    use taipe_core::index::Timestamp;
    use taipe_core::log::TopicId;
    use taipe_core::registry::{Change, RegistryWrite as _};
    use taipe_sqlite::{SqliteRegistry, Trees};

    let dir = TempDir::new().unwrap();
    let data_dir = dir.path().join("data");
    support::write_format(&data_dir);
    Trees::of(&data_dir).create().unwrap();

    let t1 = TopicId([0x01; 16]);
    let t2 = TopicId([0x02; 16]);
    let t3 = TopicId([0x03; 16]);
    let mut reg = SqliteRegistry::open(&data_dir).unwrap();
    for (id, name) in [(t3, "gamma"), (t1, "alpha \"quoted\"\\x"), (t2, "beta")] {
        reg.apply(
            Change::CreateTopic {
                id,
                name: name.into(),
            },
            Timestamp(1),
        )
        .unwrap();
    }
    drop(reg);

    for (id, size) in [(t1, 8192usize), (t2, 4096), (t3, 16384)] {
        let log_dir = data_dir.join("logs").join(hex::encode(id.0));
        let idx_dir = data_dir.join("indexes").join(hex::encode(id.0));
        std::fs::create_dir_all(&log_dir).unwrap();
        std::fs::create_dir_all(&idx_dir).unwrap();
        std::fs::write(log_dir.join("log.db"), vec![b'a'; size]).unwrap();
        std::fs::write(idx_dir.join("index.db"), vec![b'b'; size]).unwrap();
    }

    let server = started(
        dir.path(),
        "[starter]\ncgroups = \"off\"\nmetrics_max_topics = 2\n",
    );
    sandboxed(&server, "metrics", 1);

    let metrics_pid = server.pid_of("metrics");
    let open_memfds: Vec<String> = std::fs::read_dir(format!("/proc/{metrics_pid}/fd"))
        .unwrap()
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .map(|target| target.to_string_lossy().into_owned())
        .filter(|target| target.contains("memfd:"))
        .collect();
    assert!(open_memfds.is_empty(), "open memfds: {open_memfds:?}");

    let body = scrape(dir.path());
    let hex1 = hex::encode(t1.0);
    let hex2 = hex::encode(t2.0);
    let hex3 = hex::encode(t3.0);
    assert!(
        has(
            &body,
            &format!("taipe_topic_info{{topic=\"{hex1}\",name=\"alpha \\\"quoted\\\"\\\\x\"}} 1")
        ),
        "{body}"
    );
    assert!(
        has(
            &body,
            &format!("taipe_topic_info{{topic=\"{hex2}\",name=\"beta\"}} 1")
        ),
        "{body}"
    );
    assert!(
        !body.contains(&format!("taipe_topic_info{{topic=\"{hex3}\"")),
        "t3 should overflow into other: {body}"
    );

    let metric_val = |prefix: &str| -> u64 {
        body.lines()
            .find_map(|line| line.strip_prefix(prefix)?.parse::<u64>().ok())
            .unwrap_or_else(|| panic!("missing {prefix} in:\n{body}"))
    };
    let log_t1 = metric_val(&format!(
        "taipe_storage_topic_log_bytes{{process=\"starter\",topic=\"{hex1}\"}} "
    ));
    let log_t2 = metric_val(&format!(
        "taipe_storage_topic_log_bytes{{process=\"starter\",topic=\"{hex2}\"}} "
    ));
    let log_other =
        metric_val("taipe_storage_topic_log_bytes{process=\"starter\",topic=\"other\"} ");
    let tree_logs = metric_val("taipe_storage_bytes{process=\"starter\",tree=\"logs\"} ");
    assert!(log_t1 > 0 && log_t2 > 0 && log_other > 0);
    assert_eq!(log_t1 + log_t2 + log_other, tree_logs);

    let idx_t1 = metric_val(&format!(
        "taipe_storage_topic_index_bytes{{process=\"starter\",topic=\"{hex1}\"}} "
    ));
    let idx_t2 = metric_val(&format!(
        "taipe_storage_topic_index_bytes{{process=\"starter\",topic=\"{hex2}\"}} "
    ));
    let idx_other =
        metric_val("taipe_storage_topic_index_bytes{process=\"starter\",topic=\"other\"} ");
    let tree_indexes = metric_val("taipe_storage_bytes{process=\"starter\",tree=\"indexes\"} ");
    assert!(idx_t1 > 0 && idx_t2 > 0 && idx_other > 0);
    assert_eq!(idx_t1 + idx_t2 + idx_other, tree_indexes);
    assert!(metric_val("taipe_storage_filesystem_bytes{process=\"starter\"} ") > 0);
    assert!(
        metric_val("taipe_storage_filesystem_available_bytes{process=\"starter\"} ")
            <= metric_val("taipe_storage_filesystem_bytes{process=\"starter\"} ")
    );

    stop_and_wait(server);
}

#[test]
fn metrics_max_topics_zero_omits_per_topic_metrics_and_keeps_aggregate_storage() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    let server = started(
        dir.path(),
        "[starter]\ncgroups = \"off\"\nmetrics_max_topics = 0\n",
    );
    for process in ["metrics", "ingest-worker", "indexer", "query-worker"] {
        sandboxed(&server, process, 1);
        let fds = inherited_fds(server.pid_of(process));
        assert!(
            fds.iter().all(|(name, _)| !name.starts_with("topic-")),
            "{process} unexpectedly received topic fds at max_topics = 0: {fds:?}"
        );
    }
    let body = scrape(dir.path());
    for prefix in [
        "taipe_topic_info",
        "taipe_storage_topic_",
        "taipe_ingest_topic_",
        "taipe_index_topic_",
        "taipe_query_topic_",
    ] {
        assert!(
            !body.contains(prefix),
            "unexpected {prefix} at max_topics = 0:\n{body}"
        );
    }
    assert!(
        body.contains("taipe_storage_bytes{process=\"starter\",tree=\"logs\"} "),
        "{body}"
    );
    assert!(
        body.contains("taipe_storage_filesystem_bytes{process=\"starter\"} "),
        "{body}"
    );
    stop_and_wait(server);
}

#[test]
fn restore_mode_exports_empty_topic_info_and_other_bucket() {
    let dir = TempDir::new().unwrap();
    let listening = format!(
        "backup = \"{}\"\nmetrics = \"{}\"\n",
        dir.path().join("backup.sock").display(),
        socket(dir.path()).display()
    );
    let server = Server::start_restoring_listening(
        dir.path(),
        &listening,
        "[starter]\ncgroups = \"off\"\nmetrics_max_topics = 8\n",
    );
    server.reported("starting", 1);
    let body = scrape(dir.path());
    assert!(body.contains("# TYPE taipe_topic_info gauge"), "{body}");
    assert!(!body.contains("taipe_topic_info{"), "{body}");
    assert!(
        has(
            &body,
            "taipe_storage_topic_log_bytes{process=\"starter\",topic=\"other\"} 0"
        ),
        "{body}"
    );
    assert!(
        has(
            &body,
            "taipe_ingest_topic_appends_total{process=\"ingest-worker\",topic=\"other\"} 0"
        ),
        "{body}"
    );
    assert!(
        has(
            &body,
            "taipe_index_topic_entries_total{process=\"indexer\",topic=\"other\"} 0"
        ),
        "{body}"
    );
    assert!(
        body.contains("# TYPE taipe_query_topic_run_duration_seconds histogram"),
        "{body}"
    );
    assert!(
        !body.contains("taipe_query_topic_run_duration_seconds_bucket"),
        "{body}"
    );
    stop_and_wait(server);
}

fn inherited_fds(pid: i32) -> Vec<(String, String)> {
    let environ = std::fs::read(format!("/proc/{pid}/environ")).unwrap();
    let fds = environ
        .split(|&byte| byte == 0)
        .map(|var| String::from_utf8_lossy(var).into_owned())
        .find_map(|var| var.strip_prefix("TAIPE_FDS=").map(str::to_owned))
        .unwrap();
    fds.split(',')
        .map(|named| {
            let (name, number) = named.split_once(':').unwrap();
            (name.to_owned(), number.to_owned())
        })
        .collect()
}

fn assert_topic_fd_distribution_and_closure(server: &Server) {
    let starter = server.starter.id();
    for owner in ["ingest-worker", "indexer", "query-worker"] {
        sandboxed(server, owner, 1);
        let pid = server.pid_of(owner);
        let fds = inherited_fds(pid);
        let manifest_fd = fds
            .iter()
            .find(|(name, _)| name == "topic-manifest")
            .unwrap_or_else(|| panic!("{owner} missing topic-manifest: {fds:?}"));
        let page_fd = fds
            .iter()
            .find(|(name, _)| name == "topic-metrics")
            .unwrap_or_else(|| panic!("{owner} missing topic-metrics: {fds:?}"));
        for (label, number, expected_access) in [
            ("topic-manifest", &manifest_fd.1, 0o0),
            ("topic-metrics", &page_fd.1, 0o2),
        ] {
            let info = std::fs::read_to_string(format!("/proc/{starter}/fdinfo/{number}")).unwrap();
            let flags = info
                .lines()
                .find_map(|line| line.strip_prefix("flags:"))
                .unwrap();
            let access = u32::from_str_radix(flags.trim(), 8).unwrap() & 0o3;
            assert_eq!(access, expected_access, "{owner} {label}");
        }
        let open_memfds: Vec<String> = std::fs::read_dir(format!("/proc/{pid}/fd"))
            .unwrap()
            .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
            .map(|target| target.to_string_lossy().into_owned())
            .filter(|target| {
                target.starts_with("/memfd:taipe-topic-manifest")
                    || target.starts_with("/memfd:taipe-table")
            })
            .collect();
        assert!(
            open_memfds.is_empty(),
            "{owner} kept open topic/metrics memfds after narrowing: {open_memfds:?}"
        );
    }

    for non_owner in [
        "ingest-front",
        "ingest-acl",
        "ingest-key-holder",
        "query-front",
        "query-acl",
        "query-key-holder",
        "admin",
        "verifier",
    ] {
        sandboxed(server, non_owner, 1);
        let fds = inherited_fds(server.pid_of(non_owner));
        assert!(
            fds.iter().all(|(name, _)| !name.starts_with("topic-")),
            "{non_owner} unexpectedly received topic fds: {fds:?}"
        );
    }
}

fn search_until_hit(dial: &mut support::Polling, topic_hex: &str, term: &str) -> (u64, String) {
    let deadline = SystemClock.now() + WITHIN;
    let mut attempts = 0u64;
    loop {
        attempts += 1;
        let (ok, out, err) = support::query_cli(dial, &["--topic", topic_hex, "search", term]);
        if ok && out.contains(term) {
            let first = out.lines().next().unwrap();
            let entry_ref = first.strip_prefix("1. ").unwrap_or(first).to_owned();
            return (attempts, entry_ref);
        }
        assert!(
            SystemClock.now() < deadline,
            "never found {term}: {out}{err}"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

fn run_topics_list(dial: &mut support::Polling) {
    let parsed = taipe::args::parse("taipe", &["topics"]).unwrap();
    let invocation = taipe::Invocation {
        program: "taipe".to_owned(),
        config: None,
        topic: None,
    };
    let request = parsed
        .command
        .request(jiff::Timestamp::now(), &invocation)
        .unwrap();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = taipe::execute(request, &invocation, dial, &mut out, &mut err);
    assert_eq!(
        code,
        std::process::ExitCode::SUCCESS,
        "list failed: {}",
        String::from_utf8_lossy(&err)
    );
}

#[compio::test]
async fn per_topic_worker_and_indexer_metrics_appear_on_scrape_and_survive_restart() {
    let dir = TempDir::new().unwrap();
    data(&dir);
    support::register(dir.path());
    let server = started(dir.path(), "[starter]\ncgroups = \"off\"\n");
    assert_topic_fd_distribution_and_closure(&server);

    let created = support::ran(support::admin(dir.path()).args(["topic", "create", "later"]));
    support::succeeded(&created);
    let later_hex = serde_json::from_slice::<serde_json::Value>(&created.stdout).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let writer_out = support::ran(support::admin(dir.path()).args([
        "identity",
        "issue",
        "later-writer",
        "--write",
        "later",
    ]));
    support::succeeded(&writer_out);
    let later_key_hex =
        serde_json::from_slice::<serde_json::Value>(&writer_out.stdout).unwrap()["private_key"]
            .as_str()
            .unwrap()
            .to_owned();
    let later_key: [u8; 32] = hex::decode(later_key_hex).unwrap().try_into().unwrap();
    let reader_out = support::ran(support::admin(dir.path()).args([
        "identity",
        "issue",
        "reader",
        "--allow",
        "topic=read,search",
        "--allow",
        "later=read,search",
        "--list",
    ]));
    support::succeeded(&reader_out);
    let credential = dir.path().join("reader.json");
    std::fs::write(&credential, &reader_out.stdout).unwrap();

    let line1 = support::prompt("u-1", "2026-01-01T00:00:00Z", "tracked needle");
    let mut c1 = support::Collector::connect(&server).await;
    c1.append(taipe_core::log::Head::empty(0), &line1).await;
    c1.finish().await;

    let line2 = support::prompt("u-2", "2026-01-01T00:00:01Z", "other needle");
    let mut c2 = support::Collector::connect_as(&server, &later_key).await;
    c2.append(taipe_core::log::Head::empty(0), &line2).await;
    c2.finish().await;

    let tracked_hex = hex::encode(support::TOPIC.0);
    let address = server.address("query");
    let mut dial = support::Polling::new(
        taipe::TcpDial {
            server: address.to_string(),
            addresses: vec![address],
            credential: taipe_client::Credential::load(&credential).unwrap(),
            random: Arc::new(taipe_wire::OsRandom),
            clock: std::rc::Rc::new(SystemClock),
        },
        &credential,
    );
    let (n1, ref1) = search_until_hit(&mut dial, &tracked_hex, "tracked");
    let (n2, ref2) = search_until_hit(&mut dial, &later_hex, "other");
    assert!(support::query_cli(&mut dial, &["--topic", &tracked_hex, "show", &ref1]).0);
    assert!(support::query_cli(&mut dial, &["--topic", &later_hex, "show", &ref2]).0);
    run_topics_list(&mut dial);

    let assert_scrape = |body: &str| {
        for (slot, line_len, searches) in [
            (tracked_hex.as_str(), line1.len(), n1),
            ("other", line2.len(), n2),
        ] {
            for expected in [
                format!(
                    "taipe_ingest_topic_appends_total{{process=\"ingest-worker\",topic=\"{slot}\"}} 1"
                ),
                format!(
                    "taipe_ingest_topic_entries_total{{process=\"ingest-worker\",topic=\"{slot}\"}} 1"
                ),
                format!(
                    "taipe_ingest_topic_line_bytes_total{{process=\"ingest-worker\",topic=\"{slot}\"}} {line_len}"
                ),
                format!(
                    "taipe_ingest_topic_commit_duration_seconds_count{{process=\"ingest-worker\",topic=\"{slot}\"}} 1"
                ),
                format!(
                    "taipe_index_topic_entries_total{{process=\"indexer\",topic=\"{slot}\"}} 1"
                ),
                format!(
                    "taipe_index_topic_entries_behind{{process=\"indexer\",topic=\"{slot}\"}} 0"
                ),
                format!(
                    "taipe_index_topic_batch_duration_seconds_count{{process=\"indexer\",topic=\"{slot}\"}} 1"
                ),
                format!(
                    "taipe_query_topic_run_duration_seconds_count{{process=\"query-worker\",topic=\"{slot}\",method=\"search\"}} {searches}"
                ),
                format!(
                    "taipe_query_topic_run_duration_seconds_count{{process=\"query-worker\",topic=\"{slot}\",method=\"show\"}} 1"
                ),
                format!(
                    "taipe_query_topic_hits_total{{process=\"query-worker\",topic=\"{slot}\"}} 1"
                ),
            ] {
                assert!(has(body, &expected), "missing {expected} in:\n{body}");
            }
            let stored_prefix = format!(
                "taipe_ingest_topic_stored_bytes_total{{process=\"ingest-worker\",topic=\"{slot}\"}} "
            );
            let stored = body
                .lines()
                .find_map(|line| line.strip_prefix(&stored_prefix)?.parse::<u64>().ok())
                .unwrap_or_else(|| panic!("missing {stored_prefix} in:\n{body}"));
            assert!(stored > 0, "expected non-zero stored bytes for {slot}");
        }
        assert!(
            !body.contains("taipe_query_topic_run_duration_seconds_count{process=\"query-worker\",topic=\"other\",method=\"list\"}"),
            "{body}"
        );
    };

    let body = scrape(dir.path());
    assert_scrape(&body);
    assert!(
        has(
            &body,
            "taipe_query_run_duration_seconds_count{process=\"query-worker\",method=\"list\"} 1"
        ),
        "{body}"
    );
    run_topics_list(&mut dial);
    let after_second_list = scrape(dir.path());
    assert_scrape(&after_second_list);
    assert!(
        has(
            &after_second_list,
            "taipe_query_run_duration_seconds_count{process=\"query-worker\",method=\"list\"} 2"
        ),
        "{after_second_list}"
    );

    for role in ["ingest-worker", "indexer", "query-worker"] {
        let pid = server.pid_of(role);
        kill_process(Pid::from_raw(pid).unwrap(), Signal::KILL).unwrap();
        sandboxed(&server, role, 2);
    }
    let after_restarts = scrape(dir.path());
    assert_scrape(&after_restarts);
    stop_and_wait(server);
}
