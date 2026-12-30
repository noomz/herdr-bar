//! Rows from the other machines saved in Herdr (`herdr machine list`).
//!
//! Each machine answers over SSH through `herdr --machine <label>`, which
//! takes a few hundred milliseconds when it answers at all, so none of it
//! runs on the input loop: one thread lists the machines, then each fetch
//! and each pane read runs on its own thread with the configured deadline
//! and reports back over a channel the bar drains between keys. A machine
//! is never asked twice at once.

use crate::app::{monotonic, Pool};
use crate::client::HerdrClient;
use crate::config::{Config, MachineSources};
use crate::mru::write_atomic;
use crate::opener::herdr_bin;
use crate::pyjson::{self, Map, Value};
use crate::pystr;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{channel, Receiver, Sender};

/// Seconds between snapshots of the same machine; local rows refresh faster.
pub const REFRESH: f64 = 3.0;
pub const FAIL_BACKOFF: f64 = 30.0;
pub const CACHE_TTL_SECS: i128 = 24 * 60 * 60;
pub const CACHE_TOUCH_SECS: i128 = 60 * 60;

#[derive(Clone, Debug, PartialEq, Eq)]
struct CachedEntry {
    answer: String,
    saved_at: i128,
}

/// Something a background thread brought back.
pub enum Arrival {
    Labels(Vec<String>),
    /// A machine's rows, or why it could not be read.
    Rows(String, std::result::Result<Pool, String>),
    Unchanged(String),
    /// A remote pane's visible text, keyed `pane@label`; empty on failure.
    Preview(String, String),
}

enum Fetched {
    Changed(CachedEntry, Pool),
    Unchanged(Option<i128>),
}

enum Listing {
    Pending,
    Failed,
    Ready(Vec<String>),
}

enum FetchState {
    Fetching,
    Idle(f64),
}

enum Message {
    Labels(Vec<String>),
    ListFailed,
    Fetched(String, std::result::Result<Fetched, String>),
    Preview(String, String),
}

pub struct Machines {
    bin: String,
    sources: MachineSources,
    config: Config,
    cache_dir: Option<PathBuf>,
    listing: Listing,
    sender: Sender<Message>,
    receiver: Receiver<Message>,
    states: HashMap<String, FetchState>,
    reading: HashSet<String>,
    last_answers: HashMap<String, CachedEntry>,
}

impl Machines {
    pub fn start(config: &Config, cache_dir: Option<PathBuf>) -> Option<(Machines, BTreeMap<String, Pool>)> {
        let sources = config.machines.clone()?;
        let (cached_pools, cached_answers) = match &cache_dir {
            Some(dir) => load_cached(dir, &sources, config),
            None => (BTreeMap::new(), HashMap::new()),
        };
        let bin = herdr_bin();
        let (sender, receiver) = channel();
        let list_sender = sender.clone();
        let timeout_ms = sources.timeout_ms;
        let wanted = sources.clone();
        let fetch_config = config.clone();
        let fetch_cache_dir = cache_dir.clone();
        let fetch_bin = bin.clone();
        let initial_answers = cached_answers.clone();
        std::thread::spawn(move || {
            let listed = herdr(&fetch_bin, &["machine", "list", "--json"], timeout_ms)
                .ok()
                .and_then(|out| pyjson::loads(pystr::strip(&String::from_utf8_lossy(&out))).ok())
                .filter(|value| matches!(value, Value::List(_)));
            let Some(machines) = listed else {
                let _ = list_sender.send(Message::ListFailed);
                return;
            };
            if let Some(dir) = fetch_cache_dir.as_deref() {
                evict_unlisted_cache(dir, &all_enabled_labels(&machines));
            }
            let labels = enabled_labels(&machines, &wanted);
            let _ = list_sender.send(Message::Labels(labels.clone()));
            for label in labels {
                let previous = initial_answers.get(&label).cloned();
                spawn_fetch(
                    fetch_bin.clone(),
                    label,
                    fetch_config.clone(),
                    timeout_ms,
                    previous,
                    fetch_cache_dir.clone(),
                    list_sender.clone(),
                );
            }
        });
        Some((
            Machines {
                bin,
                sources,
                config: config.clone(),
                cache_dir,
                listing: Listing::Pending,
                sender,
                receiver,
                states: HashMap::new(),
                reading: HashSet::new(),
                last_answers: cached_answers,
            },
            cached_pools,
        ))
    }

    pub fn wake_at(&self) -> f64 {
        if matches!(self.listing, Listing::Pending)
            || self.states.values().any(|state| matches!(state, FetchState::Fetching))
            || !self.reading.is_empty()
        {
            return monotonic() + 0.05;
        }
        let Listing::Ready(labels) = &self.listing else { return f64::INFINITY };
        if labels.is_empty() {
            return f64::INFINITY;
        }
        let fallback = monotonic() + REFRESH;
        labels
            .iter()
            .map(|label| match self.states.get(label) {
                Some(FetchState::Idle(due)) => *due,
                _ => fallback,
            })
            .fold(f64::INFINITY, f64::min)
    }

    /// Start whatever is due and hand back whatever has arrived. Never waits.
    pub fn pump(&mut self) -> Vec<Arrival> {
        let mut arrivals = Vec::new();
        let now = monotonic();
        while let Ok(message) = self.receiver.try_recv() {
            match message {
                Message::Labels(labels) => {
                    for label in &labels {
                        self.states.entry(label.clone()).or_insert(FetchState::Fetching);
                    }
                    self.states.retain(|label, _| labels.iter().any(|l| l == label));
                    self.last_answers.retain(|label, _| labels.iter().any(|l| l == label));
                    self.listing = Listing::Ready(labels.clone());
                    arrivals.push(Arrival::Labels(labels));
                }
                Message::ListFailed => {
                    self.listing = Listing::Failed;
                }
                Message::Fetched(label, result) => match result {
                    Ok(Fetched::Unchanged(refreshed_at)) => {
                        self.states.insert(label.clone(), FetchState::Idle(now + REFRESH));
                        if let (Some(saved_at), Some(entry)) = (refreshed_at, self.last_answers.get_mut(&label)) {
                            entry.saved_at = saved_at;
                        }
                        arrivals.push(Arrival::Unchanged(label));
                    }
                    Ok(Fetched::Changed(entry, pool)) => {
                        self.states.insert(label.clone(), FetchState::Idle(now + REFRESH));
                        if self.last_answers.get(&label).map(|prev| prev.answer.as_str()) == Some(entry.answer.as_str()) {
                            if let Some(prev) = self.last_answers.get_mut(&label) {
                                prev.saved_at = entry.saved_at;
                            }
                            arrivals.push(Arrival::Unchanged(label));
                        } else {
                            self.last_answers.insert(label.clone(), entry);
                            arrivals.push(Arrival::Rows(label, Ok(pool)));
                        }
                    }
                    Err(err) => {
                        self.states.insert(label.clone(), FetchState::Idle(now + FAIL_BACKOFF));
                        arrivals.push(Arrival::Rows(label, Err(err)));
                    }
                },
                Message::Preview(key, text) => {
                    self.reading.remove(&key);
                    arrivals.push(Arrival::Preview(key, text));
                }
            }
        }
        if let Listing::Ready(labels) = &self.listing {
            for label in labels {
                let due = match self.states.get(label) {
                    Some(FetchState::Fetching) => continue,
                    Some(FetchState::Idle(due)) => *due,
                    None => 0.0,
                };
                if now >= due {
                    self.states.insert(label.clone(), FetchState::Fetching);
                    spawn_fetch(
                        self.bin.clone(),
                        label.clone(),
                        self.config.clone(),
                        self.sources.timeout_ms,
                        self.last_answers.get(label).cloned(),
                        self.cache_dir.clone(),
                        self.sender.clone(),
                    );
                }
            }
        }
        arrivals
    }

    /// Read a remote pane in the background; arrives as `Arrival::Preview`.
    pub fn read_pane(&mut self, label: &str, pane_id: &str, lines: i64) {
        let key = format!("{}@{}", pane_id, label);
        if !self.reading.insert(key.clone()) {
            return;
        }
        let args = on_machine(label, &["pane", "read", pane_id, "--source", "visible", "--lines", &lines.to_string()]);
        let (bin, sender, timeout_ms) = (self.bin.clone(), self.sender.clone(), self.sources.timeout_ms);
        std::thread::spawn(move || {
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            let text = herdr(&bin, &args, timeout_ms).map(|out| String::from_utf8_lossy(&out).into_owned()).unwrap_or_default();
            let _ = sender.send(Message::Preview(key, text));
        });
    }
}

fn spawn_fetch(
    bin: String,
    label: String,
    config: Config,
    timeout_ms: u64,
    previous: Option<CachedEntry>,
    cache_dir: Option<PathBuf>,
    sender: Sender<Message>,
) {
    std::thread::spawn(move || {
        let result = fetch_and_cache(&bin, &label, &config, timeout_ms, previous.as_ref(), cache_dir.as_deref());
        let _ = sender.send(Message::Fetched(label, result));
    });
}

fn unix_now() -> i128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i128)
        .unwrap_or(0)
}

fn cache_path(cache_dir: &Path, label: &str) -> PathBuf {
    cache_dir.join(format!("{}.json", &crate::sha256::hexdigest(label.as_bytes())[..16]))
}

fn save_cached(cache_dir: &Path, label: &str, answer: &str) -> Option<i128> {
    let saved_at = unix_now();
    let mut map = Map::new();
    map.insert("version", Value::Int(1));
    map.insert("label", Value::str(label));
    map.insert("saved_at", Value::Int(saved_at));
    map.insert("answer", Value::str(answer));
    let path = cache_path(cache_dir, label);
    write_atomic(&path, ".machine-", ".json", pyjson::dumps(&Value::Dict(map), false).as_bytes()).ok().map(|()| saved_at)
}

fn evict_unlisted_cache(cache_dir: &Path, enabled: &HashSet<String>) {
    let Ok(entries) = std::fs::read_dir(cache_dir) else { return };
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else { continue };
        if name.starts_with('.') || !name.ends_with(".json") {
            continue;
        }
        let Ok(data) = std::fs::read(entry.path()) else { continue };
        let Ok(text) = String::from_utf8(data) else { continue };
        let Ok(value) = pyjson::loads(&text) else { continue };
        if !matches!(value.get("version"), Value::Int(1)) {
            continue;
        }
        let Some(label) = value.get("label").as_str().filter(|l| !l.is_empty()) else { continue };
        if !enabled.contains(label) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

fn load_cached(cache_dir: &Path, sources: &MachineSources, config: &Config) -> (BTreeMap<String, Pool>, HashMap<String, CachedEntry>) {
    let mut pools = BTreeMap::new();
    let mut answers = HashMap::new();
    let Ok(entries) = std::fs::read_dir(cache_dir) else { return (pools, answers) };
    let now = unix_now();
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else { continue };
        if name.starts_with('.') || !name.ends_with(".json") {
            continue;
        }
        let Ok(data) = std::fs::read(entry.path()) else { continue };
        let Ok(text) = String::from_utf8(data) else { continue };
        let Ok(value) = pyjson::loads(&text) else { continue };
        if !matches!(value.get("version"), Value::Int(1)) {
            continue;
        }
        let Some(label) = value.get("label").as_str().filter(|l| !l.is_empty()) else { continue };
        if !sources.includes(label) {
            continue;
        }
        let Value::Int(saved_at) = value.get("saved_at") else { continue };
        if now - *saved_at > CACHE_TTL_SECS || *saved_at > now + 300 {
            continue;
        }
        let Some(raw_answer) = value.get("answer").as_str() else { continue };
        let answer = pystr::strip(raw_answer).to_string();
        if let Ok(pool) = pool_of(label, &answer, config) {
            pools.insert(label.to_string(), pool);
            answers.insert(label.to_string(), CachedEntry { answer, saved_at: *saved_at });
        }
    }
    (pools, answers)
}

/// `args` run on the machine `label`.
pub fn on_machine(label: &str, args: &[&str]) -> Vec<String> {
    ["--machine", label].iter().chain(args).map(|arg| arg.to_string()).collect()
}

fn all_enabled_labels(machines: &Value) -> HashSet<String> {
    let Value::List(machines) = machines else { return HashSet::new() };
    machines
        .iter()
        .filter(|machine| machine.get("enabled").is_true())
        .filter_map(|machine| machine.get("label").as_str())
        .filter(|label| !label.is_empty())
        .map(String::from)
        .collect()
}

/// The labels of the enabled machines `sources` includes, from
/// `machine list --json`.
fn enabled_labels(machines: &Value, sources: &MachineSources) -> Vec<String> {
    let Value::List(machines) = machines else { return Vec::new() };
    let mut seen = HashSet::new();
    machines
        .iter()
        .filter(|machine| machine.get("enabled").is_true())
        .filter_map(|machine| machine.get("label").as_str())
        .filter(|label| !label.is_empty() && sources.includes(label) && seen.insert(*label))
        .map(String::from)
        .collect()
}

fn fetch_and_cache(
    bin: &str,
    label: &str,
    config: &Config,
    timeout_ms: u64,
    previous: Option<&CachedEntry>,
    cache_dir: Option<&Path>,
) -> std::result::Result<Fetched, String> {
    let args = on_machine(label, &["api", "snapshot"]);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let out = herdr(bin, &args, timeout_ms)?;
    let answer = pystr::strip(&String::from_utf8_lossy(&out)).to_string();
    if let Some(prev) = previous {
        if prev.answer == answer {
            let refreshed = if unix_now() - prev.saved_at >= CACHE_TOUCH_SECS {
                cache_dir.and_then(|dir| save_cached(dir, label, &answer))
            } else {
                None
            };
            return Ok(Fetched::Unchanged(refreshed));
        }
    }
    let pool = pool_of(label, &answer, config)?;
    let saved_at = cache_dir.and_then(|dir| save_cached(dir, label, &answer)).unwrap_or(0);
    Ok(Fetched::Changed(CachedEntry { answer, saved_at }, pool))
}

/// A machine's `api snapshot` answer as its rows.
fn pool_of(label: &str, answer: &str, config: &Config) -> std::result::Result<Pool, String> {
    let lines = pystr::splitlines(pystr::strip(answer));
    let response = pyjson::loads(lines.last().copied().unwrap_or("")).map_err(|_| "unreadable snapshot".to_string())?;
    let snapshot = HerdrClient::unwrap(response).and_then(HerdrClient::snapshot_of).map_err(|error| error.message)?;
    let boot_id = snapshot.get("boot_id").as_str().filter(|id| !id.is_empty());
    Ok(Pool::build(&snapshot, config).on_machine(label, boot_id))
}

/// Run the Herdr CLI with a deadline: its stdout, or why it failed.
fn herdr(bin: &str, args: &[&str], timeout_ms: u64) -> std::result::Result<Vec<u8>, String> {
    let mut argv = vec![bin.to_string()];
    argv.extend(args.iter().map(|arg| arg.to_string()));
    match crate::proc::run(&argv, timeout_ms as f64 / 1000.0) {
        Ok(output) if output.success => Ok(output.stdout),
        Ok(output) => {
            let err = String::from_utf8_lossy(&output.stderr);
            let err = pystr::strip(&err);
            Err(if err.is_empty() { "herdr failed".to_string() } else { err.to_string() })
        }
        Err(crate::proc::RunError::Timeout) => Err("timed out".into()),
        Err(crate::proc::RunError::Spawn(error)) => Err(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sources(include: &[&str]) -> MachineSources {
        MachineSources { include: include.iter().map(|s| s.to_string()).collect(), timeout_ms: 1500 }
    }

    #[test]
    fn only_enabled_included_machines_are_asked() {
        let machines = pyjson::loads(
            r#"[{"label": "gpubox", "enabled": true}, {"label": "omarchy", "enabled": true},
                {"label": "spare", "enabled": false}, {"label": "", "enabled": true}, {"enabled": true}]"#,
        )
        .unwrap();
        assert_eq!(enabled_labels(&machines, &sources(&["*"])), vec!["gpubox", "omarchy"]);
        assert_eq!(enabled_labels(&machines, &sources(&["omarchy", "spare"])), vec!["omarchy"]);
        assert!(enabled_labels(&Value::Null, &sources(&["*"])).is_empty());
    }

    #[test]
    fn commands_run_on_the_machine() {
        assert_eq!(on_machine("gpubox", &["tab", "focus", "w1:t4"]), vec!["--machine", "gpubox", "tab", "focus", "w1:t4"]);
    }

    #[test]
    fn a_snapshot_answer_becomes_that_machines_rows() {
        let snapshot = pyjson::dumps(&crate::testutil::snapshot(), false);
        let answer = format!(r#"{{"id": "cli:api:snapshot", "result": {{"snapshot": {}}}}}"#, snapshot);
        let pool = pool_of("gpubox", &answer, &Config::default()).unwrap();
        assert!(!pool.items.is_empty());
        assert!(pool.items.iter().all(|item| item.machine.as_deref() == Some("gpubox") && item.key.ends_with("@gpubox")));
        assert!(pool_of("gpubox", "garbage", &Config::default()).is_err());
        assert!(pool_of("gpubox", r#"{"result": {}}"#, &Config::default()).is_err());
    }

    fn snapshot_answer(boot_id: &str) -> String {
        let mut snap = crate::testutil::snapshot();
        if let Some(map) = snap.as_dict_mut() {
            map.insert("boot_id", Value::str(boot_id));
        }
        format!(r#"{{"id": "cli:api:snapshot", "result": {{"snapshot": {}}}}}"#, pyjson::dumps(&snap, false))
    }

    #[cfg(unix)]
    fn config_with(include: &[&str]) -> Config {
        Config { machines: Some(sources(include)), ..Config::default() }
    }

    fn write_cache_entry(dir: &Path, filename: &str, version: Value, label: &str, saved_at: i128, answer: &str) {
        std::fs::create_dir_all(dir).unwrap();
        let mut map = Map::new();
        map.insert("version", version);
        map.insert("label", Value::str(label));
        map.insert("saved_at", Value::Int(saved_at));
        map.insert("answer", Value::str(answer));
        std::fs::write(dir.join(filename), pyjson::dumps(&Value::Dict(map), false)).unwrap();
    }

    #[test]
    fn cache_round_trips_atomically_and_filters_invalid_entries() {
        let dir = crate::testutil::TempDir::new();
        let cache_dir = dir.path().join("machines");
        let answer_gpubox = snapshot_answer("boot-gpubox");
        let answer_omarchy = snapshot_answer("boot-omarchy");

        save_cached(&cache_dir, "gpubox", &answer_gpubox);
        save_cached(&cache_dir, "omarchy", &answer_omarchy);

        let names: Vec<String> = std::fs::read_dir(&cache_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names.len(), 2);
        assert!(names.iter().all(|name| !name.starts_with('.') && name.ends_with(".json")));

        std::fs::write(cache_dir.join("corrupt.json"), "{not json").unwrap();
        std::fs::write(cache_dir.join(".hidden.json"), &answer_gpubox).unwrap();
        let now = unix_now();
        write_cache_entry(&cache_dir, "badver.json", Value::Int(2), "badver", now, &answer_gpubox);
        write_cache_entry(&cache_dir, "boolver.json", Value::Bool(true), "boolver", now, &answer_gpubox);
        write_cache_entry(&cache_dir, "expired.json", Value::Int(1), "expired", now - CACHE_TTL_SECS - 10, &answer_gpubox);
        write_cache_entry(&cache_dir, "future.json", Value::Int(1), "future", now + 600, &answer_gpubox);
        write_cache_entry(&cache_dir, "empty.json", Value::Int(1), "", now, &answer_gpubox);

        let (pools, answers) = load_cached(&cache_dir, &sources(&["gpubox", "badver", "expired", "future"]), &Config::default());
        assert_eq!(pools.keys().cloned().collect::<Vec<_>>(), vec!["gpubox"]);
        assert_eq!(answers.get("gpubox").map(|e| e.answer.as_str()), Some(answer_gpubox.as_str()));
        assert!(!pools["gpubox"].items.is_empty());
        assert!(pools["gpubox"].items.iter().all(|item| item.machine.as_deref() == Some("gpubox")));
    }

    #[cfg(unix)]
    fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join(name);
        std::fs::write(&path, body).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[cfg(unix)]
    fn wait_arrivals(machines: &mut Machines, mut done: impl FnMut(&[Arrival]) -> bool) -> Vec<Arrival> {
        let mut all = Vec::new();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            all.extend(machines.pump());
            if done(&all) {
                return all;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        panic!("timed out waiting for machine arrivals (got {})", all.len());
    }

    #[cfg(unix)]
    #[test]
    fn eager_startup_fetches_before_pump_is_ever_called() {
        let _env = crate::testutil::env_lock();
        let dir = crate::testutil::TempDir::new();
        let marker = dir.path().join("fetched");
        let answer_file = dir.path().join("answer.json");
        std::fs::write(&answer_file, snapshot_answer("boot-gpubox")).unwrap();
        let script = write_script(
            dir.path(),
            "herdr",
            &format!(
                "#!/bin/sh\nif [ \"$1\" = \"machine\" ]; then\n  printf '[{{\"label\":\"gpubox\",\"enabled\":true}}]\\n'\nelse\n  touch '{}'\n  cat '{}'\nfi\n",
                marker.display(),
                answer_file.display()
            ),
        );
        let mut vars = crate::testutil::EnvVars::new();
        vars.set("HERDR_BIN_PATH", &script);

        let cache_dir = dir.path().join("cache");
        let (mut machines, cached) = Machines::start(&config_with(&["*"]), Some(cache_dir)).unwrap();
        assert!(cached.is_empty());

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !marker.exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(marker.exists(), "startup thread must eagerly fetch before pump()");

        let arrivals = wait_arrivals(&mut machines, |a| a.iter().any(|x| matches!(x, Arrival::Rows(l, Ok(_)) if l == "gpubox")));
        assert!(arrivals.iter().any(|x| matches!(x, Arrival::Labels(ls) if ls == &["gpubox"])));
    }

    #[cfg(unix)]
    #[test]
    fn unchanged_answers_dedup_and_changed_answers_emit_rows() {
        let _env = crate::testutil::env_lock();
        let dir = crate::testutil::TempDir::new();
        let cache_dir = dir.path().join("cache");
        let answer_a = snapshot_answer("boot-a");
        let answer_b = snapshot_answer("boot-b");
        save_cached(&cache_dir, "gpubox", &answer_a);

        let current_answer = dir.path().join("current.json");
        std::fs::write(&current_answer, &answer_a).unwrap();
        let script = write_script(
            dir.path(),
            "herdr",
            &format!(
                "#!/bin/sh\nif [ \"$1\" = \"machine\" ]; then\n  printf '[{{\"label\":\"gpubox\",\"enabled\":true}}]\\n'\nelse\n  cat '{}'\nfi\n",
                current_answer.display()
            ),
        );
        let mut vars = crate::testutil::EnvVars::new();
        vars.set("HERDR_BIN_PATH", &script);

        let (mut machines, cached) = Machines::start(&config_with(&["*"]), Some(cache_dir.clone())).unwrap();
        assert!(cached.contains_key("gpubox"));

        let first = wait_arrivals(&mut machines, |a| a.iter().any(|x| matches!(x, Arrival::Unchanged(l) if l == "gpubox")));
        assert!(!first.iter().any(|x| matches!(x, Arrival::Rows(..))));

        std::fs::write(&current_answer, &answer_b).unwrap();
        machines.states.insert("gpubox".into(), FetchState::Idle(0.0));
        let second = wait_arrivals(&mut machines, |a| a.iter().any(|x| matches!(x, Arrival::Rows(l, Ok(_)) if l == "gpubox")));
        assert!(second.iter().any(|x| matches!(x, Arrival::Rows(l, Ok(_)) if l == "gpubox")));

        let (_, reloaded_answers) = load_cached(&cache_dir, &sources(&["*"]), &Config::default());
        assert_eq!(reloaded_answers.get("gpubox").map(|e| e.answer.as_str()), Some(answer_b.as_str()));
    }

    #[cfg(unix)]
    #[test]
    fn unchanged_snapshot_refreshes_aging_saved_at_timestamp() {
        let _env = crate::testutil::env_lock();
        let dir = crate::testutil::TempDir::new();
        let cache_dir = dir.path().join("cache");
        let answer = snapshot_answer("boot-idle");
        let old_saved_at = unix_now() - CACHE_TOUCH_SECS - 120;
        let file = cache_path(&cache_dir, "gpubox");
        write_cache_entry(
            &cache_dir,
            file.file_name().unwrap().to_str().unwrap(),
            Value::Int(1),
            "gpubox",
            old_saved_at,
            &answer,
        );
        let answer_file = dir.path().join("answer.json");
        std::fs::write(&answer_file, &answer).unwrap();
        let script = write_script(
            dir.path(),
            "herdr",
            &format!(
                "#!/bin/sh\nif [ \"$1\" = \"machine\" ]; then\n  printf '[{{\"label\":\"gpubox\",\"enabled\":true}}]\\n'\nelse\n  cat '{}'\nfi\n",
                answer_file.display()
            ),
        );
        let mut vars = crate::testutil::EnvVars::new();
        vars.set("HERDR_BIN_PATH", &script);

        let (mut machines, _) = Machines::start(&config_with(&["*"]), Some(cache_dir.clone())).unwrap();
        wait_arrivals(&mut machines, |a| a.iter().any(|x| matches!(x, Arrival::Unchanged(l) if l == "gpubox")));

        let (_, reloaded) = load_cached(&cache_dir, &sources(&["*"]), &Config::default());
        assert!(reloaded["gpubox"].saved_at > old_saved_at);

        let blocker = dir.path().join("not-a-dir");
        std::fs::write(&blocker, "").unwrap();
        assert_eq!(save_cached(&blocker.join("cache"), "gpubox", &answer), None);
    }

    #[cfg(unix)]
    #[test]
    fn authoritative_list_evicts_disabled_and_removed_cache_files_only() {
        let _env = crate::testutil::env_lock();
        let dir = crate::testutil::TempDir::new();
        let cache_dir = dir.path().join("cache");
        let answer = snapshot_answer("boot-ok");
        save_cached(&cache_dir, "gpubox", &answer);
        save_cached(&cache_dir, "other", &answer);
        save_cached(&cache_dir, "disabled", &answer);
        save_cached(&cache_dir, "removed", &answer);

        let answer_file = dir.path().join("answer.json");
        std::fs::write(&answer_file, &answer).unwrap();
        let script = write_script(
            dir.path(),
            "herdr",
            &format!(
                "#!/bin/sh\nif [ \"$1\" = \"machine\" ]; then\n  printf '[{{\"label\":\"gpubox\",\"enabled\":true}},{{\"label\":\"other\",\"enabled\":true}},{{\"label\":\"disabled\",\"enabled\":false}}]\\n'\nelse\n  cat '{}'\nfi\n",
                answer_file.display()
            ),
        );
        let mut vars = crate::testutil::EnvVars::new();
        vars.set("HERDR_BIN_PATH", &script);

        let (mut machines, _) = Machines::start(&config_with(&["gpubox"]), Some(cache_dir.clone())).unwrap();
        wait_arrivals(&mut machines, |a| a.iter().any(|x| matches!(x, Arrival::Labels(_))));

        assert!(cache_path(&cache_dir, "gpubox").exists());
        assert!(cache_path(&cache_dir, "other").exists());
        assert!(!cache_path(&cache_dir, "disabled").exists());
        assert!(!cache_path(&cache_dir, "removed").exists());
    }

    #[cfg(unix)]
    #[test]
    fn per_machine_backoff_on_failure_and_list_failure_keeps_cache() {
        let _env = crate::testutil::env_lock();
        let dir = crate::testutil::TempDir::new();
        let answer_ok = dir.path().join("ok.json");
        std::fs::write(&answer_ok, snapshot_answer("boot-ok")).unwrap();
        let script = write_script(
            dir.path(),
            "herdr",
            &format!(
                "#!/bin/sh\nif [ \"$1\" = \"machine\" ]; then\n  printf '[{{\"label\":\"good\",\"enabled\":true}},{{\"label\":\"bad\",\"enabled\":true}}]\\n'\nelif [ \"$2\" = \"good\" ]; then\n  cat '{}'\nelse\n  echo 'ssh refused' >&2\n  exit 1\nfi\n",
                answer_ok.display()
            ),
        );
        let mut vars = crate::testutil::EnvVars::new();
        vars.set("HERDR_BIN_PATH", &script);

        let (mut machines, _) = Machines::start(&config_with(&["*"]), None).unwrap();
        let arrivals = wait_arrivals(&mut machines, |a| {
            a.iter().any(|x| matches!(x, Arrival::Rows(l, Ok(_)) if l == "good"))
                && a.iter().any(|x| matches!(x, Arrival::Rows(l, Err(_)) if l == "bad"))
        });
        assert!(arrivals.iter().any(|x| matches!(x, Arrival::Rows(l, Err(e)) if l == "bad" && e == "ssh refused")));

        let now = monotonic();
        let FetchState::Idle(good_due) = machines.states["good"] else { panic!("expected good Idle") };
        let FetchState::Idle(bad_due) = machines.states["bad"] else { panic!("expected bad Idle") };
        assert!(good_due <= now + REFRESH + 1.0 && good_due > now, "good_due={}", good_due - now);
        assert!(bad_due >= now + FAIL_BACKOFF - 2.0, "bad_due={}", bad_due - now);
        assert!((machines.wake_at() - good_due).abs() < 1e-6);

        let fail_script = write_script(dir.path(), "herdr-fail", "#!/bin/sh\nexit 1\n");
        vars.set("HERDR_BIN_PATH", &fail_script);
        let cache_dir = dir.path().join("cache-keep");
        save_cached(&cache_dir, "good", &snapshot_answer("boot-ok"));
        let (mut failed, cached) = Machines::start(&config_with(&["*"]), Some(cache_dir)).unwrap();
        assert!(cached.contains_key("good"));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while matches!(failed.listing, Listing::Pending) && std::time::Instant::now() < deadline {
            let arrivals = failed.pump();
            assert!(arrivals.is_empty(), "list failure must not emit Labels or Rows");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(matches!(failed.listing, Listing::Failed));
        assert!(failed.wake_at().is_infinite());
    }
}
