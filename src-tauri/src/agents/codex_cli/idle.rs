//! Short-lived connections to the local server that already owns the requested thread.
//! This path never resumes a thread or subscribes to its app-server events.

use std::collections::HashSet;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
#[cfg(target_os = "macos")]
use std::sync::Arc;

use serde_json::{json, Value};
use tokio::time::Instant;

use super::{Connection, REQUEST_TIMEOUT};
#[cfg(target_os = "macos")]
use crate::kqueue::{Kqueue, Ready};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SubmitOutcome {
    Started,
    Interjected,
    /// Already active at preflight. No input has been sent.
    Working,
    Unavailable,
    Unloaded,
    Rejected,
    /// The server may have accepted this input. Never dispatch it again.
    Unknown,
}

async fn connect(home: &Path) -> Result<Connection, SubmitOutcome> {
    if !home.is_absolute() {
        return Err(SubmitOutcome::Unavailable);
    }
    Connection::connect(home, "askhuman_feishu")
        .await
        .map_err(|_| SubmitOutcome::Unavailable)
}

/// A successful thread/read can come from storage. Check residency separately and
/// intersect it with registrations supplied by the caller for this profile only.
async fn loaded(server: &mut Connection) -> Result<HashSet<String>, SubmitOutcome> {
    let mut ids = HashSet::new();
    let mut seen = HashSet::new();
    let mut cursor: Option<String> = None;
    loop {
        let response = server
            .exchange("thread/loaded/list", json!({"cursor":cursor,"limit":100}))
            .await
            .map_err(|_| SubmitOutcome::Unavailable)?;
        let result = &response["result"];
        for value in result["data"]
            .as_array()
            .ok_or(SubmitOutcome::Unavailable)?
        {
            ids.insert(value.as_str().ok_or(SubmitOutcome::Unavailable)?.to_owned());
        }
        match &result["nextCursor"] {
            Value::Null => return Ok(ids),
            Value::String(next) if !next.is_empty() && seen.insert(next.clone()) => {
                cursor = Some(next.clone());
            }
            _ => return Err(SubmitOutcome::Unavailable),
        }
    }
}

async fn require_idle(
    server: &mut Connection,
    sid: &str,
) -> Result<Option<PathBuf>, SubmitOutcome> {
    let response = server
        .exchange("thread/read", json!({"threadId":sid,"includeTurns":false}))
        .await
        .map_err(|_| SubmitOutcome::Unavailable)?;
    let thread = &response["result"]["thread"];
    // Shared TUI sessions can use the vscode source. A child can inherit the
    // same originator, but its source is a nested subAgent object.
    if thread["id"] != sid
        || thread["originator"] != "codex-tui"
        || !matches!(thread["source"].as_str(), Some("cli" | "vscode"))
        || !thread["parentThreadId"].is_null()
    {
        return Err(SubmitOutcome::Unloaded);
    }
    if thread["canAcceptDirectInput"] == false {
        return Err(SubmitOutcome::Rejected);
    }
    match thread["status"]["type"].as_str() {
        Some("idle") => Ok(thread["path"].as_str().map(PathBuf::from)),
        Some("active") => Err(SubmitOutcome::Working),
        Some("notLoaded") => Err(SubmitOutcome::Unloaded),
        _ => Err(SubmitOutcome::Rejected),
    }
}

pub(crate) async fn available_idle(home: &Path, sessions: &[String]) -> HashSet<String> {
    let mut idle = HashSet::new();
    if sessions.is_empty() {
        return idle;
    }
    let Ok(mut server) = connect(home).await else {
        return idle;
    };
    let Ok(mut candidates) = loaded(&mut server).await else {
        return idle;
    };
    for sid in sessions {
        if candidates.remove(sid) && require_idle(&mut server, sid).await.is_ok() {
            idle.insert(sid.clone());
        }
    }
    idle
}

async fn latest_turn(server: &mut Connection, sid: &str, view: &str) -> Option<Value> {
    let mut response = server
        .exchange(
            "thread/turns/list",
            json!({"threadId":sid,"limit":1,"sortDirection":"desc","itemsView":view}),
        )
        .await
        .ok()?;
    let turns = response
        .get_mut("result")?
        .get_mut("data")?
        .as_array_mut()?;
    if turns.len() != 1 {
        return None;
    }
    turns
        .pop()
        .filter(|turn| turn.get("threadId").is_none_or(|id| id == sid))
}

async fn preflight(
    server: &mut Connection,
    sid: &str,
) -> Result<(String, Option<PathBuf>), SubmitOutcome> {
    if !loaded(server).await?.contains(sid) {
        return Err(SubmitOutcome::Unloaded);
    }
    let path = require_idle(server, sid).await?;
    let previous = latest_turn(server, sid, "notLoaded")
        .await
        .ok_or(SubmitOutcome::Unavailable)?;
    match previous["status"].as_str() {
        Some("completed" | "failed" | "interrupted") => (),
        Some("inProgress") => return Err(SubmitOutcome::Working),
        _ => return Err(SubmitOutcome::Rejected),
    }
    previous["id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .map(|id| (id.to_owned(), path))
        .ok_or(SubmitOutcome::Rejected)
}

fn rollout_path(home: &Path, sid: &str, path: &Path) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }
    let path = path.canonicalize().ok()?;
    if !path.starts_with(home.canonicalize().ok()?.join("sessions")) {
        return None;
    }
    let metadata = path.metadata().ok()?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return None;
    }
    // Codex uses rollout-<19-character timestamp>-<thread>[_<rollout>].jsonl.
    let ids = path
        .file_name()?
        .to_str()?
        .strip_prefix("rollout-")?
        .strip_suffix(".jsonl")?
        .get(19..)?
        .strip_prefix('-')?;
    let thread_id = ids.split_once('_').map_or(ids, |(thread, _)| thread);
    (thread_id == sid).then_some(path)
}

#[cfg(target_os = "macos")]
struct WatchedRollout {
    queue: Kqueue,
    // EVFILT_VNODE observes this descriptor until it closes.
    _file: std::fs::File,
}

enum RolloutChanges {
    #[cfg(target_os = "macos")]
    File(Arc<WatchedRollout>),
    #[cfg(test)]
    Synthetic(tokio::sync::mpsc::Receiver<()>),
}

impl RolloutChanges {
    /// A write only wakes the verifier. The app-server provides all delivery evidence.
    async fn changed(&mut self, deadline: Instant) -> bool {
        match self {
            #[cfg(target_os = "macos")]
            Self::File(watch) => {
                let watch = Arc::clone(watch);
                // Bound the kernel wait itself even if the caller cancels the future.
                tokio::task::spawn_blocking(move || {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    !remaining.is_zero()
                        && watch
                            .queue
                            .wait(Some(remaining))
                            .is_ok_and(|events| events == [Ready::FileChanged])
                })
                .await
                .unwrap_or(false)
            }
            #[cfg(test)]
            Self::Synthetic(rx) => Instant::now() < deadline && rx.recv().await.is_some(),
        }
    }
}

// Codex keeps its writer open across turns. FSEvents can miss those appends.
#[cfg(target_os = "macos")]
fn watch_rollout(path: PathBuf) -> Option<RolloutChanges> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;

    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_EVTONLY | libc::O_NOFOLLOW)
        .open(path)
        .ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return None;
    }
    let queue = Kqueue::new().ok()?;
    queue.watch_file(file.as_raw_fd()).ok()?;
    Some(RolloutChanges::File(Arc::new(WatchedRollout {
        queue,
        _file: file,
    })))
}

#[cfg(all(test, not(target_os = "macos")))]
fn watch_rollout(_path: PathBuf) -> Option<RolloutChanges> {
    None
}

pub(crate) async fn submit_idle(
    home: &Path,
    sid: &str,
    body: &str,
    still_allowed: impl FnOnce() -> bool,
) -> SubmitOutcome {
    if sid.is_empty() || body.trim().is_empty() {
        return SubmitOutcome::Rejected;
    }
    let mut server = match connect(home).await {
        Ok(server) => server,
        Err(reason) => return reason,
    };
    let (previous, path) = match preflight(&mut server, sid).await {
        Ok(previous) => previous,
        Err(reason) => return reason,
    };
    // Register before sending so a write racing the acknowledgement is retained.
    let watch = path
        .as_deref()
        .and_then(|path| rollout_path(home, sid, path))
        .and_then(watch_rollout);
    submit_once(&mut server, sid, body, &previous, still_allowed, watch).await
}

async fn submit_once(
    server: &mut Connection,
    sid: &str,
    body: &str,
    previous: &str,
    still_allowed: impl FnOnce() -> bool,
    mut changes: Option<RolloutChanges>,
) -> SubmitOutcome {
    let input_id = uuid::Uuid::new_v4().to_string();
    let params = json!({
        "threadId":sid, "clientUserMessageId":input_id,
        "input":[{"type":"text","text":body,"text_elements":[]}],
    });
    if !still_allowed() {
        return SubmitOutcome::Rejected;
    }
    let Ok(response) = server.exchange("turn/start", params).await else {
        return SubmitOutcome::Unknown;
    };
    if let Some(error) = response.get("error") {
        // Only explicit, pre-admission protocol errors establish non-delivery.
        return match error["code"].as_i64() {
            Some(-32602..=-32600 | -32001) => SubmitOutcome::Rejected,
            _ => SubmitOutcome::Unknown,
        };
    }
    let submitted = &response["result"]["turn"];
    if submitted.get("threadId").is_some_and(|id| id != sid) {
        return SubmitOutcome::Unknown;
    }
    let Some(turn_id) = submitted["id"].as_str() else {
        return SubmitOutcome::Unknown;
    };
    if turn_id.is_empty() || turn_id == previous {
        return SubmitOutcome::Unknown;
    }
    // Both a start and a steer return an in-progress turn. The server can still
    // show the previous turn or empty items across several rollout writes.
    let deadline = Instant::now() + REQUEST_TIMEOUT;
    tokio::time::timeout_at(deadline, async {
        loop {
            if let Some(watch) = &mut changes {
                if !watch.changed(deadline).await {
                    return SubmitOutcome::Unknown;
                }
            }
            let Some(turn) = latest_turn(server, sid, "full").await else {
                return SubmitOutcome::Unknown;
            };
            if turn["id"] == turn_id && turn["itemsView"] == "full" {
                let outcome = classify_input(&turn, &input_id);
                if outcome != SubmitOutcome::Unknown {
                    return outcome;
                }
            }
            // With no usable file watch, allow exactly one immediate read.
            if changes.is_none() {
                return SubmitOutcome::Unknown;
            }
        }
    })
    .await
    .unwrap_or(SubmitOutcome::Unknown)
}

fn classify_input(turn: &Value, input_id: &str) -> SubmitOutcome {
    let Some(items) = turn["items"].as_array() else {
        return SubmitOutcome::Unknown;
    };
    let mut position = SubmitOutcome::Started;
    let mut outcome = None;
    for item in items {
        let Some(kind) = item["type"].as_str() else {
            return SubmitOutcome::Unknown;
        };
        if kind == "userMessage" {
            if item["clientId"] == input_id && outcome.replace(position).is_some() {
                return SubmitOutcome::Unknown;
            }
            position = SubmitOutcome::Interjected;
        } else if position == SubmitOutcome::Started {
            // An autonomous turn can already be running without a user item.
            // The first user message alone cannot prove that it started that work.
            position = SubmitOutcome::Unknown;
        }
    }
    outcome.unwrap_or(SubmitOutcome::Unknown)
}

#[cfg(test)]
#[path = "idle_tests.rs"]
mod tests;
