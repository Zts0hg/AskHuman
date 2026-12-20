//! Short-lived connections to the local server that already owns the requested thread.
//! This path never resumes a thread or installs a listener for the new turn.

use std::collections::HashSet;
use std::path::Path;

use serde_json::{json, Value};

use super::Connection;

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

async fn require_idle(server: &mut Connection, sid: &str) -> Result<(), SubmitOutcome> {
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
        Some("idle") => Ok(()),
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

async fn preflight(server: &mut Connection, sid: &str) -> Result<String, SubmitOutcome> {
    if !loaded(server).await?.contains(sid) {
        return Err(SubmitOutcome::Unloaded);
    }
    require_idle(server, sid).await?;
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
        .map(str::to_owned)
        .ok_or(SubmitOutcome::Rejected)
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
    let previous = match preflight(&mut server, sid).await {
        Ok(previous) => previous,
        Err(reason) => return reason,
    };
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
    // Both a start and a steer return an in-progress turn. Read its actual
    // user items once, without ever retrying an ambiguous submission.
    let Some(turn) = latest_turn(&mut server, sid, "full").await else {
        return SubmitOutcome::Unknown;
    };
    if turn["id"] != turn_id || turn["itemsView"] != "full" {
        return SubmitOutcome::Unknown;
    }
    classify_input(&turn, &input_id)
}

fn classify_input(turn: &Value, input_id: &str) -> SubmitOutcome {
    let Some(items) = turn["items"].as_array() else {
        return SubmitOutcome::Unknown;
    };
    let mut position = SubmitOutcome::Started;
    let mut outcome = SubmitOutcome::Unknown;
    for item in items {
        let Some(kind) = item["type"].as_str() else {
            return SubmitOutcome::Unknown;
        };
        if kind == "userMessage" {
            if item["clientId"] == input_id {
                if outcome != SubmitOutcome::Unknown {
                    return SubmitOutcome::Unknown;
                }
                outcome = position;
            }
            position = SubmitOutcome::Interjected;
        }
    }
    outcome
}

#[cfg(test)]
#[path = "idle_tests.rs"]
mod tests;
