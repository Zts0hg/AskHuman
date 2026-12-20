use super::*;
use futures_util::{SinkExt, StreamExt};
use tempfile::TempDir;
use tokio::net::UnixListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

const BODY: &str = "Continue\n\n下一步";
const SID: &str = "cli";
type Step = (&'static str, Value);

fn loaded() -> Step {
    (
        "thread/loaded/list",
        json!({"data":[SID], "nextCursor":null}),
    )
}

fn metadata() -> Step {
    (
        "thread/read",
        json!({"thread":{
            "id":SID, "originator":"codex-tui", "source":"vscode", "status":{"type":"idle"}
        }}),
    )
}

fn previous() -> Step {
    (
        "thread/turns/list",
        json!({"data":[{"id":"previous","status":"completed"}]}),
    )
}

fn submitted() -> Step {
    (
        "turn/start",
        json!({"turn":{"id":"new","status":"inProgress"}}),
    )
}

fn history(items: Value) -> Step {
    (
        "thread/turns/list",
        json!({"data":[{
            "id":"new","status":"inProgress","itemsView":"full","items":items
        }]}),
    )
}

fn ours() -> Value {
    json!({"type":"userMessage","clientId":"$input","content":[{"type":"text","text":BODY}]})
}

/// Replay precisely one exchange. Any extra requests (including a retry) fail the test.
fn fixture(steps: Vec<Step>) -> (TempDir, JoinHandle<()>) {
    fixture_with_changes(steps, None)
}

fn fixture_with_changes(
    steps: Vec<Step>,
    changes: Option<mpsc::Sender<()>>,
) -> (TempDir, JoinHandle<()>) {
    let home = tempfile::tempdir_in("/tmp").unwrap();
    let control = home.path().join("app-server-control");
    std::fs::create_dir(&control).unwrap();
    let server = UnixListener::bind(control.join("app-server-control.sock")).unwrap();
    let handle = tokio::spawn(async move {
        let (socket, _) = server.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        let mut input = Value::Null;
        let mut cursor = Value::Null;
        let mut steps = std::collections::VecDeque::<Step>::from(steps);
        steps.push_front(("initialized", Value::Null));
        steps.push_front(("initialize", json!({"userAgent":"codex/0.177.4"})));
        while let Some((method, mut result)) = steps.pop_front() {
            let frame = ws.next().await.unwrap().unwrap();
            let request: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            assert_eq!(request["method"], method);
            let params = &request["params"];
            match method {
                "initialized" => continue,
                "initialize" => (),
                "thread/loaded/list" => {
                    assert_eq!(params["cursor"], cursor);
                    cursor = result["nextCursor"].clone();
                }
                "thread/read" => assert_eq!(params, &json!({"threadId":SID,"includeTurns":false})),
                "thread/turns/list" => {
                    assert_eq!(params["threadId"], SID);
                    assert_eq!(params["sortDirection"], "desc");
                    if input.is_null() {
                        assert_eq!(params["itemsView"], "notLoaded");
                    } else {
                        assert_eq!(params["itemsView"], "full");
                        if let Some(items) = result["data"][0]["items"].as_array_mut() {
                            for item in items {
                                if item["clientId"] == "$input" {
                                    item["clientId"] = input.clone();
                                }
                            }
                        }
                    }
                }
                "turn/start" => {
                    assert!(input.is_null());
                    input = params["clientUserMessageId"].clone();
                    uuid::Uuid::parse_str(input.as_str().unwrap()).unwrap();
                    assert_eq!(
                        params,
                        &json!({
                            "threadId":SID, "clientUserMessageId":input,
                            "input":[{"type":"text","text":BODY,"text_elements":[]}]
                        })
                    );
                    if result.is_null() {
                        return;
                    }
                }
                other => panic!("unexpected method {other}"),
            }
            // The next write can precede the start acknowledgement or a stale read.
            if !input.is_null() && !steps.is_empty() {
                if let Some(tx) = &changes {
                    tx.try_send(()).unwrap();
                }
            }
            let response = if result.get("error").is_some() {
                json!({"id":request["id"],"error":result["error"]})
            } else {
                json!({"id":request["id"],"result":result})
            };
            ws.send(Message::Text(response.to_string().into()))
                .await
                .unwrap();
        }
        drop(changes);
        assert!(!matches!(ws.next().await, Some(Ok(Message::Text(_)))));
    });
    (home, handle)
}

#[tokio::test]
async fn confirm_only_on_rollout_changes_even_when_the_server_projection_lags() {
    for (items, expected) in [
        (json!([ours()]), SubmitOutcome::Started),
        (
            json!([{"type":"userMessage","clientId":"local"},ours()]),
            SubmitOutcome::Interjected,
        ),
        (json!([]), SubmitOutcome::Unknown),
    ] {
        let (tx, rx) = mpsc::channel(1);
        let (home, server) = fixture_with_changes(
            vec![
                submitted(),
                previous(),
                history(json!([])),
                history(json!([])),
                history(items),
            ],
            Some(tx),
        );
        let mut connection = connect(home.path()).await.unwrap();
        let result = submit_once(
            &mut connection,
            SID,
            BODY,
            "previous",
            || true,
            Some(RolloutChanges::Synthetic(rx)),
        )
        .await;
        drop(connection);
        server.await.unwrap();
        assert_eq!(result, expected);
    }
}

#[tokio::test]
async fn a_silent_watch_never_prompts_a_read_or_overrides_a_rejection() {
    for (reply, expected) in [
        (submitted(), SubmitOutcome::Unknown),
        (
            ("turn/start", json!({"error":{"code":-32602}})),
            SubmitOutcome::Rejected,
        ),
    ] {
        let (tx, rx) = mpsc::channel(1);
        let (home, server) = fixture_with_changes(vec![reply], Some(tx));
        let mut connection = connect(home.path()).await.unwrap();
        let result = submit_once(
            &mut connection,
            SID,
            BODY,
            "previous",
            || true,
            Some(RolloutChanges::Synthetic(rx)),
        )
        .await;
        drop(connection);
        server.await.unwrap();
        assert_eq!(result, expected);
    }
}

#[test]
fn watch_only_changes_to_the_exact_session_file_in_this_profile() {
    use std::os::unix::fs::symlink;

    let home = tempfile::tempdir().unwrap();
    let sessions = home.path().join("sessions/2026/01/02");
    std::fs::create_dir_all(&sessions).unwrap();
    let name = format!("rollout-2026-01-02T03-04-05-{SID}.jsonl");
    let file = sessions.join(&name);
    let other = home.path().join(&name);
    std::fs::write(&file, []).unwrap();
    std::fs::write(&other, []).unwrap();
    let path = rollout_path(home.path(), SID, &file).unwrap();
    assert_eq!(path, file.canonicalize().unwrap());
    assert!(rollout_path(home.path(), "other", &file).is_none());
    assert!(rollout_path(home.path(), SID, &other).is_none());
    assert!(rollout_path(home.path(), SID, Path::new(&name)).is_none());
    let link = sessions.join("alias");
    symlink(&other, &link).unwrap();
    assert!(rollout_path(home.path(), SID, &link).is_none());

    std::fs::hard_link(&file, sessions.join("alias-hard")).unwrap();
    assert!(rollout_path(home.path(), SID, &file).is_none());
}

#[cfg(target_os = "macos")]
#[test]
fn consecutive_rollout_appends_are_observed_without_closing_the_writer() {
    use std::io::Write;

    let home = tempfile::tempdir().unwrap();
    let sessions = home.path().join("sessions");
    std::fs::create_dir(&sessions).unwrap();
    let path = sessions.join(format!("rollout-2026-01-02T03-04-05-{SID}.jsonl"));
    let mut writer = std::fs::OpenOptions::new()
        .create_new(true)
        .append(true)
        .open(&path)
        .unwrap();
    let path = rollout_path(home.path(), SID, &path).unwrap();
    let Some(RolloutChanges::File(watch)) = watch_rollout(path) else {
        panic!("could not watch the rollout");
    };
    // A real recorder already holds the file open at registration. Both writes
    // precede the wait, as they can during the start acknowledgement and a read.
    for _ in 0..2 {
        writer.write_all(b"{}\n").unwrap();
        writer.flush().unwrap();
        assert_eq!(watch.queue.wait(None).unwrap(), [Ready::FileChanged]);
    }
    drop(writer);
}

async fn check(steps: Vec<Step>, expected: SubmitOutcome) {
    let (dir, server) = fixture(steps);
    let outcome = submit_idle(dir.path(), SID, BODY, || true).await;
    server.await.unwrap();
    assert_eq!(outcome, expected);
}

#[tokio::test]
async fn status_pages_once_and_requires_no_terminal_or_process() {
    let (dir, server) = fixture(vec![
        (
            "thread/loaded/list",
            json!({"data":["other"],"nextCursor":"more"}),
        ),
        loaded(),
        metadata(),
    ]);
    let ids = [SID.to_owned(), "unloaded".to_owned(), SID.to_owned()];
    assert_eq!(
        available_idle(dir.path(), &ids).await,
        HashSet::from([SID.to_owned()])
    );
    server.await.unwrap();
}

#[tokio::test]
async fn a_single_text_input_starts_a_new_turn_or_joins_the_local_turn() {
    let mut cli = metadata();
    cli.1["thread"]["source"] = json!("cli");
    check(
        vec![
            loaded(),
            cli,
            previous(),
            submitted(),
            history(json!([ours()])),
        ],
        SubmitOutcome::Started,
    )
    .await;
    check(
        vec![
            loaded(),
            metadata(),
            previous(),
            submitted(),
            history(json!([
                {"type":"userMessage","clientId":"local"},ours()
            ])),
        ],
        SubmitOutcome::Interjected,
    )
    .await;
}

#[tokio::test]
async fn stale_or_ineligible_threads_are_never_submitted() {
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    assert_eq!(
        submit_idle(dir.path(), SID, BODY, || true).await,
        SubmitOutcome::Unavailable
    );
    check(
        vec![("thread/loaded/list", json!({"data":[]}))],
        SubmitOutcome::Unloaded,
    )
    .await;
    for (field, value) in [
        ("id", json!("unrelated")),
        ("originator", json!("Codex Desktop")),
        ("source", json!({"subAgent":{"other":"test"}})),
        ("source", json!("exec")),
        ("parentThreadId", json!("parent")),
        ("status", json!({"type":"notLoaded"})),
    ] {
        let mut target = metadata();
        target.1["thread"][field] = value;
        check(vec![loaded(), target], SubmitOutcome::Unloaded).await;
    }
    let mut denied = metadata();
    denied.1["thread"]["canAcceptDirectInput"] = json!(false);
    check(vec![loaded(), denied], SubmitOutcome::Rejected).await;
    let mut running = previous();
    running.1["data"][0]["status"] = json!("inProgress");
    check(vec![loaded(), metadata(), running], SubmitOutcome::Working).await;
    for flags in [
        json!([]),
        json!(["waitingOnApproval"]),
        json!(["waitingOnUserInput"]),
    ] {
        let mut target = metadata();
        target.1["thread"]["status"] = json!({"type":"active","activeFlags":flags});
        check(vec![loaded(), target], SubmitOutcome::Working).await;
    }
    let (home, server) = fixture(vec![loaded(), metadata(), previous()]);
    assert_eq!(
        submit_idle(home.path(), SID, BODY, || false).await,
        SubmitOutcome::Rejected
    );
    server.await.unwrap();
}

#[tokio::test]
async fn never_retry_or_credit_an_unrelated_or_unproven_start() {
    let mut stale = history(json!([ours()]));
    stale.1["data"][0]["id"] = json!("unrelated");
    let mut partial = history(json!([ours()]));
    partial.1["data"][0]["itemsView"] = json!("summary");
    let mut wrong_thread = history(json!([ours()]));
    wrong_thread.1["data"][0]["threadId"] = json!("other");
    for evidence in [
        wrong_thread,
        history(json!([])),
        history(json!([{"type":"userMessage","clientId":"other"}])),
        history(json!([{"type":"userMessage","content":[{"type":"text","text":BODY}]}])),
        history(json!([ours(), ours()])),
        history(json!([{"type":"agentMessage","text":"prior work"},ours()])),
        history(json!([{"type":"commandExecution"},ours()])),
        stale,
        partial,
    ] {
        check(
            vec![loaded(), metadata(), previous(), submitted(), evidence],
            SubmitOutcome::Unknown,
        )
        .await;
    }
    for result in [
        Value::Null,
        json!({"queuedSubmission":{"id":"q"}}),
        json!({"turn":{"id":"previous","status":"inProgress"}}),
        json!({"turn":{"id":"new","status":"inProgress","threadId":"other"}}),
        json!({"error":{"code":-32603,"message":"internal"}}),
    ] {
        check(
            vec![loaded(), metadata(), previous(), ("turn/start", result)],
            SubmitOutcome::Unknown,
        )
        .await;
    }
    check(
        vec![
            loaded(),
            metadata(),
            previous(),
            (
                "turn/start",
                json!({"error":{"code":-32602,"message":"invalid"}}),
            ),
        ],
        SubmitOutcome::Rejected,
    )
    .await;
}
