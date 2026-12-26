//! GUI, tray, and Agent subscriptions plus Interject composer and hold connections.

use super::*;
use crate::agents::interject::{InterjectDelivery, WaitOutcome};
use tokio::sync::oneshot;

/// What the tray lists for a request held on another Mac: the preview that Mac made of it, else the title of its
/// session, cut as short as the preview of a request on this Mac, so one submenu does not mix two widths. A Mac that
/// predates the preview rule sends its first line with the Markdown marks still on, and the rule takes them off.
fn remote_tray_preview(preview: &str, session_title: Option<&str>) -> String {
    let max = crate::daemon::request::TRAY_PREVIEW_MAX_CHARS;
    if preview.trim().is_empty() {
        crate::preview_line::preview_line(session_title.unwrap_or(""), max)
    } else {
        crate::preview_line::clip_peer_line(preview, max)
    }
}

/// 是否有状态窗口在订阅。
pub(super) fn has_agent_subs(state: &Arc<ServerState>) -> bool {
    state
        .agent_subs
        .lock()
        .map(|s| !s.is_empty())
        .unwrap_or(false)
}

/// 构造给状态窗口的 agent 全量快照：注册表 snapshot + 注入插话「待送达」徽标
/// （`pendingInterject: true`，spec agent-interject D7）与在途提问的 `waitingRequestId`
/// （spec gui-agent-console C7/R2）；IM /status 等其它 snapshot 消费方不注入。
pub(super) fn agents_snapshot_for_gui(state: &Arc<ServerState>) -> serde_json::Value {
    let mut snap = state.agents.snapshot();
    let pending = state.interject.pending_sessions();
    let waiting = state.registry.in_flight_agent_requests();
    if !pending.is_empty() || !waiting.is_empty() {
        if let Some(arr) = snap.as_array_mut() {
            for rec in arr.iter_mut() {
                let sid = rec
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if sid.is_empty() {
                    continue;
                }
                if pending.iter().any(|p| p == &sid)
                    && state
                        .interject
                        .pending_for(&sid, QueueScope::for_name(rec["kind"].as_str()))
                        > 0
                {
                    if let Some(obj) = rec.as_object_mut() {
                        obj.insert("pendingInterject".to_string(), serde_json::json!(true));
                    }
                }
                if let Some((_, rid, preview)) = waiting.iter().find(|(s, _, _)| s == &sid) {
                    if let Some(obj) = rec.as_object_mut() {
                        obj.insert("waitingRequestId".to_string(), serde_json::json!(rid));
                        if !preview.is_empty() {
                            obj.insert("waitingPreview".to_string(), serde_json::json!(preview));
                        }
                    }
                }
            }
        }
    }
    snap
}

/// Annotate the console snapshot with native continuation capabilities for idle and ended sessions.
/// The phone derives its canInterject field from the same capability check.
pub(super) fn agents_snapshot_for_console(state: &Arc<ServerState>) -> serde_json::Value {
    let mut snap = agents_snapshot_for_gui(state);
    super::agent_control::mark_messageable(state, &mut snap, &super::agent_control::cached_chat);
    snap
}

pub(super) fn console_state_v7(state: &Arc<ServerState>) -> ipc::DesktopEvent {
    console_state_with_local(
        state,
        agents_snapshot_for_console(state),
        away_for_frame(state),
    )
}

fn console_state_with_local(
    state: &Arc<ServerState>,
    agents: serde_json::Value,
    away: Option<crate::daemon::away::AwaySnapshot>,
) -> ipc::DesktopEvent {
    static NAME: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let connected = ios_gateway(state).is_some_and(|g| g.broker_connected());
    let mut hosts = state.remote.hosts(connected);
    let local_cfg = state.config_snapshot();
    let local_name = {
        let configured = local_cfg.channels.ios.mac_name.trim();
        if configured.is_empty() {
            NAME.get_or_init(ios::computer_name).clone()
        } else {
            configured.to_string()
        }
    };
    let local_icon = Some(local_cfg.channels.ios.effective_mac_icon().to_string());
    hosts.insert(
        0,
        ipc::ConsoleHost {
            host_id: "local".into(),
            host_name: local_name,
            host_icon: local_icon,
            online: true,
            agents,
            away: away.map(|a| serde_json::json!(a)),
            receive_paused: false,
            broker_connected: connected,
            epoch: Some(state.started_at.to_string()),
            caps: Some(ios::desktop_caps()),
            recent_projects: state
                .registry
                .in_flight_projects()
                .into_iter()
                .map(|key| {
                    let name = crate::project::display_name(&key);
                    crate::ios::wire::ProjectRef {
                        key,
                        name,
                        repo: None,
                    }
                })
                .collect(),
        },
    );
    ipc::DesktopEvent::ConsoleState { hosts }
}

/// 向所有状态窗口推送一次 agent 全量快照（顺带剔除已断开的发送端）。
/// agent 忙闲变化也影响菜单栏状态，故顺带刷新 TrayState。
pub(super) fn broadcast_agents_state(state: &Arc<ServerState>) {
    if !has_agent_subs(state) {
        return ios_multiplex::RemoteBridge::publish_hosts(state);
    }
    // Share this broadcast's local picture only. New connections always get a fresh snapshot.
    let agents = agents_snapshot_for_console(state);
    let away = away_for_frame(state);
    if let Ok(mut subs) = state.agent_subs.lock() {
        subs.retain(|tx| {
            tx.send(ServerMsg::AgentsState {
                agents: agents.clone(),
                away: away.clone(),
            })
            .is_ok()
        });
    }
    ios_multiplex::RemoteBridge::publish_hosts_with(state, || {
        console_state_with_local(state, agents, away)
    });
}

/// 状态窗口订阅连接：注册发送端、立即推一次快照，随后专用写任务持续推送；读端接收
/// `AgentsFocus`（控制台焦点会话，spec gui-agent-console C8）并探测断开。
/// 该连接保持期间计入 `active`（连同「工作中」agent 一起阻止 daemon 闲退，spec D18）。
pub(super) async fn handle_agents_sub(mut reader: Reader, w: Writer, state: &Arc<ServerState>) {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ServerMsg>();
    let mut w = w;
    let writer = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ipc::write_msg(&mut w, &msg).await.is_err() {
                break;
            }
        }
    });
    // 注册订阅端并立即推一次当前快照。
    if let Ok(mut subs) = state.agent_subs.lock() {
        subs.push(tx.clone());
    }
    let _ = tx.send(ServerMsg::AgentsState {
        agents: agents_snapshot_for_console(state),
        away: away_for_frame(state),
    });

    // 读循环：焦点会话更新 + 断开探测（其它消息忽略）。
    loop {
        match ipc::read_msg::<_, ClientMsg>(&mut reader).await {
            Ok(Some(ClientMsg::AgentsFocus { session_id })) => {
                set_gui_focus(state, &tx, session_id, None);
                // 引擎即醒：焦点帧首拍立即推（last_sig 为空必然与新帧不同）。
                state.watch.notify.notify_one();
            }
            Ok(Some(_)) => {}
            Ok(None) | Err(_) => break, // 关窗 / 宿主崩溃：连接断开。
        }
    }

    // 收尾：从订阅表与焦点表移除本端（按指针标识），结束写任务。
    if let Ok(mut subs) = state.agent_subs.lock() {
        subs.retain(|s| !s.same_channel(&tx));
    }
    if let Ok(mut focus) = state.gui_focus.lock() {
        focus.retain(|f| !f.tx.same_channel(&tx));
    }
    drop(tx);
    let _ = writer.await;
}

/// 更新某订阅者的焦点会话（None＝取消）。同一订阅者重设焦点就地替换并重置签名
/// （切换会话后首帧必推）。
pub(super) fn set_gui_focus(
    state: &Arc<ServerState>,
    tx: &tokio::sync::mpsc::UnboundedSender<ServerMsg>,
    session_id: Option<String>,
    desktop: Option<(String, u64)>,
) {
    let Ok(mut focus) = state.gui_focus.lock() else {
        return;
    };
    focus.retain(|f| !f.tx.same_channel(tx));
    if let Some(sid) = session_id.filter(|s| !s.is_empty()) {
        focus.push(GuiFocusEntry {
            desktop,
            tx: tx.clone(),
            session_id: sid,
            last_sig: String::new(),
            working: true, // 首拍前保守按工作中取 2s 节奏，首帧后校正。
        });
    }
}

/// 是否有菜单栏宿主在订阅 TrayState。
pub(super) fn has_tray_subs(state: &Arc<ServerState>) -> bool {
    state
        .tray_subs
        .lock()
        .map(|s| !s.is_empty())
        .unwrap_or(false)
}

/// Keep the position of the first pending member and the preview and focus target of the
/// displayed member. Until the popup provides a row with a live face, leave its entries alone.
fn fold_pending_rows(pending: &mut Vec<ipc::PendingRequestInfo>, rows: &[Vec<String>]) {
    if rows.is_empty() {
        return;
    }
    let by_id: std::collections::HashMap<_, _> = pending
        .iter()
        .map(|entry| (entry.id.as_str(), entry))
        .collect();
    let mut faces = std::collections::HashMap::new();
    for row in rows {
        if let Some(face) = row.last().and_then(|id| by_id.get(id.as_str())) {
            for id in row {
                faces.insert(id.as_str(), *face);
            }
        }
    }
    let mut seen = std::collections::HashSet::new();
    *pending = pending
        .iter()
        .filter_map(|entry| {
            let face = faces.get(entry.id.as_str()).copied().unwrap_or(entry);
            seen.insert(&face.id).then(|| face.clone())
        })
        .collect();
}

/// 构造一帧整合的 `TrayState`（含 IM 连接、agent 忙闲、更新态）。
pub(super) fn build_tray_state(state: &Arc<ServerState>) -> ServerMsg {
    let u = { state.update.lock().unwrap().clone() };
    // Agent 子菜单摘要（spec agent-interject D7）：注册表活动会话 + 插话「待送达」标记。
    let mut agents = state.agents.tray_agent_infos();
    let pending_ij = state.interject.pending_sessions();
    // Away mode and mute: the picture for the icon, the menu group and each Agent's two toggles.
    let away_picture = away_snapshot(state);
    for a in agents.iter_mut() {
        if pending_ij.iter().any(|p| p == &a.session_id)
            && state
                .interject
                .pending_for(&a.session_id, QueueScope::for_name(Some(&a.kind)))
                > 0
        {
            a.pending_interject = true;
        }
        a.mode = away_picture
            .session_mode(&crate::daemon::away::sid_key(&a.session_id))
            .map(|mode| mode.as_str().to_string());
    }
    let mut pending_requests = state.registry.pending_infos();
    let mut mirrors = state.registry.mirrors();
    mirrors.sort_by_key(|e| e.sequence);
    for entry in mirrors {
        if !entry.held.load(Ordering::SeqCst) {
            continue;
        }
        let mirror = entry.mirror.lock().unwrap();
        let preview = if let Some(line) = mirror
            .view
            .as_ref()
            .map(crate::ios::gateway::requests::preview_of)
            .filter(|s| !s.is_empty())
        {
            crate::preview_line::clip(&line, crate::daemon::request::TRAY_PREVIEW_MAX_CHARS)
        } else {
            remote_tray_preview(
                &mirror.summary.preview,
                mirror.summary.session_title.as_deref(),
            )
        };
        pending_requests.push(ipc::PendingRequestInfo {
            id: entry.request.ui_key.clone(),
            preview,
            escalated: mirror.summary.escalated,
            agent_kind: (!mirror.summary.agent.kind.is_empty())
                .then(|| mirror.summary.agent.kind.clone()),
            agent_ask: false,
            host_id: Some(entry.request.target_host.clone()),
            host_name: Some(mirror.host_name.clone()),
        });
    }
    let mut mac_peers = state.remote.tray_peers();
    mac_peers.sort_by(|a, b| {
        a.name
            .to_lowercase()
            .cmp(&b.name.to_lowercase())
            .then_with(|| a.host_id.cmp(&b.host_id))
    });
    let (popup_host_adopted, popup_host_reloadable, inbox_pinned) = {
        let host = state.popup_inbox.lock().unwrap();
        fold_pending_rows(&mut pending_requests, &host.folded_rows);
        (
            host.adopted(),
            host.reloadable(),
            host.inbox_pinned && host.sender().is_some(),
        )
    };
    ServerMsg::TrayState {
        running: true,
        version: version(),
        uptime_secs: now_secs().saturating_sub(state.started_at),
        // The icon and menu count the same local and remote rows, including held cards.
        active_requests: pending_requests.len(),
        im_connections: active_im_connections(state),
        draining: state.draining.load(Ordering::SeqCst),
        agents_working: state.agents.working_count(),
        agents_idle: state.agents.idle_count(),
        update_available: u.available,
        update_latest: u.latest_version,
        pending: u.pending,
        pending_requests,
        agents,
        channel_issues: channel_issue_infos(),
        away: (!away_picture.is_empty()).then_some(away_picture),
        mac_peers,
        popup_host_adopted,
        popup_host_reloadable,
        inbox_pinned,
    }
}

/// 渠道健康表快照 → IPC 摘要（R7）。
pub(super) fn channel_issue_infos() -> Vec<ipc::ChannelIssueInfo> {
    crate::channels::health::snapshot()
        .into_iter()
        .map(|i| ipc::ChannelIssueInfo {
            channel: i.channel,
            message: i.message,
            at_ms: i.at_ms,
        })
        .collect()
}

/// 向所有菜单栏宿主推送一帧 `TrayState`（顺带剔除已断开的发送端）。
/// 本函数被大量同步调用点引用，构造与发送放进一个 spawn 的任务里，不占用调用点的执行；
/// 无订阅者时早退（廉价）。
pub(super) fn broadcast_tray_state(state: &Arc<ServerState>) {
    if !has_tray_subs(state) {
        return;
    }
    let state = state.clone();
    tokio::spawn(async move {
        let msg = build_tray_state(&state);
        if let Ok(mut subs) = state.tray_subs.lock() {
            subs.retain(|tx| tx.send(msg.clone()).is_ok());
        }
    });
}

/// 菜单栏宿主订阅连接（spec D10/D13）：注册发送端、立即推一帧，随后持续推送；读端探测断开。
///
/// **关键：非保活。** `handle_conn` 在连接建立时对 `active` 自增了 1；这里立即 `fetch_sub(1)`
/// 抵消，连接存续期间净占用为 0，再于退出前 `fetch_add(1)` 让 `handle_conn` 末尾的 `fetch_sub(1)`
/// 归零。配合空闲判定不引用 `tray_subs`，从而图标订阅**不会**把 daemon 续命（spec D5 核心）。
pub(super) async fn handle_tray_sub(mut reader: Reader, w: Writer, state: &Arc<ServerState>) {
    state.active.fetch_sub(1, Ordering::SeqCst);

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ServerMsg>();
    let mut w = w;
    let writer = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ipc::write_msg(&mut w, &msg).await.is_err() {
                break;
            }
        }
    });
    // 注册订阅端并立即推一帧当前状态。
    if let Ok(mut subs) = state.tray_subs.lock() {
        subs.push(tx.clone());
    }
    let _ = tx.send(build_tray_state(state));

    // 读端仅用于探测断开；宿主正常不发消息。
    wait_cli_eof(&mut reader).await;

    // 收尾：从订阅表移除本端，结束写任务，恢复 active 计数。
    if let Ok(mut subs) = state.tray_subs.lock() {
        subs.retain(|s| !s.same_channel(&tx));
    }
    drop(tx);
    let _ = writer.await;
    state.active.fetch_add(1, Ordering::SeqCst);
}

/// 插话提交的统一处理：覆盖队列（有等待 hook 时立即交付）→ 落盘 → 刷新徽标。
pub(super) fn interject_submit(
    state: &Arc<ServerState>,
    session_id: &str,
    scope: QueueScope,
    text: &str,
    attachments: Vec<crate::models::FileAttachment>,
) {
    state
        .interject
        .submit_for(session_id, scope, text, attachments);
    state.interject.persist();
    broadcast_agents_state(state);
}

/// 插话追加的统一处理：保留既有队列，追加一条消息；若有等待 hook 则立即交付。
pub(super) fn interject_append(
    state: &Arc<ServerState>,
    session_id: &str,
    text: &str,
    attachments: Vec<crate::models::FileAttachment>,
) {
    state.interject.append(session_id, text, attachments, None);
    state.interject.persist();
    broadcast_agents_state(state);
}

/// 插话 composer 窗口连接（spec agent-interject D7）：登记「composer 打开」（此后到来的
/// PreToolUse poll 挂起等待），同连接上处理提交/查询；**连接断开＝关闭**（放行所有等待 hook）。
///
/// **非保活**（同 `handle_tray_sub` 抵消法）：composer 可能开着放几个小时，不能借此续命 daemon。
pub(super) async fn handle_interject_composer(
    mut reader: Reader,
    mut w: Writer,
    state: &Arc<ServerState>,
    session_id: String,
) {
    state.active.fetch_sub(1, Ordering::SeqCst);
    state.interject.composer_opened(&session_id);

    loop {
        match ipc::read_msg::<_, ClientMsg>(&mut reader).await {
            Ok(Some(ClientMsg::InterjectSubmit {
                session_id: sid,
                text,
                attachments,
            })) => {
                interject_submit(
                    state,
                    &sid,
                    QueueScope::for_session_id(state, &sid),
                    &text,
                    attachments,
                );
            }
            Ok(Some(ClientMsg::InterjectClear { session_id: sid })) => {
                if state
                    .interject
                    .clear_for(&sid, QueueScope::for_session_id(state, &sid))
                {
                    state.interject.persist();
                    broadcast_agents_state(state);
                }
            }
            Ok(Some(ClientMsg::InterjectQuery { session_id: sid })) => {
                let scope = QueueScope::for_session_id(state, &sid);
                let (entries, text) = state.interject.view(&sid, scope, true);
                let _ = ipc::write_msg(
                    &mut w,
                    &ServerMsg::InterjectState {
                        text,
                        entries,
                        attachments: state.interject.attachments(&sid),
                    },
                )
                .await;
            }
            Ok(Some(_)) => {}
            Ok(None) | Err(_) => break, // 关窗 / 取消 / 宿主崩溃：连接断开即关闭。
        }
    }

    state.interject.composer_closed(&session_id);
    state.active.fetch_add(1, Ordering::SeqCst);
}

fn restore_held_interjection(
    state: &Arc<ServerState>,
    session_id: &str,
    delivery: InterjectDelivery,
    channels: Vec<String>,
) {
    state
        .interject
        .requeue_front(session_id, delivery, channels);
    state.interject.persist();
    broadcast_agents_state(state);
}

/// Stop new sends before checking whether a sender already transferred a batch.
/// A Feishu notification owns no entries. Dropping it leaves the original queue intact.
pub(super) fn close_interject_hold(
    state: &Arc<ServerState>,
    session_id: &str,
    mut rx: oneshot::Receiver<WaitOutcome>,
) {
    rx.close();
    if let Ok(WaitOutcome::Message(delivery)) = rx.try_recv() {
        restore_held_interjection(state, session_id, delivery, Vec::new());
    }
}

/// The first frame was Hold. Waiting for the second decision does not keep the daemon alive.
pub(super) async fn handle_interject_hold(
    mut reader: Reader,
    mut w: Writer,
    state: &Arc<ServerState>,
    session_id: String,
    mut rx: oneshot::Receiver<WaitOutcome>,
) {
    state.active.fetch_sub(1, Ordering::SeqCst);
    tokio::select! {
        // A hook that closed its write half may still be reading the decision.
        biased;
        outcome = &mut rx => {
            answer_interject_hold(state, &session_id, &mut w, outcome.unwrap_or(WaitOutcome::Release)).await;
        }
        _ = wait_cli_eof(&mut reader) => close_interject_hold(state, &session_id, rx),
    }
    state.active.fetch_add(1, Ordering::SeqCst);
}

async fn answer_interject_hold(
    state: &Arc<ServerState>,
    session_id: &str,
    w: &mut Writer,
    outcome: WaitOutcome,
) {
    use crate::ipc::InterjectAction;

    let (mut action, mut delivery, written): (_, _, Option<oneshot::Sender<()>>) = match outcome {
        WaitOutcome::Message(delivery) => (InterjectAction::Message, Some(delivery), None),
        WaitOutcome::Skip => (InterjectAction::Skip, None, None),
        WaitOutcome::Release => (InterjectAction::Release, None, None),
        #[cfg(target_os = "macos")]
        WaitOutcome::Feishu { id, turn, written } => {
            let (delivery, _) = super::take_with_receipts(state, session_id, || {
                state.interject.take_held_feishu(session_id, &id, turn)
            });
            match delivery {
                Some(batch) => (InterjectAction::Message, Some(batch), Some(written)),
                None => (InterjectAction::Release, None, None),
            }
        }
    };
    let restore = |batch| {
        let channels = if written.is_some() {
            vec!["feishu".into()]
        } else {
            Vec::new()
        };
        restore_held_interjection(state, session_id, batch, channels);
    };
    if let Some(batch) =
        delivery.take_if(|batch| !state.interject.checkpoint_hook(session_id, batch))
    {
        restore(batch);
        action = InterjectAction::Release;
    }
    let frame = ServerMsg::InterjectDecision {
        control: None,
        action,
        text: delivery
            .as_ref()
            .map(|d| d.text.clone())
            .unwrap_or_default(),
        attachments: delivery
            .as_ref()
            .map(|d| d.attachments.clone())
            .unwrap_or_default(),
        interjections: delivery
            .as_ref()
            .map(InterjectDelivery::interjections)
            .unwrap_or_default(),
    };
    let result = ipc::write_msg(w, &frame).await;
    let Some(delivery) = delivery else { return };
    if result.is_err() {
        restore(delivery);
    } else if let Some(written) = written {
        // The sender reports immediate delivery. Only queued messages get a read receipt.
        drop(delivery);
        state.interject.persist();
        broadcast_agents_state(state);
        let _ = written.send(());
    } else if delivery.has_note_reply() || delivery.has_numbered_feishu() {
        drop(delivery);
        state.interject.persist();
    }
}

#[cfg(test)]
mod hold_tests {
    use super::*;
    use crate::agents::interject::{InterjectStore, PollOutcome};
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    use tokio::io::duplex;

    #[tokio::test]
    async fn failed_hold_frame_closes_the_waiter_and_restores_an_in_flight_message() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        state.interject.composer_opened("s");
        let (hook, daemon) = duplex(1);
        let mut writer: Writer = Box::new(daemon);
        let mut answer = Box::pin(answer_interject_poll(&state, &mut writer, "s"));
        assert!(answer
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        // The waiter already owns the first message while its Hold frame is still blocked.
        state.interject.submit("s", "first", vec![]);
        assert_eq!(state.interject.pending_count("s"), 0);
        state.interject.append("s", "next", vec![], None);
        drop(hook);
        assert!(matches!(answer.await, Some(Control::Closed)));
        assert_eq!(state.interject.full_text("s"), "first\n\nnext");
        let disk = InterjectStore::load_from(&dir.path().join("interject.json"));
        assert_eq!(disk.snapshot("s"), state.interject.snapshot("s"));
    }

    #[tokio::test]
    async fn eof_restores_a_message_sent_while_reading_the_disconnect() {
        // Make the send win just before the EOF branch closes its receiver.
        struct SubmitOnEof(Arc<ServerState>);
        impl tokio::io::AsyncRead for SubmitOnEof {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _: &mut Context<'_>,
                _: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                self.0.interject.submit("s", "original", vec![]);
                Poll::Ready(Ok(()))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        state.interject.composer_opened("s");
        let PollOutcome::Hold(rx) = state.interject.poll("s") else {
            panic!("expected a held hook")
        };
        let reader = Box::new(BufReader::new(SubmitOnEof(state.clone())));
        handle_interject_hold(reader, Box::new(tokio::io::sink()), &state, "s".into(), rx).await;
        assert_eq!(state.interject.full_text("s"), "original");
        assert_eq!(state.active.load(Ordering::SeqCst), 1);
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn evicted_numbered_input_survives_restart_before_the_first_tool_report() {
        use crate::agents::result::Observation;

        let sid = "evicted-cli";
        let poll = |state: &Arc<ServerState>| {
            let report = Observation {
                turn_id: Some("next-turn".into()),
                tool_started: true,
                ..Default::default()
            };
            state
                .agents
                .with_codex_poll(sid, &report, |turn, _| {
                    take_with_receipts(state, sid, || state.interject.poll_for_turn(sid, turn))
                })
                .unwrap()
        };
        for interrupted in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let state = test_state(dir.path());
            let agents = &state.agents;
            agents.apply_event(
                AgentKind::Codex,
                LifecycleEvent::TurnStart,
                sid,
                None,
                None,
                1,
            );
            agents
                .with_codex_work(sid, || {
                    state.interject.append_feishu(sid, "queued", "owner")
                })
                .unwrap();
            state.interject.persist();
            agents.apply_event(
                AgentKind::Codex,
                LifecycleEvent::TurnEnd,
                sid,
                None,
                None,
                2,
            );
            assert!(agents.ttl_sweep());
            for i in 0..10 {
                agents.apply_event(
                    AgentKind::Claude,
                    LifecycleEvent::SessionEnd,
                    &format!("later-{i}"),
                    None,
                    None,
                    0,
                );
            }
            assert!(!agents.knows_session(AgentKind::Codex, sid));
            assert!(agents.begin_codex_check(sid).is_some());
            assert!(!agents.prune_interjections(&state.interject));
            if interrupted {
                // Stop inside the first frame, before applying the activity to the registry.
                let (_hook, daemon) = duplex(1);
                let mut writer: Writer = Box::new(daemon);
                let mut answer = std::pin::pin!(answer_interject_batch(
                    &state,
                    &mut writer,
                    sid,
                    poll(&state),
                ));
                assert!(answer
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending());
                assert_eq!(state.interject.pending_count(sid), 0);
                state.interject.persist();
            }
            drop(state);

            // The evicted CLI was absent from both persisted registry lists.
            let restarted = test_state(dir.path());
            let path = dir.path().join("interject.json");
            assert!(restarted.agents.begin_codex_check(sid).is_none());
            assert!(!restarted.agents.prune_interjections(&restarted.interject));
            restarted.interject.persist();
            let expected = restarted.interject.snapshot(sid);
            let batch = poll(&restarted);
            assert!(!restarted.agents.prune_interjections(&restarted.interject));
            restarted.interject.persist();
            assert_eq!(InterjectStore::load_from(&path).snapshot(sid), expected);
            assert!(restarted.agents.begin_codex_check(sid).is_none());
            let (hook, daemon) = duplex(4096);
            let mut writer: Writer = Box::new(daemon);
            let mut reader = BufReader::new(hook);
            let (_, frame) = tokio::join!(
                answer_interject_batch(&restarted, &mut writer, sid, batch),
                ipc::read_msg(&mut reader)
            );
            let Some(ServerMsg::InterjectDecision { action, text, .. }) = frame.unwrap() else {
                panic!("expected an interjection decision")
            };
            assert_eq!(action, ipc::InterjectAction::Message);
            if interrupted {
                assert!(text.starts_with("queued\n[AskHuman recovery]"));
                assert_eq!(text.matches("[AskHuman recovery]").count(), 1);
            } else {
                assert_eq!(text, "queued");
            }
            assert_eq!(InterjectStore::load_from(&path).pending_count(sid), 0);
        }
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn ended_turn_releases_the_hook_without_consuming_its_feishu_notification() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        state.interject.composer_opened("s");
        let turn = Arc::new(());
        let PollOutcome::Hold(rx) = state.interject.poll_for_turn("s", Arc::downgrade(&turn))
        else {
            panic!("expected a held hook")
        };
        let (_, written) = state.interject.append_feishu("s", "queued", "scope");
        let original = state.interject.snapshot("s");
        drop(turn);
        let (hook, daemon) = duplex(4096);
        let (reader, writer) = tokio::io::split(daemon);
        handle_interject_hold(
            Box::new(BufReader::new(reader)),
            Box::new(writer),
            &state,
            "s".into(),
            rx,
        )
        .await;
        assert!(matches!(
            ipc::read_msg(&mut BufReader::new(hook)).await.unwrap(),
            Some(ServerMsg::InterjectDecision {
                action: ipc::InterjectAction::Release,
                ..
            })
        ));
        assert!(written.unwrap().await.is_err());
        assert_eq!(state.interject.snapshot("s"), original);
        assert!(state.interject_receipt_trace.lock().unwrap().is_empty());
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn failed_numbered_checkpoints_release_both_hooks_without_acknowledging() {
        use crate::ipc::InterjectAction;
        for held in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let state = test_state(dir.path());
            let path = dir.path().join("interject.json");
            std::fs::create_dir(&path).unwrap();
            let (hook, daemon) = duplex(4096);
            let mut writer: Writer = Box::new(daemon);
            let expected = if held {
                state.interject.composer_opened("s");
                let turn_guard = Arc::new(());
                let PollOutcome::Hold(mut rx) = state
                    .interject
                    .poll_for_turn("s", Arc::downgrade(&turn_guard))
                else {
                    panic!()
                };
                let (_, written) = state.interject.append_feishu("s", "first", "owner");
                answer_interject_hold(&state, "s", &mut writer, rx.try_recv().unwrap()).await;
                assert!(written.unwrap().await.is_err());
                InterjectAction::Release
            } else {
                state.interject.append_feishu("s", "first", "owner");
                let batch = take_with_receipts(&state, "s", || state.interject.poll_codex("s"));
                assert!(answer_interject_batch(&state, &mut writer, "s", batch)
                    .await
                    .is_none());
                InterjectAction::None
            };
            assert!(matches!(
                ipc::read_msg(&mut BufReader::new(hook)).await.unwrap(),
                Some(ServerMsg::InterjectDecision { action, text, interjections, .. })
                    if action == expected && text.is_empty() && interjections.is_empty()
            ));
            assert!(state.interject_receipt_trace.lock().unwrap().is_empty());
            std::fs::remove_dir(&path).unwrap();
            state.interject.persist();
            let batch = InterjectStore::load_from(&path)
                .take_idle_feishu("s", "owner")
                .unwrap()
                .unwrap();
            assert_eq!(batch.text, "first");
        }
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn held_feishu_acknowledges_only_a_complete_second_frame() {
        use crate::ipc::InterjectAction;
        use tokio::io::AsyncWriteExt;
        use tokio::sync::oneshot::error::TryRecvError;

        for disconnect in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let state = test_state(dir.path());
            state.interject.composer_opened("s");
            let turn = Arc::new(());
            let PollOutcome::Hold(rx) = state.interject.poll_for_turn("s", Arc::downgrade(&turn))
            else {
                panic!("expected a held hook")
            };
            let (_, written) = state.interject.append_feishu("s", "first", "scope");
            let mut written = written.expect("the held hook must confirm its write");
            let mut expected = state.interject.snapshot("s");
            state.interject.persist();
            let (mut hook, daemon) = duplex(1);
            // A hook can finish sending its request and still read both decisions.
            hook.shutdown().await.unwrap();
            let (reader, writer) = tokio::io::split(daemon);
            let mut serving = Box::pin(handle_interject_hold(
                Box::new(BufReader::new(reader)),
                Box::new(writer),
                &state,
                "s".into(),
                rx,
            ));
            assert!(serving
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending());
            assert_eq!(state.interject.pending_count("s"), 0);
            let pending = InterjectStore::load_from(&dir.path().join("interject.json"));
            assert!(pending
                .queued_text("s")
                .starts_with("first\n[AskHuman recovery]"));
            assert_eq!(written.try_recv(), Err(TryRecvError::Empty));
            if disconnect {
                state.interject.append("s", "next", vec![], Some("slack"));
                expected.extend(state.interject.snapshot("s"));
                drop(hook);
                serving.await;
                assert_eq!(written.try_recv(), Err(TryRecvError::Closed));
                assert_eq!(state.interject.full_text("s"), "first\n\nnext");
            } else {
                let mut hook = BufReader::new(hook);
                let (_, frame) = tokio::join!(serving, ipc::read_msg(&mut hook));
                assert!(matches!(
                    frame.unwrap(),
                    Some(ServerMsg::InterjectDecision {
                        action: InterjectAction::Message, text, interjections, ..
                    }) if text == "first" && interjections == [expected[0].1.clone()]
                ));
                assert_eq!(written.try_recv(), Ok(()));
                expected.clear();
            }
            let disk = InterjectStore::load_from(&dir.path().join("interject.json"));
            assert_eq!(disk.snapshot("s"), expected);
            assert_eq!(state.interject.snapshot("s"), expected);
            if disconnect {
                let PollOutcome::Message {
                    receipt_channels, ..
                } = disk.poll_codex("s")
                else {
                    panic!("the next hook must receive both messages")
                };
                assert_eq!(receipt_channels, ["feishu", "slack"]);
            }
            assert!(state.interject_receipt_trace.lock().unwrap().is_empty());
            assert_eq!(state.active.load(Ordering::SeqCst), 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::remote_tray_preview;
    use crate::daemon::request::TRAY_PREVIEW_MAX_CHARS;

    #[test]
    fn a_request_on_another_mac_is_listed_as_short_as_one_on_this_mac() {
        let long = "abcdefghij ".repeat(10);
        let preview = remote_tray_preview(&long, None);
        assert_eq!(preview.chars().count(), TRAY_PREVIEW_MAX_CHARS + 1);
        assert!(preview.starts_with("abcdefghij abcdefghij "), "{preview}");
        assert!(preview.ends_with('…'), "{preview}");
        assert_eq!(remote_tray_preview("Deploy now?", None), "Deploy now?");
        assert_eq!(
            remote_tray_preview("甲 乙 甲<br>乙 List<T>", None),
            "甲 乙 甲<br>乙 List<T>"
        );
    }

    /// A Mac that predates the preview rule sends the first line of the message as it was written.
    #[test]
    fn a_preview_from_an_older_mac_loses_its_marks() {
        assert_eq!(
            remote_tray_preview("## **Done** with [the docs](http://x/y)", None),
            "Done with the docs"
        );
    }

    #[test]
    fn a_request_without_a_preview_is_listed_by_the_title_of_its_session() {
        assert_eq!(
            remote_tray_preview("  ", Some("Fix the login bug")),
            "Fix the login bug"
        );
        assert_eq!(remote_tray_preview("", None), "");
    }
}
