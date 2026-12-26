//! Agent 插话（Interject）队列：daemon 内存中按 session 维护「待送达消息 + composer 状态 +
//! 等待中的 hook」（spec `docs/specs/agent-interject.md` D2/D3/D4/D8）。
//!
//! Hook lookups use the in-memory queue. A handoff of numbered Feishu input requires a
//! synchronous disk checkpoint before the IPC frame carrying it (first or second) or before
//! the answer returns it. Queue changes atomically replace `interject.json`. Composer
//! connections and waiting hooks are transient.
//!
//! 交付语义（D3）：hook poll 时「有消息 → 原子出队（并发只交付一个）；composer 打开 → 挂起等待；
//! 都没有 → 立即放行」。提交时若有等待中的 hook，**只有一个**拿到消息、其余放行。

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;

use crate::annotations::{self, UserAnnotation};
use crate::models::{FileAttachment, Interjection};
#[cfg(test)]
use crate::paths;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct InterjectReply {
    /// The note's request ID, independent of its displayed quote.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note_id: Option<String>,
    pub in_reply_to: String,
    pub annotations: Vec<UserAnnotation>,
}

impl InterjectReply {
    /// Normalize note reply context once, before either delivery path uses it.
    pub(crate) fn new(
        note_id: Option<String>,
        note: &str,
        annotations: Vec<UserAnnotation>,
    ) -> Self {
        Self {
            note_id,
            in_reply_to: reply_quote(note),
            annotations: annotations::sanitize(annotations, true),
        }
    }
}

/// Legacy interjections use only the session ID. A numbered Feishu command
/// additionally identifies Codex, even after all registry history is gone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum QueueScope {
    #[default]
    Ordinary,
    Codex,
}

impl QueueScope {
    fn includes(self, item: &InterjectEntry) -> bool {
        self == Self::Codex || item.feishu_owner.is_none()
    }
}

/// A numbered input restored from disk can outlive the registry's recent history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RestoredFeishu {
    Unread,
    Interrupted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct InterjectEntry {
    id: String,
    // Only an authenticated, numbered Feishu CLI command can set this digest.
    feishu_owner: Option<String>,
    // An unnumbered append can arrive while a held hook or answer is writing.
    unscoped_feishu: bool,
    restored_feishu: Option<RestoredFeishu>,
    text: String,
    attachments: Vec<FileAttachment>,
    reply: Option<InterjectReply>,
}

const RECOVERY_WARNING: &str = "[AskHuman recovery] The preceding instruction may already have been delivered. Check the original conversation, execution records and actual results first. Do not repeat completed work. Follow up on work in progress. If the outcome is unclear and repeating an action could have side effects, ask the user before acting.";

impl InterjectEntry {
    fn recovering(&self) -> bool {
        self.restored_feishu == Some(RestoredFeishu::Interrupted)
    }

    fn message(&self) -> Cow<'_, str> {
        if self.recovering() {
            Cow::Owned(format!("{}\n{RECOVERY_WARNING}", self.text))
        } else {
            Cow::Borrowed(&self.text)
        }
    }

    fn interjection(&self) -> Interjection {
        Interjection {
            in_reply_to: self.reply.as_ref().map(|reply| reply.in_reply_to.clone()),
            message: self.message().into_owned(),
            annotations: self
                .reply
                .as_ref()
                .map(|reply| reply.annotations.clone())
                .unwrap_or_default(),
            attachments: self.attachments.clone(),
        }
    }
}

/// Exact batch removed from the queue for one hook delivery. Keeping the original entries lets a
/// failed socket write restore text and attachments without collapsing append boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InterjectDelivery {
    entries: Arc<Vec<InterjectEntry>>,
    // A later input must not overtake a batch while its writer can still restore it.
    writing: Arc<()>,
    pub text: String,
    pub attachments: Vec<FileAttachment>,
}

impl InterjectDelivery {
    fn from_entries(entries: Vec<InterjectEntry>) -> Self {
        let text = join_text(&entries);
        let attachments = entries
            .iter()
            .flat_map(|entry| entry.attachments.clone())
            .collect();
        Self {
            entries: Arc::new(entries),
            writing: Arc::new(()),
            text,
            attachments,
        }
    }

    pub(crate) fn read_receipts(&self, channels: Vec<String>) -> ReadReceipts {
        ReadReceipts::for_batch(channels, self.entries.iter())
    }

    pub fn interjections(&self) -> Vec<Interjection> {
        self.entries
            .iter()
            .map(InterjectEntry::interjection)
            .collect()
    }

    pub(crate) fn has_numbered_feishu(&self) -> bool {
        self.entries.iter().any(|item| item.feishu_owner.is_some())
    }

    /// Note replies are checkpointed before transfer to a waiting hook.
    pub(crate) fn has_note_reply(&self) -> bool {
        self.entries.iter().any(|entry| {
            entry
                .reply
                .as_ref()
                .is_some_and(|reply| reply.note_id.is_some())
        })
    }
}

/// Bind a numbered read to the bot and sender pairs in the consumed batch.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ReadReceipts {
    pub channels: Vec<String>,
    pub feishu_owners: HashSet<String>,
    pub unscoped_feishu: bool,
}

impl ReadReceipts {
    fn for_batch<'a>(
        channels: Vec<String>,
        entries: impl Iterator<Item = &'a InterjectEntry>,
    ) -> Self {
        let mut receipts = Self {
            channels,
            ..Self::default()
        };
        for entry in entries {
            receipts.unscoped_feishu |= entry.unscoped_feishu;
            if let Some(owner) = &entry.feishu_owner {
                receipts.feishu_owners.insert(owner.clone());
            }
        }
        receipts
    }
}

/// Hold 之后等待的结果（daemon 内部：提交/取消唤醒等待中的 hook 连接）。
#[derive(Debug)]
pub enum WaitOutcome {
    /// 有消息 → hook 输出 deny+消息。
    Message(InterjectDelivery),
    #[cfg(target_os = "macos")]
    Feishu {
        id: String,
        turn: Weak<()>,
        written: oneshot::Sender<()>,
    },
    /// 放行（composer 取消 / 关窗 / 消息被并发的另一个 hook 拿走）。
    Release,
    /// A Stop gate hold only (Antigravity): the wait ended without a card to raise, because the
    /// conversation is running again or a sub-agent's message is still unread.
    Skip,
}

/// 一次 hook poll 的即时结果（AgentEvent `interject_poll=true` 的处理产物）。
pub enum PollOutcome {
    /// 无消息且 composer 未打开 → hook 立即放行。
    None,
    /// 有已提交消息 → 原子出队交付（调用方随后 `persist` + 广播徽标变化）。
    /// `receipt_channels`＝该批插话中「排队等待被消费」时登记的来源渠道（去重）：消费即代表
    /// agent 已读，调用方逐渠道回推「已阅读」回执后即消（spec agent-interject D9 追加）。
    Message {
        delivery: InterjectDelivery,
        receipt_channels: Vec<String>,
    },
    /// composer 打开中 → 挂起等待提交/取消（接收端由 hook 连接的处理任务持有）。
    Hold(oneshot::Receiver<WaitOutcome>),
}

struct Waiter {
    sender: oneshot::Sender<WaitOutcome>,
    turn: Option<Weak<()>>,
}

// The registry owns the only strong reference. A hook must never prolong its own turn.
fn turn_expired(turn: Option<&Weak<()>>) -> bool {
    turn.is_some_and(|turn| turn.strong_count() == 0)
}

/// 单 session 的插话状态。
#[derive(Default)]
struct Entry {
    writing: Weak<()>,
    writing_scope: QueueScope,
    // A poll has already removed its batch. Other queue saves must still see
    // the complete mixed batch until the frame succeeds or is requeued.
    hook: Weak<Vec<InterjectEntry>>,
    // Capture the channels of a mixed batch before later appends join the queue.
    batch_channels: Vec<String>,
    handoff: HashSet<String>,
    answer_request: Option<String>,
    /// 待送达条目（弹窗提交＝整体覆盖；IM `/msg`＝追加；消费时按空行拼接一次性送达）。
    entries: Vec<InterjectEntry>,
    /// 待「已阅读」回执的来源渠道（去重，spec agent-interject D9 追加）：仅 IM `/msg` **排队**
    /// 时登记；被消费（`poll`）时随消息取出、逐渠道回推后清空。不变式：仅当 `entries` 非空时可非空。
    receipt_channels: Vec<String>,
    /// composer 打开计数（连接态：连接断开＝关闭；正常每 session 至多 1，计数防重入）。
    composers: usize,
    /// 等待中的 hook（Hold 状态的连接）。提交时一个拿 Message、其余 Release；取消/关窗全 Release。
    waiters: Vec<Waiter>,
}

impl Entry {
    // An answer keeps its rendered entries until the terminal commit. Only
    // unselected entries can still be edited or withdrawn after the checkpoint.
    fn answer_in_flight(&self) -> bool {
        self.answer_request.is_some() && self.writing.strong_count() != 0
    }

    fn pending(&self) -> impl Iterator<Item = &InterjectEntry> + Clone {
        let protected = self.answer_in_flight();
        self.entries
            .iter()
            .filter(move |item| !protected || !self.handoff.contains(&item.id))
    }

    fn pending_for(&self, scope: QueueScope) -> usize {
        if scope == QueueScope::Codex && self.answer_request.is_none() {
            self.entries.len()
        } else {
            self.pending().filter(|item| scope.includes(item)).count()
        }
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
            && self.composers == 0
            && self.waiters.is_empty()
            && self.writing.strong_count() == 0
    }

    fn take_delivery(&mut self) -> InterjectDelivery {
        let entries = std::mem::take(&mut self.entries);
        let delivery = self.track(entries);
        if delivery.has_numbered_feishu() {
            self.batch_channels.clone_from(&self.receipt_channels);
        }
        delivery
    }

    fn track(&mut self, entries: Vec<InterjectEntry>) -> InterjectDelivery {
        let batch = InterjectDelivery::from_entries(entries);
        self.writing = Arc::downgrade(&batch.writing);
        self.writing_scope = if batch.has_numbered_feishu() {
            QueueScope::Codex
        } else {
            QueueScope::Ordinary
        };
        self.hook = Arc::downgrade(&batch.entries);
        self.batch_channels.clear();
        self.handoff.clear();
        batch
    }

    #[cfg(test)]
    fn snapshot(&self) -> Vec<(String, Interjection)> {
        self.entries
            .iter()
            .map(|entry| (entry.id.clone(), entry.interjection()))
            .collect()
    }

    // A Codex answer keeps its selection in entries until it commits. A hook
    // detaches its batch, so later appends are still available to the sender.
    #[cfg(target_os = "macos")]
    fn numbered_feishu_reserved(&self) -> bool {
        self.writing_scope == QueueScope::Codex
            && self.writing.strong_count() != 0
            && self.hook.strong_count() == 0
    }

    /// A partial read can finish the numbered Feishu input while leaving
    /// unrelated appends for the next consumer.
    fn take_feishu_receipt(&mut self) -> Vec<String> {
        if !self
            .entries
            .iter()
            .any(|e| e.feishu_owner.is_some() || e.unscoped_feishu)
        {
            if let Some(index) = self.receipt_channels.iter().position(|ch| ch == "feishu") {
                return vec![self.receipt_channels.remove(index)];
            }
        }
        Vec::new()
    }

    /// Settle ordinary channels when the last ordinary item is consumed,
    /// even if a numbered append arrived after the answer snapshot.
    fn take_partial_receipts(&mut self, removed: &[InterjectEntry]) -> Vec<String> {
        if self.entries.iter().any(|item| item.feishu_owner.is_none()) {
            if removed.iter().any(|item| item.feishu_owner.is_some()) {
                return self.take_feishu_receipt();
            }
            return Vec::new();
        }
        // Only numbered input remains. Keep its receipt separate from any
        // unnumbered Feishu message in the consumed batch.
        let mut channels: Vec<_> = self
            .receipt_channels
            .extract_if(.., |ch| ch != "feishu")
            .collect();
        if removed.iter().any(|item| item.unscoped_feishu) {
            channels.push("feishu".to_owned());
        }
        channels
    }

    fn discard(&mut self, scope: QueueScope, keep_replies: bool) -> bool {
        let before = self.entries.len();
        let protected = self.answer_in_flight();
        let mut mixed = false;
        self.entries.retain(|item| {
            if protected && self.handoff.contains(&item.id) {
                mixed |= item.feishu_owner.is_none();
                return true;
            }
            !scope.includes(item) || (keep_replies && item.reply.is_some())
        });
        let numbered = self.entries.iter().any(|item| item.feishu_owner.is_some());
        self.receipt_channels.retain(|channel| {
            (numbered && channel == "feishu") || (mixed && self.batch_channels.contains(channel))
        });
        before != self.entries.len()
    }

    fn finish_session(&mut self, scope: QueueScope) -> bool {
        let mut had = false;
        // The batch may already be outside the queue, including an idle
        // submission that could still restore its input after a failed write.
        if scope == QueueScope::Codex || self.writing_scope == QueueScope::Ordinary {
            had |= self.writing.strong_count() != 0;
            self.writing = Weak::new();
            self.hook = Weak::new();
            self.batch_channels.clear();
            self.handoff.clear();
            self.answer_request = None;
        }
        had |= self.discard(scope, false);
        for w in self
            .waiters
            .extract_if(.., |w| scope == QueueScope::Codex || w.turn.is_none())
        {
            let _ = w.sender.send(WaitOutcome::Release);
        }
        had
    }

    /// History eviction leaves no registration on disk. Keep only restored numbered input
    /// until its next ordinary delivery. An explicit session end always calls finish_session.
    fn prune_unregistered(&mut self) -> bool {
        if !cfg!(target_os = "macos") {
            return self.finish_session(QueueScope::Codex);
        }
        let before = self.entries.len();
        self.entries.retain(|item| item.restored_feishu.is_some());
        let removed = before != self.entries.len();
        let pending = !self.entries.is_empty();
        // The first poll can take the batch before its activity report registers the session.
        // Keep its writer valid for checkpointing and for requeue on a failed IPC write.
        if !pending
            && !self
                .hook
                .upgrade()
                .is_some_and(|batch| batch.iter().any(|item| item.restored_feishu.is_some()))
        {
            return self.finish_session(QueueScope::Codex) || removed;
        }
        let channels = self.receipt_channels.len();
        self.receipt_channels
            .retain(|channel| pending && channel == "feishu");
        removed || channels != self.receipt_channels.len()
    }

    fn prune_waiters(&mut self) {
        for waiter in self.waiters.extract_if(.., |w| {
            w.sender.is_closed() || turn_expired(w.turn.as_ref())
        }) {
            let _ = waiter.sender.send(WaitOutcome::Release);
        }
    }
}

/// 持久化形态（只存 entries + 待回执来源渠道；composer/waiter 是连接态）。
#[derive(Default, Serialize, Deserialize)]
struct Persisted {
    /// Kept as a string array for backward compatibility with existing `interject.json` files.
    #[serde(default)]
    sessions: HashMap<String, Vec<String>>,
    /// Attachment arrays aligned by entry index with `sessions`. Missing in legacy files.
    #[serde(default)]
    attachments: HashMap<String, Vec<Vec<FileAttachment>>>,
    #[serde(default)]
    ids: HashMap<String, Vec<String>>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    // A null value marks Feishu input without a numbered sender binding.
    // An absent key must not inherit the channel of a different pending entry.
    feishu_owners: HashMap<String, Option<String>>,
    #[serde(default, skip_serializing_if = "HashSet::is_empty")]
    uncertain_feishu: HashSet<String>,
    // Only a checkpointed handoff may be matched to a saved terminal answer.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    answer_requests: HashMap<String, String>,
    #[serde(default)]
    replies: HashMap<String, Vec<Option<InterjectReply>>>,
    /// session → 待「已阅读」回执的来源渠道。老文件无此字段 → 默认空（向后兼容，不动 `sessions` 格式）。
    #[serde(default)]
    receipt_channels: HashMap<String, Vec<String>>,
}

/// daemon 内唯一的插话队列（线程安全）。
pub struct InterjectStore {
    inner: Mutex<HashMap<String, Entry>>,
    path: PathBuf,
    // The IDs on disk can outlive a failed cleanup. Keep their terminal
    // answers available until an atomic queue write retires the references.
    persist_lock: Mutex<HashMap<String, String>>,
    // An unreadable snapshot is never proof of an empty queue. Keep the file
    // and its recovery evidence intact until the next successful startup.
    recovery_failed: bool,
}

/// Capture the sender-bound subset under the same reservation as the answer text.
#[derive(Default)]
pub(crate) struct AnswerSnapshot {
    pub entries: Vec<(String, Interjection)>,
    pub numbered_ids: Vec<String>,
}

/// 条目拼接分隔（多条按空行合成一条消息一次性送达，D2）。
const JOIN_SEP: &str = "\n\n";

fn join_text<'a>(entries: impl IntoIterator<Item = &'a InterjectEntry>) -> String {
    entries
        .into_iter()
        .map(|entry| {
            if entry.recovering() {
                entry.message()
            } else {
                Cow::Borrowed(entry.text.trim())
            }
        })
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>()
        .join(JOIN_SEP)
}

pub(crate) fn reply_quote(text: &str) -> String {
    let mut chars = text.chars();
    let head: String = chars.by_ref().take(200).collect();
    let mut quote = annotations::fold_whitespace(&head);
    if chars.next().is_some() {
        quote.push('…');
    }
    quote
}

fn legacy_id(session_id: &str, index: usize, text: &str, attachments: &[FileAttachment]) -> String {
    // An old file can still be on disk when a saved answer first refers to one of its entries.
    let key = serde_json::to_vec(&(session_id, index, text, attachments))
        .expect("serializing a legacy interjection identity");
    format!("legacy-{:x}", Sha256::digest(key))
}

fn normalize_attachments(attachments: Vec<FileAttachment>) -> Vec<FileAttachment> {
    let mut seen = std::collections::HashSet::new();
    attachments
        .into_iter()
        .filter(|attachment| {
            !attachment.path.trim().is_empty() && seen.insert(attachment.path.clone())
        })
        .collect()
}

#[cfg(target_os = "macos")]
type FeishuAppend = (usize, Option<oneshot::Receiver<()>>);

impl InterjectStore {
    #[cfg(test)]
    pub fn new() -> Self {
        Self::at(paths::interject_file())
    }

    fn at(path: PathBuf) -> Self {
        Self {
            inner: Mutex::default(),
            path,
            persist_lock: Mutex::default(),
            recovery_failed: false,
        }
    }

    /// Restore a test queue without any recorded terminal answers.
    #[cfg(test)]
    pub(crate) fn load_from(path: &Path) -> Self {
        Self::load_reconciled(path, |_| Ok(Vec::new()))
    }

    /// Reconcile only interrupted answers, before any hook or command can see
    /// the queue. A saved decision without a successful result is insufficient.
    pub(crate) fn load_reconciled(
        path: &Path,
        completed_ids: impl Fn(&str) -> anyhow::Result<Vec<String>>,
    ) -> Self {
        Self::restore(path, completed_ids).unwrap_or_else(|_| {
            eprintln!("askhuman: cannot restore interjections, preserving the queue until restart");
            Self {
                recovery_failed: true,
                ..Self::at(path.to_owned())
            }
        })
    }

    pub(crate) fn recovery_available(&self) -> bool {
        !self.recovery_failed
    }

    fn restore(
        path: &Path,
        completed_ids: impl Fn(&str) -> anyhow::Result<Vec<String>>,
    ) -> anyhow::Result<Self> {
        let store = Self::at(path.to_owned());
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(store),
            Err(error) => return Err(error.into()),
        };
        let parsed: Persisted = serde_json::from_slice(&bytes)?;
        store
            .persist_lock
            .lock()
            .unwrap()
            .clone_from(&parsed.answer_requests);
        let mut consumed = HashSet::new();
        for request in parsed.answer_requests.values().collect::<HashSet<_>>() {
            for id in completed_ids(request)? {
                if parsed.answer_requests.get(&id) == Some(request) {
                    consumed.insert(id);
                }
            }
        }
        let mut map = store.inner.lock().unwrap();
        for (sid, texts) in parsed.sessions {
            let attachment_groups = parsed.attachments.get(&sid).cloned().unwrap_or_default();
            let ids = parsed.ids.get(&sid).map(Vec::as_slice).unwrap_or_default();
            let replies = parsed
                .replies
                .get(&sid)
                .map(Vec::as_slice)
                .unwrap_or_default();
            let mut entries: Vec<InterjectEntry> = texts
                .into_iter()
                .enumerate()
                .filter_map(|(index, text)| {
                    let text = text.trim().to_string();
                    let attachments = normalize_attachments(
                        attachment_groups.get(index).cloned().unwrap_or_default(),
                    );
                    let reply = replies.get(index).cloned().flatten();
                    (!text.is_empty() || !attachments.is_empty() || reply.is_some()).then(|| {
                        let id = ids
                            .get(index)
                            .cloned()
                            .unwrap_or_else(|| legacy_id(&sid, index, &text, &attachments));
                        let binding = parsed.feishu_owners.get(&id);
                        let feishu_owner = binding.cloned().flatten();
                        let restored_feishu = feishu_owner.as_ref().map(|_| {
                            if parsed.uncertain_feishu.contains(&id) {
                                RestoredFeishu::Interrupted
                            } else {
                                RestoredFeishu::Unread
                            }
                        });
                        InterjectEntry {
                            feishu_owner,
                            restored_feishu,
                            unscoped_feishu: matches!(binding, Some(None)),
                            id,
                            text,
                            attachments,
                            reply,
                        }
                    })
                })
                .collect();
            let before = entries.len();
            entries.retain(|entry| !consumed.contains(&entry.id));
            if !sid.is_empty() && !entries.is_empty() {
                // 仅为仍有待送达条目的 session 恢复来源渠道（回执只在消息被消费时才有意义）。
                let mut receipt_channels: Vec<String> = parsed
                    .receipt_channels
                    .get(&sid)
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|c| !c.trim().is_empty())
                    .collect();
                if entries.len() < before {
                    let ordinary = entries.iter().any(|entry| entry.feishu_owner.is_none());
                    let feishu = entries
                        .iter()
                        .any(|entry| entry.feishu_owner.is_some() || entry.unscoped_feishu);
                    receipt_channels.retain(|ch| if ch == "feishu" { feishu } else { ordinary });
                }
                map.insert(
                    sid,
                    Entry {
                        entries,
                        receipt_channels,
                        ..Entry::default()
                    },
                );
            }
        }
        drop(map);
        if !consumed.is_empty() {
            store.persist();
        }
        Ok(store)
    }

    pub(crate) fn checkpointed_requests(&self) -> HashSet<String> {
        self.persist_lock
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect()
    }

    /// Persist queue changes atomically without blocking hook lookups on file I/O.
    pub fn persist(&self) {
        if let Err(error) = self.persist_to(&self.path) {
            eprintln!("askhuman: cannot persist interjections: {error}");
        }
    }

    fn persist_to(&self, path: &Path) -> anyhow::Result<()> {
        // A slower write must never overwrite a newer snapshot.
        let mut durable = self.persist_lock.lock().unwrap();
        let data = {
            let map = self.inner.lock().unwrap();
            Self::snapshot_for_disk(&map)
        };
        self.write_snapshot(path, data, &mut durable)
    }

    fn snapshot_for_disk(map: &HashMap<String, Entry>) -> Persisted {
        let mut data = Persisted::default();
        for (sid, entry) in map {
            let hook = entry
                .hook
                .upgrade()
                .filter(|batch| batch.iter().any(|item| item.feishu_owner.is_some()));
            let mut spent_recovery = false;
            let mut items = Vec::new();
            let mut channels = if hook.is_some() {
                entry.batch_channels.clone()
            } else {
                Vec::new()
            };
            for channel in &entry.receipt_channels {
                if !channels.contains(channel) {
                    channels.push(channel.clone());
                }
            }
            for item in hook
                .iter()
                .flat_map(|batch| batch.iter())
                .chain(&entry.entries)
            {
                let handing_off = entry.handoff.contains(&item.id);
                if handing_off && item.recovering() {
                    // Spend the single recovery allowance before handing it off again.
                    spent_recovery = true;
                    continue;
                }
                if item.feishu_owner.is_some() || item.unscoped_feishu {
                    data.feishu_owners
                        .insert(item.id.clone(), item.feishu_owner.clone());
                    if !channels.iter().any(|ch| ch == "feishu") {
                        channels.push("feishu".into());
                    }
                }
                if handing_off {
                    if let Some(request) = &entry.answer_request {
                        data.answer_requests
                            .insert(item.id.clone(), request.clone());
                    }
                }
                if item.recovering() || (handing_off && item.feishu_owner.is_some()) {
                    data.uncertain_feishu.insert(item.id.clone());
                }
                items.push(item);
            }
            if items.is_empty() {
                continue;
            }
            data.sessions
                .insert(sid.clone(), items.iter().map(|e| e.text.clone()).collect());
            data.ids
                .insert(sid.clone(), items.iter().map(|e| e.id.clone()).collect());
            if items.iter().any(|e| !e.attachments.is_empty()) {
                data.attachments.insert(
                    sid.clone(),
                    items.iter().map(|e| e.attachments.clone()).collect(),
                );
            }
            if items.iter().any(|e| e.reply.is_some()) {
                data.replies
                    .insert(sid.clone(), items.iter().map(|e| e.reply.clone()).collect());
            }
            if spent_recovery
                && !items
                    .iter()
                    .any(|e| e.feishu_owner.is_some() || e.unscoped_feishu)
            {
                channels.retain(|channel| channel != "feishu");
            }
            if !channels.is_empty() {
                data.receipt_channels.insert(sid.clone(), channels);
            }
        }
        data
    }

    /// A working handoff can be interrupted between writing the frame and
    /// persisting consumption. Never write numbered input without a checkpoint.
    pub(crate) fn checkpoint_hook(&self, sid: &str, delivery: &InterjectDelivery) -> bool {
        let ids = delivery
            .entries
            .iter()
            .filter(|e| e.feishu_owner.is_some())
            .map(|e| e.id.clone())
            .collect::<HashSet<_>>();
        if ids.is_empty() {
            return true;
        }
        self.checkpoint_handoff(sid, &Arc::downgrade(&delivery.writing), ids, None)
    }

    pub(crate) fn checkpoint_answer(
        &self,
        sid: &str,
        owner: &Weak<()>,
        ids: &[String],
        request: &str,
    ) -> bool {
        ids.is_empty()
            || self.checkpoint_handoff(sid, owner, ids.iter().cloned().collect(), Some(request))
    }

    fn checkpoint_handoff(
        &self,
        sid: &str,
        owner: &Weak<()>,
        ids: HashSet<String>,
        request: Option<&str>,
    ) -> bool {
        let mut durable = self.persist_lock.lock().unwrap();
        let data = {
            let mut map = self.inner.lock().unwrap();
            let Some(entry) = map.get_mut(sid).filter(|e| e.writing.ptr_eq(owner)) else {
                return false;
            };
            // A withdrawal or edit can remove an accepted entry during finalization.
            if request.is_some()
                && entry
                    .entries
                    .iter()
                    .filter(|item| ids.contains(&item.id))
                    .count()
                    != ids.len()
            {
                return false;
            }
            entry.handoff = ids;
            entry.answer_request = request.map(str::to_owned);
            Self::snapshot_for_disk(&map)
        };
        if let Err(error) = self.write_snapshot(&self.path, data, &mut durable) {
            self.clear_handoff(sid, owner);
            eprintln!("askhuman: cannot checkpoint numbered interjections: {error}");
            return false;
        }
        true
    }

    pub(crate) fn clear_handoff(&self, sid: &str, owner: &Weak<()>) -> bool {
        let mut map = self.inner.lock().unwrap();
        if let Some(entry) = map
            .get_mut(sid)
            .filter(|e| e.writing.ptr_eq(owner) && !e.handoff.is_empty())
        {
            entry.handoff.clear();
            entry.answer_request = None;
            return true;
        }
        false
    }

    fn write_snapshot(
        &self,
        path: &Path,
        mut data: Persisted,
        durable: &mut HashMap<String, String>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.recovery_available(),
            "interjection recovery unavailable"
        );
        // Resolving one answer must not discard other interrupted associations.
        if !durable.is_empty() {
            for id in data.ids.values().flatten() {
                if let Some(request) = durable.get(id) {
                    data.answer_requests
                        .entry(id.clone())
                        .or_insert_with(|| request.clone());
                }
            }
        }
        let json = serde_json::to_string_pretty(&data)?;
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let tmp = path.with_extension(format!("json.tmp-{}", uuid::Uuid::new_v4()));
        std::fs::write(&tmp, json.as_bytes())?;
        std::fs::rename(&tmp, path)?;
        *durable = data.answer_requests;
        Ok(())
    }

    #[cfg(test)]
    pub fn submit(&self, session_id: &str, text: &str, attachments: Vec<FileAttachment>) {
        self.submit_for(session_id, QueueScope::Codex, text, attachments);
    }

    /// Replace the composer's visible messages while preserving replies to Agent notes.
    pub(crate) fn submit_for(
        &self,
        session_id: &str,
        scope: QueueScope,
        text: &str,
        attachments: Vec<FileAttachment>,
    ) {
        let text = text.trim();
        let attachments = normalize_attachments(attachments);
        let mut map = self.inner.lock().unwrap();
        let e = map.entry(session_id.to_string()).or_default();
        // GUI 覆盖会丢弃排队的 IM 插话 → 那些消息永不被消费，清掉其待回执登记（Q2：不回执）。
        e.discard(scope, true);
        if !text.is_empty() || !attachments.is_empty() {
            e.entries.push(InterjectEntry {
                id: uuid::Uuid::new_v4().to_string(),
                feishu_owner: None,
                unscoped_feishu: false,
                restored_feishu: None,
                text: text.to_string(),
                attachments,
                reply: None,
            });
        }
        Self::try_deliver(e);
        if e.is_empty() {
            map.remove(session_id);
        }
    }

    /// IM `/msg` 追加一条（D2）。交付语义同 `submit`。返回追加后的待送达条数（0＝已被
    /// 等待中的 hook 立即消费）。`receipt_channel`＝该条的来源渠道：**排队**（返回 >0）时登记，
    /// 以便被 agent 消费后回推「已阅读」回执（D9）；即时送达（返回 0）不登记（已有「已送达」回执）。
    pub fn append(
        &self,
        session_id: &str,
        text: &str,
        attachments: Vec<FileAttachment>,
        receipt_channel: Option<&str>,
    ) -> usize {
        self.append_for(
            session_id,
            QueueScope::Ordinary,
            text,
            attachments,
            receipt_channel,
        )
    }

    /// A pending count must describe only the entries visible to the recipient.
    pub(crate) fn append_for(
        &self,
        session_id: &str,
        scope: QueueScope,
        text: &str,
        attachments: Vec<FileAttachment>,
        receipt_channel: Option<&str>,
    ) -> usize {
        self.append_pending(session_id, scope, text, attachments, receipt_channel, None)
    }

    /// Checkpoint the reply before allowing the note to close or handing it to a hook.
    pub(crate) fn append_with_reply(
        &self,
        session_id: &str,
        text: &str,
        attachments: Vec<FileAttachment>,
        reply: InterjectReply,
    ) -> anyhow::Result<()> {
        let mut durable = self.persist_lock.lock().unwrap();
        let mut map = self.inner.lock().unwrap();
        map.entry(session_id.to_owned())
            .or_default()
            .entries
            .push(InterjectEntry {
                id: uuid::Uuid::new_v4().to_string(),
                feishu_owner: None,
                unscoped_feishu: false,
                restored_feishu: None,
                text: text.to_owned(),
                attachments: normalize_attachments(attachments),
                reply: Some(reply),
            });
        let saved = self.write_snapshot(&self.path, Self::snapshot_for_disk(&map), &mut durable);
        let entry = map.get_mut(session_id).unwrap();
        if saved.is_ok() {
            Self::try_deliver(entry);
        } else {
            entry.entries.pop();
        }
        if entry.is_empty() {
            map.remove(session_id);
        }
        saved
    }

    /// Reserve the queue under the working-turn guard. Once both queue locks are
    /// held, release the registry before any disk access. Publish only after the
    /// snapshot commits, so even a held hook cannot take an uncommitted input.
    #[cfg(target_os = "macos")]
    pub(crate) fn reserve_feishu_append(
        &self,
    ) -> impl FnOnce(&str, &str, &str) -> anyhow::Result<FeishuAppend> + '_ {
        let mut durable = self.persist_lock.lock().unwrap();
        let mut map = self.inner.lock().unwrap();
        move |session_id, text, owner| {
            Self::append_numbered(&mut map, session_id, text, owner, |entries| {
                self.write_snapshot(&self.path, Self::snapshot_for_disk(entries), &mut durable)
            })
        }
    }

    /// Stage an in-memory batch for tests that exercise the handoff separately.
    #[cfg(all(test, target_os = "macos"))]
    pub(crate) fn append_feishu(
        &self,
        session_id: &str,
        text: &str,
        owner: &str,
    ) -> (usize, Option<oneshot::Receiver<()>>) {
        Self::append_numbered(
            &mut self.inner.lock().unwrap(),
            session_id,
            text,
            owner,
            |_| Ok(()),
        )
        .unwrap()
    }

    #[cfg(target_os = "macos")]
    fn append_numbered(
        map: &mut HashMap<String, Entry>,
        session_id: &str,
        text: &str,
        owner: &str,
        save: impl FnOnce(&HashMap<String, Entry>) -> anyhow::Result<()>,
    ) -> anyhow::Result<FeishuAppend> {
        let e = map.entry(session_id.to_owned()).or_default();
        let id = uuid::Uuid::new_v4().to_string();
        e.entries.push(InterjectEntry {
            id: id.clone(),
            text: text.trim().to_owned(),
            attachments: Vec::new(),
            reply: None,
            feishu_owner: Some(owner.to_owned()),
            unscoped_feishu: false,
            restored_feishu: None,
        });
        let added_channel = !e.receipt_channels.iter().any(|ch| ch == "feishu");
        if added_channel {
            e.receipt_channels.push("feishu".to_owned());
        }
        let saved = save(map);
        let e = map.get_mut(session_id).unwrap();
        if let Err(error) = saved {
            e.entries.pop();
            if added_channel {
                e.receipt_channels.pop();
            }
            if e.is_empty() {
                map.remove(session_id);
            }
            return Err(error);
        }
        let mut ack = None;
        for waiter in e.waiters.drain(..) {
            // Only the registry's admitted Codex tool poll carries a turn.
            let Some(turn) = waiter.turn else {
                let _ = waiter.sender.send(WaitOutcome::Release);
                continue;
            };
            if ack.is_some()
                || turn.strong_count() == 0
                || e.entries.len() != 1
                || e.writing.strong_count() != 0
            {
                let _ = waiter.sender.send(WaitOutcome::Release);
                continue;
            }
            let (written, received) = oneshot::channel();
            if waiter
                .sender
                .send(WaitOutcome::Feishu {
                    id: id.clone(),
                    turn,
                    written,
                })
                .is_ok()
            {
                ack = Some(received);
            }
        }
        Ok((e.pending_for(QueueScope::Codex), ack))
    }

    #[cfg(target_os = "macos")]
    pub(crate) fn merge_text(older: &InterjectDelivery, body: &str) -> String {
        format!("{}{JOIN_SEP}{body}", older.text)
    }

    /// A delayed wakeup cannot claim an edit, a later batch or another turn's input.
    #[cfg(target_os = "macos")]
    pub(crate) fn take_held_feishu(
        &self,
        sid: &str,
        id: &str,
        turn: Weak<()>,
    ) -> Option<InterjectDelivery> {
        let mut map = self.inner.lock().unwrap();
        let e = map.get_mut(sid)?;
        let first = e.entries.first()?;
        if turn.strong_count() == 0
            || e.writing.strong_count() != 0
            || first.id != id
            || first.feishu_owner.is_none()
        {
            return None;
        }
        let first = e.entries.remove(0);
        e.take_feishu_receipt();
        Some(e.track(vec![first]))
    }

    /// Claim only numbered text from this bot and sender. Save removal before
    /// writing to Codex so that a restart cannot replay an uncertain delivery.
    #[cfg(target_os = "macos")]
    pub(crate) fn take_idle_feishu(
        &self,
        sid: &str,
        owner: &str,
    ) -> Result<Option<InterjectDelivery>, ()> {
        if !self.recovery_available() {
            return Err(());
        }
        let mut durable = self.persist_lock.lock().unwrap();
        let mut map = self.inner.lock().unwrap();
        let Some(e) = map.get_mut(sid) else {
            return Ok(None);
        };
        if e.writing.strong_count() != 0 {
            return Err(());
        }
        if e.entries.is_empty() {
            return Ok(None);
        }
        if e.entries.iter().any(|entry| {
            entry.feishu_owner.as_deref() != Some(owner)
                || entry.reply.is_some()
                || !entry.attachments.is_empty()
                || entry.text.trim().is_empty()
        }) || e.receipt_channels != ["feishu"]
        {
            return Err(());
        }
        let delivery = e.take_delivery();
        // Idle submission has its own durable removal and no recovery attempt.
        e.hook = Weak::new();
        e.batch_channels.clear();
        let receipts = std::mem::take(&mut e.receipt_channels);
        let snapshot = Self::snapshot_for_disk(&map);
        drop(map);
        if self
            .write_snapshot(&self.path, snapshot, &mut durable)
            .is_err()
        {
            self.requeue_front(sid, delivery, receipts);
            return Err(());
        }
        Ok(Some(delivery))
    }

    fn append_pending(
        &self,
        session_id: &str,
        scope: QueueScope,
        text: &str,
        attachments: Vec<FileAttachment>,
        receipt_channel: Option<&str>,
        reply: Option<InterjectReply>,
    ) -> usize {
        let text = text.trim();
        let attachments = normalize_attachments(attachments);
        if text.is_empty()
            && attachments.is_empty()
            && reply
                .as_ref()
                .is_none_or(|reply| reply.annotations.is_empty())
        {
            return self.pending_for(session_id, scope);
        }
        let mut map = self.inner.lock().unwrap();
        let e = map.entry(session_id.to_string()).or_default();
        e.entries.push(InterjectEntry {
            id: uuid::Uuid::new_v4().to_string(),
            feishu_owner: None,
            unscoped_feishu: receipt_channel == Some("feishu"),
            restored_feishu: None,
            text: text.to_string(),
            attachments,
            reply,
        });
        Self::try_deliver(e);
        if e.entries.is_empty() {
            // The waiting hook already reported immediate delivery. Skip a second receipt.
            e.receipt_channels.clear();
        } else if let Some(ch) = receipt_channel {
            let ch = ch.trim();
            if !ch.is_empty() && !e.receipt_channels.iter().any(|c| c == ch) {
                e.receipt_channels.push(ch.to_string());
            }
        }
        let n = e.pending_for(scope);
        if e.is_empty() {
            map.remove(session_id);
        }
        n
    }

    /// Withdraw pending input without disturbing the composer or waiting hooks.
    /// Return whether the caller needs to save and broadcast a change.
    #[cfg(test)]
    pub fn clear(&self, session_id: &str) -> bool {
        self.clear_for(session_id, QueueScope::Ordinary)
    }

    pub(crate) fn clear_for(&self, session_id: &str, scope: QueueScope) -> bool {
        let mut map = self.inner.lock().unwrap();
        let Some(e) = map.get_mut(session_id) else {
            return false;
        };
        let had = e.discard(scope, false);
        if e.is_empty() {
            map.remove(session_id);
        }
        had
    }

    #[cfg(target_os = "macos")]
    pub(crate) fn view_numbered_feishu(&self, sid: &str, owner: &str) -> (usize, String) {
        let map = self.inner.lock().unwrap();
        let Some(entry) = map.get(sid).filter(|e| !e.numbered_feishu_reserved()) else {
            return (0, String::new());
        };
        let visible = entry
            .entries
            .iter()
            .filter(|item| item.feishu_owner.as_deref() == Some(owner));
        (visible.clone().count(), join_text(visible))
    }

    /// Publish a withdrawal only after the remaining queue is on disk.
    #[cfg(target_os = "macos")]
    pub(crate) fn withdraw_numbered_feishu(&self, sid: &str, owner: &str) -> anyhow::Result<bool> {
        let mut durable = self.persist_lock.lock().unwrap();
        let mut map = self.inner.lock().unwrap();
        let Some(entry) = map.get_mut(sid) else {
            return Ok(false);
        };
        let owned = |item: &InterjectEntry| item.feishu_owner.as_deref() == Some(owner);
        if !entry.entries.iter().any(owned) {
            return Ok(false);
        }
        anyhow::ensure!(!entry.numbered_feishu_reserved(), "delivery in progress");
        let previous = entry.entries.clone();
        let channels = entry.receipt_channels.clone();
        entry.entries.retain(|item| !owned(item));
        entry.take_feishu_receipt();
        if let Err(error) =
            self.write_snapshot(&self.path, Self::snapshot_for_disk(&map), &mut durable)
        {
            let entry = map.get_mut(sid).unwrap();
            entry.entries = previous;
            entry.receipt_channels = channels;
            return Err(error);
        }
        if map[sid].is_empty() {
            map.remove(sid);
        }
        Ok(true)
    }

    /// The composer can edit ordinary entries but must preserve replies to notes.
    pub(crate) fn view(
        &self,
        session_id: &str,
        scope: QueueScope,
        composer: bool,
    ) -> (usize, String) {
        let map = self.inner.lock().unwrap();
        let Some(entry) = map.get(session_id) else {
            return (0, String::new());
        };
        let visible = entry
            .pending()
            .filter(|item| scope.includes(item) && (!composer || item.reply.is_none()));
        (visible.clone().count(), join_text(visible))
    }

    #[cfg(test)]
    pub fn full_text(&self, session_id: &str) -> String {
        self.view(session_id, QueueScope::Codex, true).1
    }

    #[cfg(test)]
    pub fn queued_text(&self, session_id: &str) -> String {
        self.view(session_id, QueueScope::Codex, false).1
    }

    /// Attachments editable by the desktop composer.
    pub fn attachments(&self, session_id: &str) -> Vec<FileAttachment> {
        self.attachments_for(session_id, |entry| entry.reply.is_none())
    }

    pub fn queued_attachments(&self, session_id: &str) -> Vec<FileAttachment> {
        self.attachments_for(session_id, |_| true)
    }

    fn attachments_for(
        &self,
        session_id: &str,
        includes: impl Fn(&InterjectEntry) -> bool,
    ) -> Vec<FileAttachment> {
        let map = self.inner.lock().unwrap();
        map.get(session_id)
            .map(|entry| {
                entry
                    .pending()
                    .filter(|item| includes(item))
                    .flat_map(|item| item.attachments.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub fn ordinary_count(&self, session_id: &str) -> usize {
        self.view(session_id, QueueScope::Codex, true).0
    }

    /// Reserve the same input as a poll until the answer commits or is abandoned.
    pub(crate) fn reserve_answer(
        &self,
        session_id: &str,
        scope: QueueScope,
        owner: Weak<()>,
        saved_ids: Option<&[String]>,
    ) -> AnswerSnapshot {
        let mut map = self.inner.lock().unwrap();
        let Some(entry) = map.get_mut(session_id) else {
            return AnswerSnapshot::default();
        };
        let mut snapshot = AnswerSnapshot::default();
        if entry.writing.strong_count() != 0 {
            return snapshot;
        }
        for item in &entry.entries {
            if !scope.includes(item) || saved_ids.is_some_and(|ids| !ids.contains(&item.id)) {
                continue;
            }
            if item.feishu_owner.is_some() {
                snapshot.numbered_ids.push(item.id.clone());
            }
            snapshot
                .entries
                .push((item.id.clone(), item.interjection()));
        }
        if !snapshot.entries.is_empty() {
            entry.writing = owner;
            entry.writing_scope = scope;
            if !snapshot.numbered_ids.is_empty() {
                entry.batch_channels.clone_from(&entry.receipt_channels);
            }
            entry.handoff.clear();
            entry.answer_request = None;
        }
        snapshot
    }

    #[cfg(test)]
    pub(crate) fn snapshot_for_answer(
        &self,
        session_id: &str,
        owner: Weak<()>,
    ) -> Vec<(String, Interjection)> {
        self.reserve_answer(session_id, QueueScope::Codex, owner, None)
            .entries
    }

    #[cfg(test)]
    pub(crate) fn snapshot(&self, session_id: &str) -> Vec<(String, Interjection)> {
        self.inner
            .lock()
            .unwrap()
            .get(session_id)
            .map(Entry::snapshot)
            .unwrap_or_default()
    }

    pub(crate) fn remove_delivered(
        &self,
        session_id: &str,
        scope: QueueScope,
        ids: &[String],
    ) -> Option<ReadReceipts> {
        let mut map = self.inner.lock().unwrap();
        let entry = map.get_mut(session_id)?;
        let removed: Vec<_> = entry
            .entries
            .extract_if(.., |e| scope.includes(e) && ids.contains(&e.id))
            .collect();
        if removed.is_empty() {
            return None;
        }
        let channels = if entry.entries.is_empty() {
            std::mem::take(&mut entry.receipt_channels)
        } else {
            entry.take_partial_receipts(&removed)
        };
        let receipts = ReadReceipts::for_batch(channels, removed.iter());
        if entry.is_empty() {
            map.remove(session_id);
        }
        Some(receipts)
    }

    /// 待送达条数（IM 回执用）。
    #[cfg(test)]
    pub fn pending_count(&self, session_id: &str) -> usize {
        self.pending_for(session_id, QueueScope::Codex)
    }

    pub(crate) fn pending_for(&self, session_id: &str, scope: QueueScope) -> usize {
        let map = self.inner.lock().unwrap();
        map.get(session_id)
            .map_or(0, |entry| entry.pending_for(scope))
    }

    /// 有待送达条目的 session 集合（AgentsState 快照注入 `pendingInterject` 徽标）。
    pub fn pending_sessions(&self) -> Vec<String> {
        let map = self.inner.lock().unwrap();
        map.iter()
            .filter(|(_, e)| e.pending().next().is_some())
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// hook poll（D3 三态）：有消息 → 原子出队；composer 打开 → 挂起；都没有 → 放行。
    /// Message 分支消费了队列，调用方需随后 `persist` + 广播徽标变化。
    pub fn poll(&self, session_id: &str) -> PollOutcome {
        self.poll_inner(session_id, None)
    }

    /// Exercise an immediate Codex read in tests without keeping a turn alive.
    #[cfg(all(test, target_os = "macos"))]
    pub(crate) fn poll_codex(&self, session_id: &str) -> PollOutcome {
        let turn = Arc::new(());
        self.poll_for_turn(session_id, Arc::downgrade(&turn))
    }

    /// A held poll may outlive the turn that admitted it, even on a live hook connection.
    #[cfg(any(target_os = "macos", test))]
    pub(crate) fn poll_for_turn(&self, session_id: &str, turn: Weak<()>) -> PollOutcome {
        self.poll_inner(session_id, Some(turn))
    }

    fn poll_inner(&self, session_id: &str, turn: Option<Weak<()>>) -> PollOutcome {
        let mut map = self.inner.lock().unwrap();
        if turn_expired(turn.as_ref()) {
            return PollOutcome::None;
        }
        let Some(e) = map.get_mut(session_id) else {
            return PollOutcome::None;
        };
        if e.writing.strong_count() != 0 {
            return PollOutcome::None;
        }
        if turn.is_none() && e.entries.iter().any(|item| item.feishu_owner.is_some()) {
            let ordinary: Vec<_> = e
                .entries
                .extract_if(.., |item| item.feishu_owner.is_none())
                .collect();
            if ordinary.is_empty() {
                return PollOutcome::None;
            }
            let receipt_channels = e.take_partial_receipts(&ordinary);
            return PollOutcome::Message {
                delivery: e.track(ordinary),
                receipt_channels,
            };
        }
        if !e.entries.is_empty() {
            let delivery = e.take_delivery();
            // 消费＝agent 已读：取出待回执来源渠道随消息交给调用方回推（D9）。
            let receipt_channels = std::mem::take(&mut e.receipt_channels);
            // The delivery holds the writer until the frame succeeds or is requeued.
            // retain_sessions removes an empty entry once the writer is gone.
            return PollOutcome::Message {
                delivery,
                receipt_channels,
            };
        }
        if e.composers > 0 {
            e.prune_waiters();
            let (sender, rx) = oneshot::channel();
            e.waiters.push(Waiter { sender, turn });
            return PollOutcome::Hold(rx);
        }
        PollOutcome::None
    }

    /// composer 窗口打开（连接登记）。
    pub fn composer_opened(&self, session_id: &str) {
        let mut map = self.inner.lock().unwrap();
        map.entry(session_id.to_string()).or_default().composers += 1;
    }

    /// composer 窗口关闭（取消 / 关窗 / 连接断开）：放行所有等待中的 hook。
    pub fn composer_closed(&self, session_id: &str) {
        let mut map = self.inner.lock().unwrap();
        let Some(e) = map.get_mut(session_id) else {
            return;
        };
        e.composers = e.composers.saturating_sub(1);
        if e.composers == 0 {
            for w in e.waiters.drain(..) {
                let _ = w.sender.send(WaitOutcome::Release);
            }
        }
        if e.is_empty() {
            map.remove(session_id);
        }
    }

    /// 会话结束：清空条目 + 放行所有等待者。composer 计数是连接态、保留（窗口连接断开时自行归零）。
    /// 返回是否清掉了待送达条目（供调用方决定 persist + 广播）。
    pub(crate) fn remove_session(&self, session_id: &str, scope: QueueScope) -> bool {
        let mut map = self.inner.lock().unwrap();
        let Some(e) = map.get_mut(session_id) else {
            return false;
        };
        let had = e.finish_session(scope);
        if e.is_empty() {
            map.remove(session_id);
        }
        had
    }

    /// Check registration and remove stale entries in the same critical section.
    /// The caller holds the registry lock, then we take the queue lock.
    pub(crate) fn retain_sessions(&self, keep: impl Fn(&str, bool) -> bool) -> bool {
        let mut changed = false;
        self.inner.lock().unwrap().retain(|sid, entry| {
            let unread = entry.writing.strong_count() != 0
                || entry.entries.iter().any(|e| e.feishu_owner.is_some());
            if !keep(sid, unread) {
                changed |= entry.prune_unregistered();
            }
            !entry.is_empty()
        });
        changed
    }

    /// Restore an exact failed delivery before messages queued while the socket write was in
    /// flight. Receipt channels are restored as well so a later successful poll still reports read.
    pub fn requeue_front(
        &self,
        session_id: &str,
        delivery: InterjectDelivery,
        receipt_channels: Vec<String>,
    ) {
        if delivery.entries.is_empty() {
            return;
        }
        let mut map = self.inner.lock().unwrap();
        // SessionEnd invalidates old writes even if the same ID has reopened.
        let Some(entry) = map.get_mut(session_id) else {
            return;
        };
        if !entry
            .writing
            .ptr_eq(&std::sync::Arc::downgrade(&delivery.writing))
        {
            return;
        }
        entry.writing = Weak::new();
        entry.hook = Weak::new();
        entry.batch_channels.clear();
        entry.handoff.clear();
        let mut restored = Arc::unwrap_or_clone(delivery.entries);
        restored.append(&mut entry.entries);
        entry.entries = restored;
        let queued_channels = std::mem::take(&mut entry.receipt_channels);
        for channel in receipt_channels.into_iter().chain(queued_channels) {
            if !channel.trim().is_empty()
                && !entry.receipt_channels.iter().any(|value| value == &channel)
            {
                entry.receipt_channels.push(channel);
            }
        }
    }

    /// 若有存活的等待者则把当前队列整体交付给其中一个（其余 Release）并清空队列。
    /// 无等待者 / 队列为空则不动。
    fn try_deliver(e: &mut Entry) {
        if e.entries.is_empty()
            || e.waiters.is_empty()
            || e.writing.strong_count() != 0
            || e.entries.iter().any(|item| item.feishu_owner.is_some())
        {
            // An empty submission leaves the composer open and live hooks waiting.
            e.prune_waiters();
            return;
        }
        let delivery = e.track(e.entries.clone());
        let mut delivered = false;
        for w in e.waiters.drain(..) {
            if delivered || turn_expired(w.turn.as_ref()) {
                let _ = w.sender.send(WaitOutcome::Release);
            } else {
                // A disconnected hook leaves the batch available to the next waiter.
                delivered = w
                    .sender
                    .send(WaitOutcome::Message(delivery.clone()))
                    .is_ok();
            }
        }
        if delivered {
            // 即时送达（有 hook 在等）走「已送达」回执，不留待「已阅读」回执（Q1）。
            e.entries.clear();
            e.receipt_channels.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "macos")]
    #[test]
    fn unknown_queue_at_startup_blocks_reordering_and_snapshot_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.json");
        let queue = InterjectStore::load_from(&path);
        assert!(matches!(queue.take_idle_feishu("s", "owner"), Ok(None)));
        queue.persist();
        let valid_empty = InterjectStore::load_from(&path);
        assert!(matches!(
            valid_empty.take_idle_feishu("s", "owner"),
            Ok(None)
        ));
        valid_empty.reserve_feishu_append()("s", "first", "owner").unwrap();
        let original = std::fs::read(&path).unwrap();

        // A directory exercises a read error even when running as root.
        // Restore the real file before the next operation, as after a transient failure.
        for read_error in [true, false] {
            if read_error {
                std::fs::remove_file(&path).unwrap();
                std::fs::create_dir(&path).unwrap();
            } else {
                std::fs::write(&path, b"{").unwrap();
            }
            let failed = InterjectStore::load_from(&path);
            if read_error {
                std::fs::remove_dir(&path).unwrap();
            }
            std::fs::write(&path, &original).unwrap();
            assert!(failed.take_idle_feishu("s", "owner").is_err());
            assert!(failed.reserve_feishu_append()("s", "later", "owner").is_err());
            assert_eq!(failed.pending_count("s"), 0);
            failed.append("other", "separate", vec![], None);
            failed.persist();
            assert_eq!(std::fs::read(&path).unwrap(), original);
        }
        let restored = InterjectStore::load_from(&path);
        let batch = restored.take_idle_feishu("s", "owner").unwrap().unwrap();
        assert_eq!(
            InterjectStore::merge_text(&batch, "later"),
            "first\n\nlater"
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn ordinary_poll_cannot_take_restored_numbered_input_with_the_same_id() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("interject.json");
        let original = InterjectStore::at(path.clone());
        original.reserve_feishu_append()("s", "earlier", "owner").unwrap();
        let queue = InterjectStore::load_from(&path);
        assert!(!queue.retain_sessions(|_, _| false));
        assert!(matches!(queue.poll("s"), PollOutcome::None));
        let turn = Arc::new(());
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = queue.poll_for_turn("s", Arc::downgrade(&turn))
        else {
            panic!("Codex must still receive the retained input");
        };
        assert_eq!(delivery.text, "earlier");
        assert_eq!(receipt_channels, ["feishu"]);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn numbered_withdrawal_preserves_other_senders_and_ordinary_receipts_on_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.json");
        let queue = InterjectStore::at(path.clone());
        queue.append_feishu("s", "first", "owner");
        queue.append("s", "ordinary", vec![attachment("note.txt")], Some("slack"));
        queue.append_feishu("s", "private", "other");
        queue.append_feishu("s", "second", "owner");
        queue.persist();
        let queue = InterjectStore::load_from(&path);
        let before = queue.snapshot("s");
        assert_eq!(
            queue.view_numbered_feishu("s", "owner"),
            (2, "first\n\nsecond".into())
        );
        assert!(queue.withdraw_numbered_feishu("s", "owner").unwrap());
        assert!(!queue.withdraw_numbered_feishu("s", "owner").unwrap());
        let queue = InterjectStore::load_from(&path);
        assert_eq!(queue.snapshot("s"), before[1..3]);
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = queue.poll_codex("s")
        else {
            panic!()
        };
        assert_eq!(receipt_channels, ["feishu", "slack"]);
        assert_eq!(
            delivery.read_receipts(receipt_channels).feishu_owners,
            HashSet::from(["other".into()])
        );
        let queue = InterjectStore::load_from(&path);
        assert!(queue.withdraw_numbered_feishu("s", "other").unwrap());
        let queue = InterjectStore::load_from(&path);
        assert_eq!(queue.snapshot("s"), before[1..2]);
        assert!(
            matches!(queue.poll("s"), PollOutcome::Message { receipt_channels, .. } if receipt_channels == ["slack"])
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn failed_numbered_withdrawal_restores_order_and_channels() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.json");
        std::fs::create_dir(&path).unwrap();
        let queue = InterjectStore::at(path);
        queue.append_feishu("s", "first", "owner");
        queue.append("s", "ordinary", vec![], Some("slack"));
        queue.append_feishu("s", "second", "owner");
        let before = queue.snapshot("s");
        assert!(queue.withdraw_numbered_feishu("s", "owner").is_err());
        assert_eq!(queue.snapshot("s"), before);
        assert!(
            matches!(queue.poll_codex("s"), PollOutcome::Message { receipt_channels, .. } if receipt_channels == ["feishu", "slack"])
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn numbered_withdrawal_leaves_claimed_batches_and_answers_intact() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.json");
        let queue = InterjectStore::at(path.clone());
        queue.append_feishu("s", "first", "owner");
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = queue.poll_codex("s")
        else {
            panic!()
        };
        assert!(!queue.withdraw_numbered_feishu("s", "owner").unwrap());
        queue.append_feishu("s", "later", "owner");
        assert_eq!(
            queue.view_numbered_feishu("s", "owner"),
            (1, "later".into())
        );
        assert!(queue.withdraw_numbered_feishu("s", "owner").unwrap());
        assert_eq!(InterjectStore::load_from(&path).queued_text("s"), "first");
        queue.requeue_front("s", delivery, receipt_channels);
        let guard = Arc::new(());
        let answer = queue.snapshot_for_answer("s", Arc::downgrade(&guard));
        assert_eq!(queue.view_numbered_feishu("s", "owner").0, 0);
        assert!(queue.withdraw_numbered_feishu("s", "owner").is_err());
        assert_eq!(queue.snapshot("s"), answer);
        drop(guard);
        assert!(queue.withdraw_numbered_feishu("s", "owner").unwrap());
        assert_eq!(InterjectStore::load_from(&path).pending_count("s"), 0);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn only_a_codex_waiter_can_claim_a_numbered_append() {
        let store = InterjectStore::new();
        store.composer_opened("s");
        let turn = Arc::new(());
        let PollOutcome::Hold(mut other) = store.poll("s") else {
            panic!()
        };
        let PollOutcome::Hold(mut codex) = store.poll_for_turn("s", Arc::downgrade(&turn)) else {
            panic!()
        };
        let (_, ack) = store.append_feishu("s", "private", "owner");
        assert!(matches!(other.try_recv(), Ok(WaitOutcome::Release)));
        let WaitOutcome::Feishu { id, turn, written } = codex.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(
            store.take_held_feishu("s", &id, turn).unwrap().text,
            "private"
        );
        written.send(()).unwrap();
        assert_eq!(ack.unwrap().try_recv(), Ok(()));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn ordinary_reads_and_edits_leave_numbered_input_and_its_receipt_intact() {
        let store = InterjectStore::new();
        let scope = QueueScope::Ordinary;
        store.append_feishu("s", "first", "owner");
        assert_eq!(
            store.append_for("s", scope, "ordinary", vec![], Some("slack")),
            1
        );
        store.append_feishu("s", "second", "owner");
        let ids: Vec<_> = store.snapshot("s").into_iter().map(|(id, _)| id).collect();
        assert_eq!(store.view("s", scope, false), (1, "ordinary".to_owned()));
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = store.poll("s")
        else {
            panic!("the ordinary hook must receive its own input");
        };
        assert_eq!(delivery.text, "ordinary");
        assert_eq!(receipt_channels, ["slack"]);
        store.requeue_front("s", delivery, receipt_channels);
        let owner = Arc::new(());
        let answer = store.reserve_answer("s", scope, Arc::downgrade(&owner), Some(&ids));
        assert!(answer.numbered_ids.is_empty());
        assert_eq!(answer.entries.len(), 1);
        assert_eq!(answer.entries[0].0, ids[1]);
        let read = store.remove_delivered("s", scope, &ids).unwrap();
        assert_eq!(read.channels, ["slack"]);
        assert!(read.feishu_owners.is_empty());
        drop(owner);
        store.submit_for("s", scope, "replacement", vec![]);
        assert_eq!(store.view("s", scope, true), (1, "replacement".to_owned()));
        assert!(store.clear_for("s", scope));
        assert!(!store.clear_for("s", scope));
        assert!(!store.remove_session("s", scope));
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = store.poll_codex("s")
        else {
            panic!("the numbered input must still be queued");
        };
        assert_eq!(delivery.text, "first\n\nsecond");
        assert_eq!(receipt_channels, ["feishu"]);
        assert_eq!(
            delivery.read_receipts(receipt_channels).feishu_owners,
            HashSet::from(["owner".to_owned()])
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn another_session_end_cannot_invalidate_a_codex_hold_or_failed_write() {
        let dir = tempfile::tempdir().unwrap();
        let store = InterjectStore::at(dir.path().join("interject.json"));
        let turn = Arc::new(());
        store.composer_opened("s");
        let PollOutcome::Hold(mut hook) = store.poll_for_turn("s", Arc::downgrade(&turn)) else {
            panic!("expected a held Codex tool");
        };
        assert!(!store.remove_session("s", QueueScope::Ordinary));
        store.append_feishu("s", "first", "owner");
        let WaitOutcome::Feishu { id, turn, .. } = hook.try_recv().unwrap() else {
            panic!("the original Codex tool must still be waiting");
        };
        let delivery = store.take_held_feishu("s", &id, turn).unwrap();
        assert!(!store.remove_session("s", QueueScope::Ordinary));
        assert!(store.checkpoint_hook("s", &delivery));
        store.requeue_front("s", delivery, vec!["feishu".into()]);
        let idle = store.take_idle_feishu("s", "owner").unwrap().unwrap();
        assert!(!store.remove_session("s", QueueScope::Ordinary));
        store.requeue_front("s", idle, vec!["feishu".into()]);
        assert_eq!(store.queued_text("s"), "first");
        assert!(store.remove_session("s", QueueScope::Codex));
        assert_eq!(store.pending_count("s"), 0);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn failed_numbered_append_preserves_waiters_and_existing_receipt_channels() {
        use tokio::sync::oneshot::error::TryRecvError;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.json");
        let queue = InterjectStore::at(path.clone());
        queue.composer_opened("held");
        let active = Arc::new(());
        let PollOutcome::Hold(mut rx) = queue.poll_for_turn("held", Arc::downgrade(&active)) else {
            panic!()
        };
        queue.append("other", "previous", vec![], Some("telegram"));
        std::fs::create_dir(&path).unwrap();
        for sid in ["held", "other", "empty"] {
            assert!(queue.reserve_feishu_append()(sid, "discard", "owner").is_err());
        }
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        assert_eq!(queue.pending_count("held"), 0);
        assert_eq!(queue.queued_text("other"), "previous");
        assert!(!queue.inner.lock().unwrap().contains_key("empty"));
        std::fs::remove_dir(&path).unwrap();
        let (_, ack) = queue.reserve_feishu_append()("held", "durable", "owner").unwrap();
        assert!(ack.is_some() && matches!(rx.try_recv(), Ok(WaitOutcome::Feishu { .. })));
        let restored = InterjectStore::load_from(&path);
        assert_eq!(restored.queued_text("held"), "durable");
        let PollOutcome::Message {
            receipt_channels, ..
        } = restored.poll("other")
        else {
            panic!()
        };
        assert_eq!(receipt_channels, ["telegram"]);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn interrupted_numbered_handoff_warns_once_without_changing_later_input() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.json");
        let queue = InterjectStore::at(path.clone());
        queue.append_feishu("s", "first", "owner");
        queue.persist();
        let PollOutcome::Message { delivery, .. } = queue.poll_codex("s") else {
            panic!()
        };
        // A concurrent save before the writer starts must retain ordinary unread text.
        queue.persist();
        assert_eq!(InterjectStore::load_from(&path).queued_text("s"), "first");
        assert!(queue.checkpoint_hook("s", &delivery));
        assert_eq!(delivery.text, "first");
        queue.append_feishu("s", "second", "owner");
        queue.persist();
        let restarted = InterjectStore::load_from(&path);
        assert!(restarted.take_idle_feishu("s", "other").is_err());
        let PollOutcome::Message {
            delivery: retry,
            receipt_channels,
        } = restarted.poll_codex("s")
        else {
            panic!()
        };
        assert_eq!(receipt_channels, ["feishu"]);
        assert_eq!(
            retry.interjections()[0].message,
            format!("first\n{RECOVERY_WARNING}")
        );
        assert_eq!(retry.interjections()[1].message, "second");
        assert_eq!(
            InterjectStore::merge_text(&retry, "next\nline"),
            format!("first\n{RECOVERY_WARNING}\n\nsecond\n\nnext\nline")
        );
        assert!(restarted.checkpoint_hook("s", &retry));
        let twice = InterjectStore::load_from(&path);
        let last = twice.take_idle_feishu("s", "owner").unwrap().unwrap();
        assert_eq!(last.text, format!("second\n{RECOVERY_WARNING}"));
        assert_eq!(InterjectStore::load_from(&path).pending_count("s"), 0);
        // A definite write failure preserves the original retry budget and queue order.
        restarted.requeue_front("s", retry, receipt_channels);
        restarted.persist();
        let restored = InterjectStore::load_from(&path);
        let batch = restored.take_idle_feishu("s", "owner").unwrap().unwrap();
        assert_eq!(batch.text, format!("first\n{RECOVERY_WARNING}\n\nsecond"));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn mixed_hook_checkpoint_keeps_notes_attachments_and_other_receipts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.json");
        let queue = InterjectStore::at(path.clone());
        queue.append(
            "s",
            "ordinary",
            vec![attachment("first.png")],
            Some("slack"),
        );
        let reply = InterjectReply::new(Some("note".into()), "prior note", vec![]);
        queue
            .append_with_reply("s", "reply", vec![attachment("note.txt")], reply)
            .unwrap();
        queue.append_feishu("s", "numbered", "owner");
        let mut expected = queue.snapshot("s");
        let PollOutcome::Message { delivery, .. } = queue.poll_codex("s") else {
            panic!()
        };
        queue.persist();
        assert_eq!(InterjectStore::load_from(&path).snapshot("s"), expected);
        assert!(queue.checkpoint_hook("s", &delivery));
        expected[2]
            .1
            .message
            .push_str(&format!("\n{RECOVERY_WARNING}"));
        let pending = InterjectStore::load_from(&path);
        assert_eq!(pending.snapshot("s"), expected);
        queue.append("s", "later", vec![], Some("telegram"));
        queue.persist();
        expected.extend(queue.snapshot("s"));
        let restarted = InterjectStore::load_from(&path);
        assert_eq!(restarted.snapshot("s"), expected);
        let PollOutcome::Message {
            delivery: retry,
            receipt_channels,
        } = restarted.poll_codex("s")
        else {
            panic!()
        };
        assert_eq!(receipt_channels, ["slack", "feishu", "telegram"]);
        assert!(restarted.checkpoint_hook("s", &retry));
        expected.remove(2);
        let twice = InterjectStore::load_from(&path);
        assert_eq!(twice.snapshot("s"), expected);
        let PollOutcome::Message {
            receipt_channels, ..
        } = twice.poll_codex("s")
        else {
            panic!()
        };
        assert_eq!(receipt_channels, ["slack", "telegram"]);
        drop(delivery);
        queue.persist();
        assert_eq!(InterjectStore::load_from(&path).queued_text("s"), "later");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_mixed_answer_settles_all_rendered_ids_but_warns_only_numbered_input() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.json");
        let queue = InterjectStore::at(path.clone());
        queue.append_feishu("s", "numbered", "owner");
        queue.append("s", "ordinary", Vec::new(), Some("telegram"));
        let guard = Arc::new(());
        let owner = Arc::downgrade(&guard);
        let ids: Vec<_> = queue
            .snapshot_for_answer("s", owner.clone())
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        queue.append("s", "ordinary", Vec::new(), Some("slack"));
        assert!(queue.checkpoint_answer("s", &owner, &ids, "request"));
        let interrupted = InterjectStore::load_from(&path);
        let entries = interrupted.snapshot("s");
        assert_eq!(
            entries[0].1.message,
            format!("numbered\n{RECOVERY_WARNING}")
        );
        assert_eq!(entries[1].1.message, "ordinary");
        assert_eq!(entries[2].1.message, "ordinary");
        // A further save before the previous terminal result is read must retain both links.
        interrupted.persist();
        let settled = InterjectStore::load_reconciled(&path, |request| {
            assert_eq!(request, "request");
            Ok(ids.clone())
        });
        assert!(settled.checkpointed_requests().is_empty());
        assert_eq!(settled.snapshot("s"), entries[2..]);
        assert_eq!(InterjectStore::load_from(&path).snapshot("s"), entries[2..]);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_checkpointed_answer_is_no_longer_editable_until_abandoned() {
        let dir = tempfile::tempdir().unwrap();
        let queue = InterjectStore::at(dir.path().join("queue.json"));
        let guard = Arc::new(());
        let owner = Arc::downgrade(&guard);
        let scope = QueueScope::Codex;
        let file = attachment("/tmp/example.txt");
        queue.append_feishu("s", "first", "owner");
        queue.append("s", "second", vec![file.clone()], Some("slack"));
        let batch = queue.snapshot_for_answer("s", owner.clone());
        let ids: Vec<_> = batch.iter().map(|(id, _)| id.clone()).collect();
        assert!(queue.checkpoint_answer("s", &owner, &ids, "request"));
        assert!(!queue.clear_for("s", scope));
        assert!(!queue.clear_for("s", QueueScope::Ordinary));
        assert_eq!(queue.snapshot("s"), batch);
        assert!(queue.pending_sessions().is_empty());
        assert_eq!(queue.pending_for("s", scope), 0);
        assert_eq!(queue.view("s", scope, true), (0, String::new()));
        assert!(queue.queued_attachments("s").is_empty());
        assert!(queue.clear_handoff("s", &owner));
        assert_eq!(queue.view("s", scope, true), (2, "first\n\nsecond".into()));
        assert_eq!(queue.attachments("s"), [file]);
        assert!(queue.clear_for("s", scope));
        assert!(!queue.checkpoint_answer("s", &owner, &ids, "request"));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn editing_later_input_keeps_the_answer_and_its_receipts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.json");
        let queue = InterjectStore::at(path.clone());
        let guard = Arc::new(());
        let owner = Arc::downgrade(&guard);
        let scope = QueueScope::Codex;
        queue.append_feishu("s", "first", "owner");
        queue.append("s", "second", vec![], Some("slack"));
        let batch = queue.snapshot_for_answer("s", owner.clone());
        let ids: Vec<_> = batch.iter().map(|(id, _)| id.clone()).collect();
        queue.append("s", "later", vec![], Some("telegram"));
        assert!(queue.checkpoint_answer("s", &owner, &ids, "request"));
        assert_eq!(queue.view("s", scope, false), (1, "later".into()));
        queue.submit_for("s", scope, "edited", vec![]);
        assert_eq!(queue.view("s", scope, true), (1, "edited".into()));
        assert_eq!(queue.append_feishu("s", "last", "other").0, 2);
        assert!(queue.clear_for("s", scope));
        assert!(!queue.clear_for("s", scope));
        assert_eq!(queue.snapshot("s"), batch);
        queue.persist();
        let on_disk = InterjectStore::load_from(&path);
        assert_eq!(
            on_disk.checkpointed_requests(),
            HashSet::from(["request".into()])
        );
        let read = queue.remove_delivered("s", scope, &ids).unwrap();
        assert_eq!(read.channels, ["feishu", "slack"]);
        assert_eq!(read.feishu_owners, HashSet::from(["owner".into()]));
        assert!(queue.remove_delivered("s", scope, &ids).is_none());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn codex_answer_settles_ordinary_receipts_before_later_numbered_input() {
        for unnumbered_feishu in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let queue = InterjectStore::at(dir.path().join("queue.json"));
            queue.append("s", "first", vec![], Some("slack"));
            let mut expected = vec!["slack"];
            if unnumbered_feishu {
                queue.append("s", "legacy", vec![], Some("feishu"));
                expected.push("feishu");
            }
            let guard = Arc::new(());
            let ids: Vec<_> = queue
                .snapshot_for_answer("s", Arc::downgrade(&guard))
                .into_iter()
                .map(|(id, _)| id)
                .collect();
            queue.append_feishu("s", "later", "new");
            let read = queue
                .remove_delivered("s", QueueScope::Codex, &ids)
                .unwrap();
            assert_eq!(read.channels, expected);
            assert!(read.feishu_owners.is_empty());
            drop(guard);
            let batch = queue.take_idle_feishu("s", "new").unwrap().unwrap();
            assert_eq!(batch.text, "later");
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn mixed_answer_settles_only_its_own_receipts_before_later_numbered_input() {
        for restart in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("queue.json");
            let queue = InterjectStore::at(path.clone());
            queue.append("s", "ordinary", vec![], Some("ios:phone"));
            queue.append_feishu("s", "first", "old");
            let guard = Arc::new(());
            let owner = Arc::downgrade(&guard);
            let ids: Vec<_> = queue
                .snapshot_for_answer("s", owner.clone())
                .into_iter()
                .map(|(id, _)| id)
                .collect();
            assert!(queue.checkpoint_answer("s", &owner, &ids, "request"));
            queue.reserve_feishu_append()("s", "later", "new").unwrap();
            let queue = if restart {
                InterjectStore::load_reconciled(&path, |request| {
                    assert_eq!(request, "request");
                    Ok(ids.clone())
                })
            } else {
                let read = queue
                    .remove_delivered("s", QueueScope::Codex, &ids)
                    .unwrap();
                assert_eq!(read.channels, ["ios:phone"]);
                assert_eq!(read.feishu_owners, HashSet::from(["old".into()]));
                queue
            };
            drop(guard);
            assert!(queue.take_idle_feishu("s", "old").is_err());
            let batch = queue.take_idle_feishu("s", "new").unwrap().unwrap();
            assert_eq!(batch.text, "later");
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn answer_checkpoint_covers_only_saved_ids_and_preserves_later_receipts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.json");
        let queue = InterjectStore::at(path.clone());
        queue.append_feishu("s", "first", "owner");
        let guard = Arc::new(());
        let owner = Arc::downgrade(&guard);
        let first = queue.snapshot_for_answer("s", owner.clone());
        let ids = [first[0].0.clone()];
        queue.append("s", "later", vec![], Some("slack"));
        assert!(queue.checkpoint_answer("s", &owner, &ids, "request"));
        assert!(queue.clear_handoff("s", &owner));
        queue.persist();
        let unread = InterjectStore::load_from(&path);
        assert_eq!(unread.queued_text("s"), "first\n\nlater");

        assert!(queue.checkpoint_answer("s", &owner, &ids, "request"));
        queue.persist();
        queue
            .remove_delivered("s", QueueScope::Codex, &ids)
            .unwrap();
        // A final result settles only the prepared IDs for that exact request.
        let checkpoint = std::fs::read(&path).unwrap();
        let settled = InterjectStore::load_reconciled(&path, |request| {
            assert_eq!(request, "request");
            Ok(ids.to_vec())
        });
        assert_eq!(settled.queued_text("s"), "later");
        let PollOutcome::Message {
            receipt_channels, ..
        } = settled.poll_codex("s")
        else {
            panic!()
        };
        assert_eq!(receipt_channels, ["slack"]);
        // The next launch can be after expiry of the terminal result.
        assert_eq!(InterjectStore::load_from(&path).queued_text("s"), "later");
        assert!(settled.checkpointed_requests().is_empty());
        // Without a final result the same file must retain the uncertain entry.
        std::fs::write(&path, checkpoint).unwrap();
        let restarted = InterjectStore::load_from(&path);
        let restored = restarted.snapshot_for_answer("s", owner.clone());
        assert_eq!(restored[0].0, ids[0]);
        assert_eq!(restored[0].1.message, format!("first\n{RECOVERY_WARNING}"));
        assert_eq!(restored[1].1.message, "later");
        assert!(restarted.checkpoint_answer("s", &owner, &ids, "request"));
        restarted.persist();
        let twice = InterjectStore::load_from(&path);
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = twice.poll_codex("s")
        else {
            panic!()
        };
        assert_eq!(delivery.text, "later");
        assert_eq!(receipt_channels, ["slack"]);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn settling_one_answer_preserves_another_checkpoint_across_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.json");
        let queue = InterjectStore::at(path.clone());
        let first = Arc::new(());
        let second = Arc::new(());
        let prepare = |sid: &str, guard: &Arc<()>| {
            queue.append_feishu(sid, "identical", "owner");
            let owner = Arc::downgrade(guard);
            let id = queue.snapshot_for_answer(sid, owner.clone()).remove(0).0;
            assert!(queue.checkpoint_answer(sid, &owner, std::slice::from_ref(&id), sid));
            id
        };
        let a = prepare("a", &first);
        let b = prepare("b", &second);
        let saved = std::fs::read(&path).unwrap();
        let unavailable = InterjectStore::load_reconciled(&path, |_| anyhow::bail!("offline"));
        assert!(!unavailable.recovery_available());
        assert!(unavailable.pending_sessions().is_empty());
        unavailable.persist();
        assert_eq!(std::fs::read(&path).unwrap(), saved);
        // Only a matching decision and entry pair is conclusive.
        let restored = InterjectStore::load_reconciled(&path, |request| {
            Ok(if request == "a" {
                vec![a.clone(), b.clone()]
            } else {
                Vec::new()
            })
        });
        assert_eq!(restored.pending_count("a"), 0);
        assert_eq!(restored.pending_count("b"), 1);
        assert_eq!(
            restored.checkpointed_requests(),
            HashSet::from(["b".into()])
        );
        let again = InterjectStore::load_reconciled(&path, |request| {
            assert_eq!(request, "b");
            Ok(vec![b.clone()])
        });
        assert!(again.pending_sessions().is_empty());
        assert!(again.checkpointed_requests().is_empty());
    }

    #[test]
    fn note_reply_is_not_published_when_its_queue_checkpoint_fails() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("interject.json");
        std::fs::create_dir(&path).unwrap();
        let store = InterjectStore::at(path);
        store.append("session", "ordinary", Vec::new(), None);
        let reply = InterjectReply::new(Some("note".into()), "Original", Vec::new());

        assert!(store
            .append_with_reply("session", "reply", Vec::new(), reply)
            .is_err());
        let entries = store.snapshot("session");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].1.message, "ordinary");
    }

    fn attachment(path: &str) -> FileAttachment {
        FileAttachment {
            path: path.into(),
            name: path.rsplit('/').next().unwrap_or(path).into(),
            size: 42,
            is_image: path.ends_with(".png"),
        }
    }

    #[test]
    fn poll_none_when_empty() {
        let s = InterjectStore::new();
        assert!(matches!(s.poll("s1"), PollOutcome::None));
    }

    #[test]
    fn submit_then_poll_takes_atomically() {
        let s = InterjectStore::new();
        s.submit("s1", "调整方向", Vec::new());
        assert_eq!(s.pending_count("s1"), 1);
        // 首个 poll 拿到消息并清空。
        match s.poll("s1") {
            PollOutcome::Message { delivery, .. } => assert_eq!(delivery.text, "调整方向"),
            _ => panic!("expected message"),
        }
        // 第二个 poll（并发工具调用）拿不到 → 放行。
        assert!(matches!(s.poll("s1"), PollOutcome::None));
        assert_eq!(s.pending_count("s1"), 0);
    }

    #[test]
    fn submit_overwrites_whole_queue() {
        let s = InterjectStore::new();
        s.append("s1", "第一条", Vec::new(), None);
        s.append("s1", "第二条", Vec::new(), None);
        assert_eq!(s.pending_count("s1"), 2);
        assert_eq!(s.full_text("s1"), "第一条\n\n第二条");
        // 弹窗提交＝整体覆盖。
        s.submit("s1", "改成这个", Vec::new());
        assert_eq!(s.pending_count("s1"), 1);
        assert_eq!(s.full_text("s1"), "改成这个");
        // 空提交＝清空。
        s.submit("s1", "  ", Vec::new());
        assert_eq!(s.pending_count("s1"), 0);
    }

    #[test]
    fn append_joins_on_delivery() {
        let s = InterjectStore::new();
        assert_eq!(s.append("s1", "a", Vec::new(), None), 1);
        assert_eq!(s.append("s1", "b", Vec::new(), None), 2);
        match s.poll("s1") {
            PollOutcome::Message { delivery, .. } => assert_eq!(delivery.text, "a\n\nb"),
            _ => panic!("expected message"),
        }
    }

    #[test]
    fn clear_revokes_pending() {
        let s = InterjectStore::new();
        s.submit("s1", "x", Vec::new());
        assert!(s.clear("s1"));
        assert!(!s.clear("s1")); // 已空 → 无变化
        assert!(matches!(s.poll("s1"), PollOutcome::None));
    }

    #[test]
    fn composer_edits_only_ordinary_interjections_and_explicit_clear_removes_all() {
        let store = InterjectStore::new();
        let ordinary = attachment("/tmp/ordinary.png");
        let reply_file = attachment("/tmp/reply.png");
        store.append("s", "first", vec![ordinary.clone()], Some("slack"));
        store.append_pending(
            "s",
            QueueScope::Ordinary,
            "reply",
            vec![reply_file.clone()],
            None,
            Some(InterjectReply::new(None, "note", Vec::new())),
        );
        assert_eq!(store.full_text("s"), "first");
        assert_eq!(store.attachments("s"), vec![ordinary]);
        assert_eq!(store.ordinary_count("s"), 1);
        assert_eq!(store.pending_count("s"), 2);
        assert_eq!(store.queued_text("s"), "first\n\nreply");
        let saved_reply = store.snapshot("s").pop().unwrap();

        store.submit("s", "replacement", Vec::new());
        assert_eq!(store.snapshot("s")[0], saved_reply);
        assert_eq!(store.full_text("s"), "replacement");
        store.submit("s", "", Vec::new());
        assert_eq!(store.snapshot("s"), vec![saved_reply]);
        assert_eq!(store.queued_attachments("s"), vec![reply_file]);
        assert_eq!(store.ordinary_count("s"), 0);
        assert!(store.clear("s"));
        assert_eq!(store.pending_count("s"), 0);
    }

    #[test]
    fn partial_interjection_removal_leaves_later_entries_and_their_session_receipts() {
        let store = InterjectStore::new();
        store.append("s", "first", Vec::new(), Some("slack"));
        let (first_id, _) = store.snapshot("s").pop().unwrap();
        store.append("s", "later", Vec::new(), Some("ios:phone"));
        let (later_id, _) = store.snapshot("s").pop().unwrap();

        assert_eq!(
            store
                .remove_delivered("s", QueueScope::Ordinary, std::slice::from_ref(&first_id))
                .map(|r| r.channels),
            Some(vec![])
        );
        assert_eq!(
            store.remove_delivered("s", QueueScope::Ordinary, &[first_id]),
            None
        );
        assert_eq!(store.queued_text("s"), "later");
        assert_eq!(
            store
                .remove_delivered("s", QueueScope::Ordinary, &[later_id])
                .map(|r| r.channels),
            Some(vec!["slack".into(), "ios:phone".into()])
        );
    }

    #[test]
    fn annotation_only_reply_survives_persistence_with_its_identity() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("interject.json");
        let store = InterjectStore::load_from(&path);
        let quote = format!(" a\n  {}", "界".repeat(205));
        store.append_pending(
            "s",
            QueueScope::Ordinary,
            "",
            Vec::new(),
            None,
            Some(InterjectReply::new(
                Some("note-id".into()),
                &quote,
                vec![UserAnnotation {
                    quote: " one\n  line ".into(),
                    note: " why? ".into(),
                }],
            )),
        );
        store.persist_to(&path).unwrap();
        let snapshot = store.snapshot("s");
        assert_eq!(snapshot, InterjectStore::load_from(&path).snapshot("s"));
        let (_, reply) = &snapshot[0];
        assert_eq!(
            reply.in_reply_to.as_deref(),
            Some(format!("a {}…", "界".repeat(195)).as_str())
        );
        assert_eq!(reply.annotations[0].quote, "one line");
        assert_eq!(reply.annotations[0].note, "why?");
    }

    #[test]
    fn composer_open_holds_then_submit_delivers_one() {
        let s = InterjectStore::new();
        s.composer_opened("s1");
        // 两个并发 hook 都进入等待。
        let PollOutcome::Hold(rx1) = s.poll("s1") else {
            panic!("expected hold")
        };
        let PollOutcome::Hold(rx2) = s.poll("s1") else {
            panic!("expected hold")
        };
        // 提交：恰一个拿到消息、另一个被放行；队列被消费。
        s.submit("s1", "停一下", Vec::new());
        let o1 = rx1.blocking_recv().unwrap();
        let o2 = rx2.blocking_recv().unwrap();
        let (msgs, releases): (Vec<_>, Vec<_>) = [o1, o2]
            .into_iter()
            .partition(|o| matches!(o, WaitOutcome::Message(_)));
        assert_eq!(msgs.len(), 1);
        assert_eq!(releases.len(), 1);
        match &msgs[0] {
            WaitOutcome::Message(delivery) => assert_eq!(delivery.text, "停一下"),
            _ => unreachable!(),
        }
        assert_eq!(s.pending_count("s1"), 0);
    }

    #[test]
    fn composer_close_releases_waiters() {
        let s = InterjectStore::new();
        s.composer_opened("s1");
        let PollOutcome::Hold(rx) = s.poll("s1") else {
            panic!("expected hold")
        };
        s.composer_closed("s1");
        assert!(matches!(rx.blocking_recv().unwrap(), WaitOutcome::Release));
        // 关闭后再 poll → 不再等待。
        assert!(matches!(s.poll("s1"), PollOutcome::None));
    }

    #[test]
    fn dead_waiter_skipped_on_delivery() {
        let s = InterjectStore::new();
        s.composer_opened("s1");
        let PollOutcome::Hold(rx_dead) = s.poll("s1") else {
            panic!("expected hold")
        };
        drop(rx_dead); // hook 连接死亡。
        let PollOutcome::Hold(rx_live) = s.poll("s1") else {
            panic!("expected hold")
        };
        s.submit("s1", "msg", Vec::new());
        // 消息不会丢在死连接上：交付给存活的等待者。
        match rx_live.blocking_recv().unwrap() {
            WaitOutcome::Message(delivery) => assert_eq!(delivery.text, "msg"),
            _ => panic!("expected message"),
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn idle_merge_accepts_only_the_original_feishu_text_and_checkpoints_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pending.json");
        let s = InterjectStore::at(path.clone());
        assert_eq!(s.append_feishu("sid", "one", "first").0, 1);
        assert_eq!(s.append_feishu("sid", "two", "first").0, 2);
        s.persist();
        let s = InterjectStore::load_from(&path);
        assert!(s.take_idle_feishu("sid", "other").is_err());
        assert_eq!(s.pending_count("sid"), 2);
        let older = s.take_idle_feishu("sid", "first").unwrap().unwrap();
        assert_eq!(older.text, "one\n\ntwo");
        assert_eq!(s.pending_count("sid"), 0);
        assert_eq!(InterjectStore::load_from(&path).pending_count("sid"), 0);
        assert!(s.take_idle_feishu("sid", "first").is_err());
        s.requeue_front("sid", older, vec!["feishu".into()]);
        s.append("sid", "team", Vec::new(), Some("slack"));
        assert!(s.take_idle_feishu("sid", "first").is_err());
        assert_eq!(s.full_text("sid"), "one\n\ntwo\n\nteam");
        s.submit("sid", "draft", Vec::new());
        s.append_feishu("sid", "three", "first");
        assert!(s.take_idle_feishu("sid", "first").is_err());
        assert_eq!(s.full_text("sid"), "draft\n\nthree");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn an_unwritable_checkpoint_keeps_the_whole_batch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pending.json");
        std::fs::create_dir(&path).unwrap();
        let s = InterjectStore::at(path);
        s.append_feishu("s", "first", "scope");
        assert!(s.take_idle_feishu("s", "scope").is_err());
        assert_eq!(s.full_text("s"), "first");
        assert!(
            matches!(s.poll_codex("s"), PollOutcome::Message { receipt_channels, .. } if receipt_channels == ["feishu"])
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn losing_a_held_receiver_or_its_turn_leaves_the_input_for_the_next_consumer() {
        for ended in [false, true] {
            let s = InterjectStore::new();
            s.composer_opened("s");
            let active = Arc::new(());
            let PollOutcome::Hold(mut rx) = s.poll_for_turn("s", Arc::downgrade(&active)) else {
                panic!()
            };
            let (_, written) = s.append_feishu("s", "original", "scope");
            if ended {
                drop(active);
                let WaitOutcome::Feishu { id, turn, .. } = rx.try_recv().unwrap() else {
                    panic!()
                };
                assert!(s.take_held_feishu("s", &id, turn).is_none());
            }
            drop(rx);
            assert!(written.unwrap().blocking_recv().is_err());
            let PollOutcome::Message {
                delivery,
                receipt_channels,
            } = s.poll_codex("s")
            else {
                panic!()
            };
            assert_eq!(delivery.text, "original");
            assert_eq!(receipt_channels, ["feishu"]);
            assert!(s.take_idle_feishu("s", "scope").is_err());
            drop(delivery);
            assert!(s.take_idle_feishu("s", "scope").unwrap().is_none());
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn answering_and_held_hooks_share_one_delivery() {
        let store = InterjectStore::new();
        store.composer_opened("s");
        let active = Arc::new(());
        let PollOutcome::Hold(mut rx) = store.poll_for_turn("s", Arc::downgrade(&active)) else {
            panic!()
        };
        store.append_feishu("s", "one", "scope");
        let WaitOutcome::Feishu { id, turn, .. } = rx.try_recv().unwrap() else {
            panic!()
        };
        let answer = Arc::new(());
        let entries = store.snapshot_for_answer("s", Arc::downgrade(&answer));
        assert_eq!(entries[0].0, id);
        assert!(store.take_held_feishu("s", &id, turn).is_none());
        assert!(matches!(store.poll_codex("s"), PollOutcome::None));
        assert!(store.take_idle_feishu("s", "scope").is_err());
        assert!(store.snapshot_for_answer("s", Weak::new()).is_empty());
        drop(answer);
        assert!(matches!(store.poll_codex("s"), PollOutcome::Message { .. }));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn held_feishu_delivery_leaves_a_later_append_and_its_receipt() {
        let store = InterjectStore::new();
        store.composer_opened("s");
        let active = Arc::new(());
        let PollOutcome::Hold(mut rx) = store.poll_for_turn("s", Arc::downgrade(&active)) else {
            panic!()
        };
        store.append_feishu("s", "one", "scope");
        store.append("s", "two", vec![], Some("slack"));
        let WaitOutcome::Feishu { id, turn, .. } = rx.try_recv().unwrap() else {
            panic!()
        };
        let first = store
            .take_held_feishu("s", &id, turn)
            .expect("the original input");
        assert_eq!(first.text, "one");
        assert!(matches!(store.poll_codex("s"), PollOutcome::None));
        drop(first);
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = store.poll_codex("s")
        else {
            panic!()
        };
        assert_eq!(delivery.text, "two");
        assert_eq!(receipt_channels, ["slack"]);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn an_ended_session_cannot_recover_an_old_failed_write() {
        let store = InterjectStore::new();
        store.append_feishu("s", "one", "scope");
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = store.poll_codex("s")
        else {
            panic!()
        };
        store.remove_session("s", QueueScope::Codex);
        store.append_feishu("s", "two", "scope");
        store.requeue_front("s", delivery, receipt_channels);
        assert_eq!(store.full_text("s"), "two");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn pending_hook_writes_cannot_be_overtaken_by_idle_input() {
        let store = InterjectStore::new();
        store.append("s", "one", vec![], Some("slack"));
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = store.poll("s")
        else {
            panic!()
        };
        assert!(store.take_idle_feishu("s", "scope").is_err());
        store.requeue_front("s", delivery, receipt_channels);
        assert_eq!(store.full_text("s"), "one");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn queued_reads_belong_to_the_consumed_sender_and_not_to_later_appends() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pending.json");
        let s = InterjectStore::at(path.clone());
        s.append_feishu("s", "first", "original");
        let id = s.snapshot("s")[0].0.clone();
        s.append("s", "second", Vec::new(), Some("slack"));
        s.persist();
        let s = InterjectStore::load_from(&path);
        let read = s.remove_delivered("s", QueueScope::Codex, &[id]).unwrap();
        assert_eq!(read.channels, ["feishu"]);
        assert_eq!(read.feishu_owners, HashSet::from(["original".to_owned()]));
        s.append_feishu("s", "third", "original");
        s.append_feishu("s", "fourth", "new");
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = s.poll_codex("s")
        else {
            panic!()
        };
        let read = delivery.read_receipts(receipt_channels);
        assert_eq!(read.channels, ["slack", "feishu"]);
        assert_eq!(
            read.feishu_owners,
            HashSet::from(["original".to_owned(), "new".to_owned()])
        );
    }

    #[test]
    fn expired_hold_leaves_the_message_and_receipt_for_the_next_turn() {
        let store = InterjectStore::new();
        store.composer_opened("s");
        let old = Arc::new(());
        let expired = Arc::downgrade(&old);
        let PollOutcome::Hold(mut hook) = store.poll_for_turn("s", expired.clone()) else {
            panic!("expected hold")
        };
        drop(old);
        assert_eq!(store.append("s", "next", vec![], Some("feishu")), 1);
        assert!(matches!(hook.try_recv(), Ok(WaitOutcome::Release)));
        assert!(matches!(
            store.poll_for_turn("s", expired),
            PollOutcome::None
        ));

        let current = Arc::new(());
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = store.poll_for_turn("s", Arc::downgrade(&current))
        else {
            panic!("expected the queued message")
        };
        assert_eq!(delivery.text, "next");
        assert_eq!(receipt_channels, ["feishu"]);
        assert_eq!(store.pending_count("s"), 0);
        drop(delivery);
        let PollOutcome::Hold(mut next) = store.poll_for_turn("s", Arc::downgrade(&current)) else {
            panic!("the composer must still be open")
        };
        store.composer_closed("s");
        assert!(matches!(next.try_recv(), Ok(WaitOutcome::Release)));
    }

    #[test]
    fn delivery_skips_an_expired_turn_and_wakes_only_one_live_hook() {
        let store = InterjectStore::new();
        store.composer_opened("s");
        let old = Arc::new(());
        let current = Arc::new(());
        let hold = |turn| match store.poll_for_turn("s", Arc::downgrade(turn)) {
            PollOutcome::Hold(rx) => rx,
            _ => panic!("expected hold"),
        };
        let mut stale = hold(&old);
        let mut live = hold(&current);
        let PollOutcome::Hold(mut other) = store.poll("s") else {
            panic!("expected hold")
        };
        drop(old);
        assert_eq!(store.append("s", "current", vec![], Some("feishu")), 0);
        assert!(matches!(stale.try_recv(), Ok(WaitOutcome::Release)));
        assert!(matches!(live.try_recv(), Ok(WaitOutcome::Message(d)) if d.text == "current"));
        assert!(matches!(other.try_recv(), Ok(WaitOutcome::Release)));
        assert_eq!(store.pending_count("s"), 0);
    }

    #[test]
    fn a_new_poll_releases_expired_hooks_without_disturbing_an_ordinary_hold() {
        let store = InterjectStore::new();
        store.composer_opened("s");
        let old = Arc::new(());
        let PollOutcome::Hold(mut stale) = store.poll_for_turn("s", Arc::downgrade(&old)) else {
            panic!("expected hold")
        };
        drop(old);
        let PollOutcome::Hold(mut live) = store.poll("s") else {
            panic!("expected hold")
        };
        assert!(matches!(stale.try_recv(), Ok(WaitOutcome::Release)));
        store.submit("s", "", vec![]);
        store.submit("s", "ordinary", vec![]);
        assert!(matches!(live.try_recv(), Ok(WaitOutcome::Message(d)) if d.text == "ordinary"));
    }

    #[test]
    fn submit_without_waiters_stays_queued() {
        let s = InterjectStore::new();
        s.composer_opened("s1");
        s.submit("s1", "留队", Vec::new());
        s.composer_closed("s1");
        assert_eq!(s.pending_count("s1"), 1);
        match s.poll("s1") {
            PollOutcome::Message { delivery, .. } => assert_eq!(delivery.text, "留队"),
            _ => panic!("expected message"),
        }
    }

    #[test]
    fn remove_session_clears_and_releases() {
        let s = InterjectStore::new();
        s.submit("s1", "x", Vec::new());
        s.composer_opened("s1");
        let PollOutcome::Message { .. } = s.poll("s1") else {
            panic!("expected message")
        };
        let PollOutcome::Hold(rx) = s.poll("s1") else {
            panic!("expected hold")
        };
        assert!(!s.remove_session("s1", QueueScope::Ordinary)); // Only the waiter remains after the message was consumed.
        assert!(matches!(rx.blocking_recv().unwrap(), WaitOutcome::Release));
        s.submit("s2", "y", Vec::new());
        assert!(s.remove_session("s2", QueueScope::Ordinary));
        assert_eq!(s.pending_count("s2"), 0);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn pruning_after_restart_keeps_only_numbered_entries_until_session_end() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("interject.json");
        let queue = InterjectStore::at(path.clone());
        queue.append("s", "ordinary", vec![], Some("slack"));
        queue.append_feishu("s", "first", "owner");
        queue.append("s", "unnumbered", vec![], Some("feishu"));
        queue.append_feishu("s", "second", "owner");
        queue.append("other", "ordinary", vec![], Some("feishu"));
        let original = queue.snapshot("s");
        queue.persist();

        let restored = InterjectStore::load_from(&path);
        assert!(restored.retain_sessions(|_, _| false));
        assert_eq!(restored.pending_count("other"), 0);
        assert_eq!(
            restored.snapshot("s"),
            [original[1].clone(), original[3].clone()]
        );
        assert!(!restored.retain_sessions(|_, _| false));
        restored.persist();

        let restored = InterjectStore::load_from(&path);
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = restored.poll_codex("s")
        else {
            panic!("missing numbered input")
        };
        assert_eq!(receipt_channels, ["feishu"]);
        assert_eq!(delivery.text, "first\n\nsecond");
        assert!(restored.checkpoint_hook("s", &delivery));
        assert!(!restored.retain_sessions(|_, _| false));
        assert!(restored.remove_session("s", QueueScope::Codex));
        // A failed write completing after SessionEnd cannot restore the batch.
        restored.requeue_front("s", delivery, receipt_channels);
        restored.persist();
        assert!(InterjectStore::load_from(&path)
            .pending_sessions()
            .is_empty());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_retired_cli_keeps_unread_feishu_text_until_submission_or_session_end() {
        let dir = tempfile::tempdir().unwrap();
        let s = InterjectStore::at(dir.path().join("pending.json"));
        s.append_feishu("cli", "earlier", "owner");
        s.append("ordinary", "other", vec![], Some("feishu"));
        s.append_feishu("unknown", "unregistered", "owner");
        assert!(s.retain_sessions(|sid, unread| sid != "unknown" && unread));
        assert_eq!(s.full_text("cli"), "earlier");
        assert_eq!(s.pending_count("unknown"), 0);
        assert_eq!(s.pending_count("ordinary"), 0);
        assert!(s.remove_session("cli", QueueScope::Codex));
        assert_eq!(s.pending_count("cli"), 0);
    }

    #[test]
    fn retain_sessions_prunes_unknown() {
        let s = InterjectStore::new();
        s.submit("alive", "a", Vec::new());
        s.submit("gone", "b", Vec::new());
        assert!(s.retain_sessions(|sid, _| sid == "alive"));
        assert_eq!(s.pending_count("alive"), 1);
        assert_eq!(s.pending_count("gone"), 0);
        assert_eq!(s.pending_sessions(), vec!["alive".to_string()]);
        // 再清一遍无变化。
        assert!(!s.retain_sessions(|sid, _| sid == "alive"));
    }

    #[test]
    fn persist_roundtrip() {
        // 用独立临时文件路径测试（不碰真实 `~/.askhuman/state/interject.json`）。
        let dir = std::env::temp_dir().join(format!("ah-interject-test-{}", uuid::Uuid::new_v4()));
        let path = dir.join("interject.json");
        let s = InterjectStore::new();
        s.append("s1", "第一条", Vec::new(), None);
        s.append("s1", "第二条", Vec::new(), None);
        s.submit("s2", "另一会话", Vec::new());
        s.persist_to(&path).unwrap();
        let restored = InterjectStore::load_from(&path);
        assert_eq!(restored.pending_count("s1"), 2);
        assert_eq!(restored.full_text("s1"), "第一条\n\n第二条");
        assert_eq!(restored.full_text("s2"), "另一会话");
        // 消费后 persist：条目消失。
        let PollOutcome::Message { .. } = restored.poll("s1") else {
            panic!("expected message")
        };
        restored.persist_to(&path).unwrap();
        let again = InterjectStore::load_from(&path);
        assert_eq!(again.pending_count("s1"), 0);
        assert_eq!(again.pending_count("s2"), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn queued_append_records_receipt_channels_deduped() {
        let s = InterjectStore::new();
        // 排队（无 hook 在等）→ 登记来源渠道；同渠道去重、不同渠道累加。
        assert_eq!(s.append("s1", "a", Vec::new(), Some("feishu")), 1);
        assert_eq!(s.append("s1", "b", Vec::new(), Some("feishu")), 2);
        assert_eq!(s.append("s1", "c", Vec::new(), Some("telegram")), 3);
        match s.poll("s1") {
            PollOutcome::Message {
                delivery,
                receipt_channels,
            } => {
                assert_eq!(delivery.text, "a\n\nb\n\nc");
                assert_eq!(
                    receipt_channels,
                    vec!["feishu".to_string(), "telegram".to_string()]
                );
            }
            _ => panic!("expected message"),
        }
        // 消费后再 poll 无回执渠道。
        assert!(matches!(s.poll("s1"), PollOutcome::None));
    }

    #[test]
    fn immediate_delivery_records_no_receipt() {
        let s = InterjectStore::new();
        s.composer_opened("s1");
        let PollOutcome::Hold(rx) = s.poll("s1") else {
            panic!("expected hold")
        };
        // 有 hook 在等 → 立即送达（返回 0），不登记回执。
        assert_eq!(s.append("s1", "hi", Vec::new(), Some("feishu")), 0);
        assert!(matches!(
            rx.blocking_recv().unwrap(),
            WaitOutcome::Message(_)
        ));
    }

    #[test]
    fn overwrite_revoke_end_drop_receipt_channels() {
        for op in ["submit", "clear", "remove"] {
            let s = InterjectStore::new();
            s.append("s1", "queued", Vec::new(), Some("feishu"));
            match op {
                "submit" => {
                    s.submit("s1", "gui text", Vec::new());
                    // 覆盖后仍有条目，但回执渠道被清空。
                    match s.poll("s1") {
                        PollOutcome::Message {
                            receipt_channels, ..
                        } => assert!(receipt_channels.is_empty(), "submit should drop receipts"),
                        _ => panic!("expected message"),
                    }
                }
                "clear" => {
                    assert!(s.clear("s1"));
                    assert!(matches!(s.poll("s1"), PollOutcome::None));
                }
                "remove" => {
                    assert!(s.remove_session("s1", QueueScope::Ordinary));
                    assert!(matches!(s.poll("s1"), PollOutcome::None));
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn receipt_channels_persist_roundtrip() {
        let dir = std::env::temp_dir().join(format!("ah-interject-rc-{}", uuid::Uuid::new_v4()));
        let path = dir.join("interject.json");
        let s = InterjectStore::new();
        s.append("s1", "a", Vec::new(), Some("feishu"));
        s.append("s1", "b", Vec::new(), Some("slack"));
        s.persist_to(&path).unwrap();
        let restored = InterjectStore::load_from(&path);
        match restored.poll("s1") {
            PollOutcome::Message {
                receipt_channels, ..
            } => assert_eq!(
                receipt_channels,
                vec!["feishu".to_string(), "slack".to_string()]
            ),
            _ => panic!("expected message"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn loads_legacy_file_without_receipt_channels() {
        // 老格式（只有 sessions、无 receipt_channels 字段）须能无损加载（向后兼容，不丢队列）。
        let dir =
            std::env::temp_dir().join(format!("ah-interject-legacy-{}", uuid::Uuid::new_v4()));
        let path = dir.join("interject.json");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&path, r#"{"sessions":{"s1":["旧消息"]}}"#).unwrap();
        let s = InterjectStore::load_from(&path);
        assert_eq!(s.pending_count("s1"), 1);
        let snapshot = s.snapshot("s1");
        assert!(!snapshot[0].0.is_empty());
        assert_eq!(snapshot, InterjectStore::load_from(&path).snapshot("s1"));
        assert!(snapshot[0].1.in_reply_to.is_none());
        match s.poll("s1") {
            PollOutcome::Message {
                delivery,
                receipt_channels,
            } => {
                assert_eq!(delivery.text, "旧消息");
                assert!(receipt_channels.is_empty());
            }
            _ => panic!("expected message"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn attachment_only_entry_round_trips_and_delivers() {
        let dir =
            std::env::temp_dir().join(format!("ah-interject-attachments-{}", uuid::Uuid::new_v4()));
        let path = dir.join("interject.json");
        let file = attachment("/tmp/screenshot.png");
        let s = InterjectStore::new();
        s.append("s1", "", vec![file.clone()], None);
        assert_eq!(s.pending_count("s1"), 1);
        assert_eq!(s.full_text("s1"), "");
        assert_eq!(s.attachments("s1"), vec![file.clone()]);
        s.persist_to(&path).unwrap();

        let restored = InterjectStore::load_from(&path);
        match restored.poll("s1") {
            PollOutcome::Message { delivery, .. } => {
                assert!(delivery.text.is_empty());
                assert_eq!(delivery.attachments, vec![file]);
            }
            _ => panic!("expected message"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_delivery_requeues_exact_entries_at_front() {
        let s = InterjectStore::new();
        s.append(
            "s1",
            "first",
            vec![attachment("/tmp/a.png")],
            Some("feishu"),
        );
        let PollOutcome::Message {
            delivery,
            receipt_channels,
        } = s.poll("s1")
        else {
            panic!("expected message")
        };
        s.append("s1", "later", Vec::new(), Some("slack"));
        s.requeue_front("s1", delivery, receipt_channels);
        match s.poll("s1") {
            PollOutcome::Message {
                delivery,
                receipt_channels,
            } => {
                assert_eq!(delivery.text, "first\n\nlater");
                assert_eq!(delivery.attachments, vec![attachment("/tmp/a.png")]);
                assert_eq!(receipt_channels, vec!["feishu", "slack"]);
            }
            _ => panic!("expected message"),
        }
    }
}
