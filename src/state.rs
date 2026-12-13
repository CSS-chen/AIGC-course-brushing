//! 任务状态、任务注册表与并发限流器。

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use serde::Serialize;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Idle,
    Waiting,
    Running,
    Done,
    Stopped,
    Error,
}

#[derive(Clone, Debug, Serialize)]
pub struct Snapshot {
    pub status: Status,
    pub total: i64,
    pub done: i64,
    pub ok: i64,
    pub fail: i64,
    pub current: String,
    pub logs: Vec<String>,
}

#[derive(Debug)]
struct Inner {
    status: Status,
    total: i64,
    done: i64,
    ok: i64,
    fail: i64,
    current: String,
    logs: VecDeque<String>,
}

const MAX_LOGS: usize = 300;

#[derive(Debug)]
pub struct TaskState {
    id: String,
    inner: Mutex<Inner>,
    /// 当前这一轮运行的停止信号；每次重新开始时整体替换。
    token: Mutex<CancellationToken>,
    running: AtomicBool,
}

impl TaskState {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            inner: Mutex::new(Inner {
                status: Status::Idle,
                total: 0,
                done: 0,
                ok: 0,
                fail: 0,
                current: String::new(),
                logs: VecDeque::new(),
            }),
            token: Mutex::new(CancellationToken::new()),
            running: AtomicBool::new(false),
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    /// 开始新一轮运行：清空进度并换上全新的停止信号。
    pub fn begin(&self) -> CancellationToken {
        let mut inner = self.lock();
        inner.status = Status::Waiting;
        inner.total = 0;
        inner.done = 0;
        inner.ok = 0;
        inner.fail = 0;
        inner.current = String::new();
        inner.logs.clear();
        let token = CancellationToken::new();
        *self.token.lock().unwrap_or_else(|p| p.into_inner()) = token.clone();
        self.running.store(true, Ordering::SeqCst);
        token
    }

    /// 本轮运行结束（无论成败），之后才允许再次启动。
    pub fn finish(&self) {
        self.running.store(false, Ordering::SeqCst);
    }

    pub fn stop(&self) {
        self.token
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .cancel();
    }

    pub fn log(&self, msg: impl AsRef<str>) {
        let now = chrono::Local::now().format("%H:%M:%S");
        let line = format!("{now} {}", msg.as_ref());
        let mut inner = self.lock();
        inner.logs.push_back(line);
        while inner.logs.len() > MAX_LOGS {
            inner.logs.pop_front();
        }
    }

    pub fn set_status(&self, status: Status) {
        self.lock().status = status;
    }

    /// 结束一轮运行：设置终态并清空当前区间。
    pub fn finish_run(&self, status: Status) {
        let mut inner = self.lock();
        inner.status = status;
        inner.current = String::new();
    }

    pub fn begin_run(&self, total: i64) {
        let mut inner = self.lock();
        inner.status = Status::Running;
        inner.total = total;
        inner.done = 0;
        inner.ok = 0;
        inner.fail = 0;
        inner.current = String::new();
    }

    pub fn set_progress(&self, done: i64, ok: i64, fail: i64) {
        let mut inner = self.lock();
        inner.done = done;
        inner.ok = ok;
        inner.fail = fail;
    }

    pub fn set_current(&self, current: impl Into<String>) {
        self.lock().current = current.into();
    }

    pub fn snapshot(&self) -> Snapshot {
        let inner = self.lock();
        Snapshot {
            status: inner.status,
            total: inner.total,
            done: inner.done,
            ok: inner.ok,
            fail: inner.fail,
            current: inner.current.clone(),
            logs: inner
                .logs
                .iter()
                .skip(inner.logs.len().saturating_sub(40))
                .cloned()
                .collect(),
        }
    }
}

#[derive(Default, Clone)]
pub struct Registry {
    states: Arc<Mutex<HashMap<String, Arc<TaskState>>>>,
}

impl Registry {
    pub fn get(&self, id: &str) -> Arc<TaskState> {
        let mut states = self.states.lock().unwrap_or_else(|p| p.into_inner());
        states
            .entry(id.to_string())
            .or_insert_with(|| Arc::new(TaskState::new(id)))
            .clone()
    }

    /// 只查询已存在的状态，不创建。
    pub fn lookup(&self, id: &str) -> Option<Snapshot> {
        let states = self.states.lock().unwrap_or_else(|p| p.into_inner());
        states.get(id).map(|st| st.snapshot())
    }

    pub fn all(&self) -> Vec<Arc<TaskState>> {
        self.states
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .cloned()
            .collect()
    }
}

#[derive(Debug)]
struct LimiterInner {
    limit: usize,
    active: usize,
}

/// 同时运行的任务数上限；上限可随时调整。
#[derive(Debug)]
pub struct ConcurrencyLimiter {
    inner: Mutex<LimiterInner>,
    notify: Notify,
}

impl ConcurrencyLimiter {
    pub fn new(limit: usize) -> Self {
        Self {
            inner: Mutex::new(LimiterInner {
                limit: limit.max(1),
                active: 0,
            }),
            notify: Notify::new(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, LimiterInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn set_limit(&self, limit: usize) {
        self.lock().limit = limit.max(1);
        self.notify.notify_waiters();
    }

    /// 取得一个名额；排队期间被停止则返回 false。
    pub async fn acquire(&self, stop: &CancellationToken) -> bool {
        loop {
            // 先登记等待再检查名额，避免错过释放时的唤醒。
            let notified = self.notify.notified();
            {
                let mut inner = self.lock();
                if inner.active < inner.limit {
                    inner.active += 1;
                    return true;
                }
            }
            tokio::select! {
                _ = stop.cancelled() => return false,
                _ = notified => {}
            }
        }
    }

    pub fn release(&self) {
        self.lock().active -= 1;
        self.notify.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn limiter_blocks_then_admits() {
        let limiter = ConcurrencyLimiter::new(1);
        let stop = CancellationToken::new();
        assert!(limiter.acquire(&stop).await);

        // 名额已满：第二个请求在 100ms 内不应取得
        let second = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            limiter.acquire(&stop),
        )
        .await;
        assert!(second.is_err());

        limiter.release();
        let got = tokio::time::timeout(std::time::Duration::from_secs(2), limiter.acquire(&stop))
            .await
            .unwrap();
        assert!(got);
        limiter.release();

        // 调高上限后，等待者应被唤醒
        assert!(limiter.acquire(&stop).await);
        let limiter = Arc::new(limiter);
        let waiter = {
            let limiter = Arc::clone(&limiter);
            let stop = stop.clone();
            tokio::spawn(async move { limiter.acquire(&stop).await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        limiter.set_limit(2);
        assert!(waiter.await.unwrap());
    }

    #[tokio::test]
    async fn stop_interrupts_waiting() {
        let limiter = ConcurrencyLimiter::new(1);
        let stop = CancellationToken::new();
        assert!(limiter.acquire(&stop).await);
        stop.cancel();
        assert!(!limiter.acquire(&stop).await);
    }

    #[test]
    fn snapshot_trims_logs() {
        let st = TaskState::new("t");
        for i in 0..350 {
            st.log(format!("line {i}"));
        }
        let snap = st.snapshot();
        assert_eq!(snap.logs.len(), 40);
        assert_eq!(&snap.logs.last().unwrap()[9..], "line 349");
    }
}
