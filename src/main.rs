//! 多视频观看进度批量上报（Web 控制台 + 并发任务）。
//!
//! 用法：
//!     report-web                              # 启动控制台 http://127.0.0.1:8000
//!     report-web --port 9000
//!     report-web --class-id 1298726456104628224

use std::{
    io::{self, Write},
    net::ToSocketAddrs,
    path::PathBuf,
    sync::{Arc, RwLock},
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::StatusCode,
    response::{Html, IntoResponse},
    routing::{get, post},
};
use clap::Parser;
use serde_json::{Map, Value, json};

mod config;
mod reporter;
mod state;

use config::{Config, Task, load_config, new_id, save_config};
use reporter::start_task;
use state::{ConcurrencyLimiter, Registry};

/// 多视频观看进度上报（Web 控制台）
#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// 监听地址
    #[arg(long, default_value = "127.0.0.1")]
    host: String,

    /// 监听端口
    #[arg(long, default_value_t = 8000)]
    port: u16,

    /// 直接指定 CLASS_ID
    #[arg(long)]
    class_id: Option<String>,

    /// 配置文件路径
    #[arg(long)]
    config: Option<PathBuf>,
}

#[derive(Clone)]
struct AppState {
    cfg: Arc<RwLock<Config>>,
    registry: Registry,
    limiter: Arc<ConcurrencyLimiter>,
    config_path: PathBuf,
}

#[derive(serde::Deserialize, Default)]
struct IdsBody {
    #[serde(default)]
    ids: Option<Vec<String>>,
}

/// 请求体里的 ids：缺省或空数组表示“全部任务”。
fn selected_ids(body: &Bytes) -> Option<Vec<String>> {
    serde_json::from_slice::<IdsBody>(body)
        .ok()
        .and_then(|b| b.ids)
        .filter(|ids| !ids.is_empty())
}

/// 兼容数字、数字字符串等写法（对应 Python 版的 _int / _float）。
fn to_int(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_f64().map(|f| f as i64),
        Value::String(s) => s.trim().parse::<f64>().ok().map(|f| f as i64),
        _ => None,
    }
}

fn to_float(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn to_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.trim().to_string(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn parse_task(obj: &Map<String, Value>) -> Task {
    let text = |key: &str| -> String { obj.get(key).map(to_text).unwrap_or_default() };
    let int = |key: &str, default: i64| -> i64 { obj.get(key).and_then(to_int).unwrap_or(default) };
    Task {
        id: match text("id") {
            id if id.is_empty() => new_id(),
            id => id,
        },
        video_record_id: text("video_record_id"),
        start_time: int("start_time", 0).max(0),
        end_time: int("end_time", 0),
        interval: int("interval", 6).max(1),
        sleep: obj.get("sleep").and_then(to_float).unwrap_or(0.0).max(0.0),
    }
}

const PAGE: &str = include_str!("../web/index.html");

// ========================= Web 应用 =========================
async fn index() -> Html<&'static str> {
    Html(PAGE)
}

async fn api_get_config(State(st): State<AppState>) -> Json<Config> {
    let cfg = st.cfg.read().unwrap_or_else(|p| p.into_inner());
    Json(cfg.clone())
}

async fn api_save_config(State(st): State<AppState>, body: Bytes) -> axum::response::Response {
    // 解析失败时按空对象处理（与 Python 版一致）。
    let data: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let Value::Object(ref map) = data else {
        return (
            StatusCode::OK,
            Json(json!({ "ok": false, "msg": "请求体必须是 JSON 对象" })),
        )
            .into_response();
    };

    let mut cfg = st.cfg.read().unwrap_or_else(|p| p.into_inner()).clone();

    for key in [
        "base_url",
        "class_id",
        "cookie",
        "file_path",
        "course_resource_id",
    ] {
        let Some(value) = map.get(key) else { continue };
        let text = to_text(value);
        match key {
            "base_url" => cfg.base_url = text,
            "class_id" => cfg.class_id = text,
            "cookie" => cfg.cookie = text,
            "file_path" => cfg.file_path = text,
            _ => cfg.course_resource_id = text,
        }
    }

    if let Some(v) = map.get("max_concurrency") {
        cfg.max_concurrency = to_int(v).unwrap_or(5).clamp(1, 20) as u64;
    }
    if let Some(v) = map.get("timeout") {
        cfg.timeout = to_int(v).unwrap_or(15).max(1) as u64;
    }
    if let Some(v) = map.get("retry") {
        cfg.retry = to_int(v).unwrap_or(3).max(1) as u64;
    }

    // 与 Python 版一致：tasks 缺省或为 null 时清空任务列表。
    cfg.tasks = map
        .get("tasks")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_object)
                .map(parse_task)
                .collect()
        })
        .unwrap_or_default();

    st.limiter.set_limit(cfg.max_concurrency as usize);
    save_config(&cfg, &st.config_path);
    *st.cfg.write().unwrap_or_else(|p| p.into_inner()) = cfg;

    (StatusCode::OK, Json(json!({ "ok": true }))).into_response()
}

async fn api_run(State(st): State<AppState>, body: Bytes) -> axum::response::Response {
    let ids = selected_ids(&body);
    let cfg = st.cfg.read().unwrap_or_else(|p| p.into_inner()).clone();

    let selected: Vec<&Task> = cfg
        .tasks
        .iter()
        .filter(|t| ids.as_ref().is_none_or(|ids| ids.contains(&t.id)))
        .collect();
    if selected.is_empty() {
        return (
            StatusCode::OK,
            Json(json!({ "ok": false, "msg": "没有可运行的任务" })),
        )
            .into_response();
    }

    let started: Vec<String> = selected
        .into_iter()
        .filter(|t| start_task(&st.registry.get(&t.id), &cfg, t, Arc::clone(&st.limiter)))
        .map(|t| t.id.clone())
        .collect();

    (
        StatusCode::OK,
        Json(json!({ "ok": true, "started": started })),
    )
        .into_response()
}

async fn api_stop(State(st): State<AppState>, body: Bytes) -> Json<Value> {
    let ids = selected_ids(&body);
    let mut n = 0;
    for state in st.registry.all() {
        if ids
            .as_ref()
            .is_some_and(|ids| !ids.iter().any(|id| id == state.id()))
        {
            continue;
        }
        state.stop();
        n += 1;
    }
    Json(json!({ "ok": true, "stopped": n }))
}

async fn api_status(State(st): State<AppState>) -> Json<Value> {
    let ids: Vec<String> = st
        .cfg
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .tasks
        .iter()
        .map(|t| t.id.clone())
        .collect();

    let mut out = Map::new();
    for id in ids {
        if let Some(snapshot) = st.registry.lookup(&id) {
            out.insert(id, serde_json::to_value(snapshot).unwrap_or(Value::Null));
        }
    }
    Json(Value::Object(out))
}

fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/api/config", get(api_get_config).post(api_save_config))
        .route("/api/run", post(api_run))
        .route("/api/stop", post(api_stop))
        .route("/api/status", get(api_status))
        .with_state(state)
}

// ========================= 入口 =========================
fn main() {
    let args = Args::parse();

    let config_path = args.config.unwrap_or_else(|| PathBuf::from("config.json"));
    let mut cfg = load_config(&config_path);

    if let Some(cid) = args.class_id.map(|c| c.trim().to_string()) {
        if !cid.is_empty() {
            cfg.class_id = cid;
        }
    }

    // 首次运行：交互式录入 CLASS_ID 并持久化
    if cfg.class_id.is_empty() {
        println!("{}", "=".repeat(58));
        println!(" 首次运行：请输入 CLASS_ID（会保存到配置文件，下次自动读取）");
        println!("{}", "=".repeat(58));
        let mut line = String::new();
        let _ = io::stdout().flush();
        if io::stdin().read_line(&mut line).is_err() {
            line.clear();
        }
        let cid = line.trim().to_string();
        if cid.is_empty() {
            println!("未输入，可在 Web 界面里补充。");
        } else {
            cfg.class_id = cid;
            println!("已保存。");
        }
    }

    save_config(&cfg, &config_path);
    let limiter = Arc::new(ConcurrencyLimiter::new(cfg.max_concurrency as usize));

    let shown_class_id = if cfg.class_id.is_empty() {
        "(未设置)".to_string()
    } else {
        cfg.class_id.clone()
    };
    println!();
    println!("  配置文件 : {}", config_path.display());
    println!("  CLASS_ID : {shown_class_id}");
    println!("  控制台   : http://{}:{}/", args.host, args.port);
    println!();

    let Some(addr) = (args.host.as_str(), args.port)
        .to_socket_addrs()
        .ok()
        .and_then(|mut it| it.next())
    else {
        eprintln!("无法解析监听地址 {}:{}", args.host, args.port);
        std::process::exit(1);
    };

    let state = AppState {
        cfg: Arc::new(RwLock::new(cfg)),
        registry: Registry::default(),
        limiter,
        config_path,
    };
    let app = build_router(state);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("创建 tokio 运行时失败");
    runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .unwrap_or_else(|e| {
                eprintln!("监听 {addr} 失败：{e}");
                std::process::exit(1);
            });
        if let Err(e) = axum::serve(listener, app).await {
            eprintln!("服务异常退出：{e}");
            std::process::exit(1);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        path::PathBuf,
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    struct TempConfig(PathBuf);

    impl TempConfig {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!("report-web-test-{}.json", new_id())))
        }
    }

    impl Drop for TempConfig {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn test_state(cfg: Config, path: PathBuf) -> AppState {
        let limiter = Arc::new(ConcurrencyLimiter::new(cfg.max_concurrency as usize));
        AppState {
            cfg: Arc::new(RwLock::new(cfg)),
            registry: Registry::default(),
            limiter,
            config_path: path,
        }
    }

    async fn serve(router: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        format!("http://{addr}")
    }

    /// 模拟上报服务器：记录收到的表单，并统计同时在处理的请求数。
    #[derive(Clone)]
    struct Upstream {
        delay: Duration,
        seen: Arc<Mutex<Vec<String>>>,
        inflight: Arc<AtomicUsize>,
        max_inflight: Arc<AtomicUsize>,
    }

    impl Upstream {
        fn new(delay_ms: u64) -> Self {
            Self {
                delay: Duration::from_millis(delay_ms),
                seen: Arc::default(),
                inflight: Arc::default(),
                max_inflight: Arc::default(),
            }
        }

        fn seen(&self) -> Vec<String> {
            self.seen.lock().unwrap().clone()
        }
    }

    async fn track_in(upstream: &Upstream) {
        let n = upstream.inflight.fetch_add(1, Ordering::SeqCst) + 1;
        upstream.max_inflight.fetch_max(n, Ordering::SeqCst);
    }

    async fn slow(State(u): State<Upstream>, body: String) -> &'static str {
        track_in(&u).await;
        tokio::time::sleep(u.delay).await;
        u.inflight.fetch_sub(1, Ordering::SeqCst);
        u.seen.lock().unwrap().push(body);
        "ok"
    }

    /// 同一个请求体前两次返回 500，第三次才成功。
    async fn flaky(State(u): State<Upstream>, body: String) -> StatusCode {
        track_in(&u).await;
        let failures = {
            let mut seen = u.seen.lock().unwrap();
            let n = seen.iter().filter(|b| b.ends_with(&body)).count();
            seen.push(format!("flaky {body}"));
            n
        };
        u.inflight.fetch_sub(1, Ordering::SeqCst);
        if failures >= 2 {
            StatusCode::OK
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }

    fn upstream_router(u: Upstream) -> Router {
        Router::new()
            .route("/nin-coursebase/videoRecord/update", post(slow))
            .route("/flaky/nin-coursebase/videoRecord/update", post(flaky))
            .with_state(u)
    }

    async fn get_json(client: &reqwest::Client, url: &str) -> Value {
        client.get(url).send().await.unwrap().json().await.unwrap()
    }

    async fn wait_status(
        client: &reqwest::Client,
        base: &str,
        id: &str,
        want: &[&str],
        timeout: Duration,
    ) -> Value {
        let deadline = Instant::now() + timeout;
        loop {
            let all = get_json(client, &format!("{base}/api/status")).await;
            let status = all.get(id).and_then(|s| s["status"].as_str()).unwrap_or("");
            if want.contains(&status) {
                return all[id].clone();
            }
            assert!(
                Instant::now() < deadline,
                "等待任务 {id} 进入 {want:?} 超时，当前状态：{all}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn task(id: &str, vid: &str, end: i64) -> Task {
        Task {
            id: id.into(),
            video_record_id: vid.into(),
            start_time: 0,
            end_time: end,
            interval: 6,
            sleep: 0.0,
        }
    }

    #[test]
    fn load_config_accepts_python_style_values() {
        let tmp = TempConfig::new();
        let text = r#"{"base_url":"https://example.test/","class_id":"42","max_concurrency":"7","timeout":2.9,"retry":0,"unknown_key":true,"tasks":[{"video_record_id":" 123 ","start_time":"-5","end_time":"20.0","interval":0,"sleep":"0.5"},"junk",{"id":"keep"}]}"#;
        std::fs::write(&tmp.0, text).unwrap();

        let mut cfg = load_config(&tmp.0);
        assert_eq!(cfg.base_url, "https://example.test/");
        assert_eq!(cfg.class_id, "42");
        assert_eq!(cfg.max_concurrency, 7);
        assert_eq!(cfg.timeout, 2);
        assert_eq!(cfg.retry, 1);
        assert_eq!(cfg.extra.get("unknown_key"), Some(&Value::Bool(true)));

        assert_eq!(cfg.tasks.len(), 2);
        let first = &cfg.tasks[0];
        assert!(!first.id.is_empty());
        assert_eq!(first.video_record_id, "123");
        assert_eq!(first.start_time, 0);
        assert_eq!(first.end_time, 20);
        assert_eq!(first.interval, 1);
        assert_eq!(first.sleep, 0.5);
        assert_eq!(cfg.tasks[1].id, "keep");

        // 保存后重新读取应得到同样的内容
        cfg.tasks[0].video_record_id = "changed".into();
        save_config(&cfg, &tmp.0);
        let reloaded = load_config(&tmp.0);
        assert_eq!(reloaded.tasks[0].video_record_id, "changed");
        assert_eq!(reloaded.tasks.len(), 2);
    }

    #[test]
    fn load_config_falls_back_to_defaults() {
        let tmp = TempConfig::new();
        let cfg = load_config(&tmp.0);
        assert_eq!(cfg.base_url, "https://aix.gdcmxy.edu.cn");
        assert_eq!(cfg.max_concurrency, 5);
        assert!(cfg.tasks.is_empty());

        std::fs::write(&tmp.0, "{not json").unwrap();
        let cfg = load_config(&tmp.0);
        assert_eq!(cfg.timeout, 15);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn task_reports_every_interval_and_can_rerun() {
        let upstream = Upstream::new(0);
        let upstream_url = serve(upstream_router(upstream.clone())).await;
        let mut cfg = Config::default();
        cfg.base_url = upstream_url.clone();
        cfg.class_id = "123".into();
        cfg.retry = 1;
        cfg.tasks = vec![task("t1", "9", 13)];
        let tmp = TempConfig::new();
        let base = serve(build_router(test_state(cfg, tmp.0.clone()))).await;
        let client = reqwest::Client::new();

        let started: Value = client
            .post(format!("{base}/api/run"))
            .json(&json!({ "ids": ["t1"] }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(started, json!({ "ok": true, "started": ["t1"] }));

        let final_state = wait_status(
            &client,
            &base,
            "t1",
            &["done", "error"],
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(final_state["status"], "done");
        assert_eq!(final_state["total"], 3);
        assert_eq!(final_state["done"], 3);
        assert_eq!(final_state["ok"], 3);
        assert_eq!(final_state["fail"], 0);
        assert_eq!(final_state["current"], "");

        // 表单编码与 Python 版 urllib.parse.urlencode 的结果一致
        let expected: Vec<String> = ["6", "12", "13"]
            .iter()
            .enumerate()
            .map(|(i, end)| {
                let prev = if i == 0 { 0 } else { (i as i64) * 6 };
                format!("videoTime={end}&watchTime=%5B{prev}%2C{end}%5D&videoRecordId=9&lastTime={end}&classId=123")
            })
            .collect();
        assert_eq!(upstream.seen(), expected);

        // 停止/完成后可以重新运行
        let started: Value = client
            .post(format!("{base}/api/run"))
            .json(&json!({ "ids": ["t1"] }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(started, json!({ "ok": true, "started": ["t1"] }));
        wait_status(
            &client,
            &base,
            "t1",
            &["done", "error"],
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(upstream.seen().len(), 6);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn failed_requests_are_retried() {
        let upstream = Upstream::new(0);
        let upstream_url = serve(upstream_router(upstream.clone())).await;
        let mut cfg = Config::default();
        cfg.base_url = format!("{upstream_url}/flaky");
        cfg.class_id = "123".into();
        cfg.retry = 3;
        cfg.tasks = vec![task("t1", "9", 6)];
        let tmp = TempConfig::new();
        let base = serve(build_router(test_state(cfg, tmp.0.clone()))).await;
        let client = reqwest::Client::new();

        client
            .post(format!("{base}/api/run"))
            .json(&json!({ "ids": null }))
            .send()
            .await
            .unwrap();

        let final_state = wait_status(
            &client,
            &base,
            "t1",
            &["done", "error"],
            Duration::from_secs(10),
        )
        .await;
        assert_eq!(final_state["status"], "done");
        assert_eq!(final_state["ok"], 1);
        assert_eq!(final_state["fail"], 0);
        assert_eq!(upstream.seen().len(), 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stop_interrupts_a_running_task() {
        let upstream = Upstream::new(300);
        let upstream_url = serve(upstream_router(upstream.clone())).await;
        let mut cfg = Config::default();
        cfg.base_url = upstream_url.clone();
        cfg.class_id = "123".into();
        cfg.tasks = vec![task("t1", "9", 100)];
        let tmp = TempConfig::new();
        let base = serve(build_router(test_state(cfg, tmp.0.clone()))).await;
        let client = reqwest::Client::new();

        client
            .post(format!("{base}/api/run"))
            .json(&json!({ "ids": null }))
            .send()
            .await
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while upstream.seen().is_empty() {
            assert!(Instant::now() < deadline, "上游一直没收到请求");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let stopped: Value = client
            .post(format!("{base}/api/stop"))
            .json(&json!({ "ids": ["t1"] }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(stopped, json!({ "ok": true, "stopped": 1 }));

        let final_state =
            wait_status(&client, &base, "t1", &["stopped"], Duration::from_secs(5)).await;
        assert_eq!(final_state["total"], 17);
        assert!(final_state["done"].as_i64().unwrap() < 17);

        let before = upstream.seen().len();
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert_eq!(upstream.seen().len(), before, "停止后不应再有请求");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrency_is_limited() {
        let upstream = Upstream::new(150);
        let upstream_url = serve(upstream_router(upstream.clone())).await;
        let mut cfg = Config::default();
        cfg.base_url = upstream_url.clone();
        cfg.class_id = "123".into();
        cfg.max_concurrency = 2;
        cfg.tasks = vec![task("a", "1", 6), task("b", "2", 6), task("c", "3", 6)];
        let tmp = TempConfig::new();
        let base = serve(build_router(test_state(cfg, tmp.0.clone()))).await;
        let client = reqwest::Client::new();

        client
            .post(format!("{base}/api/run"))
            .json(&json!({ "ids": null }))
            .send()
            .await
            .unwrap();

        for id in ["a", "b", "c"] {
            let s = wait_status(
                &client,
                &base,
                id,
                &["done", "error"],
                Duration::from_secs(5),
            )
            .await;
            assert_eq!(s["status"], "done");
        }
        assert_eq!(upstream.seen().len(), 3);
        assert_eq!(upstream.max_inflight.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn queued_task_can_be_stopped() {
        let upstream = Upstream::new(600);
        let upstream_url = serve(upstream_router(upstream.clone())).await;
        let mut cfg = Config::default();
        cfg.base_url = upstream_url.clone();
        cfg.class_id = "123".into();
        cfg.max_concurrency = 1;
        cfg.tasks = vec![task("a", "1", 6), task("b", "2", 6)];
        let tmp = TempConfig::new();
        let base = serve(build_router(test_state(cfg, tmp.0.clone()))).await;
        let client = reqwest::Client::new();

        client
            .post(format!("{base}/api/run"))
            .json(&json!({ "ids": null }))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            get_json(&client, &format!("{base}/api/status")).await["b"]["status"],
            "waiting"
        );

        let stopped: Value = client
            .post(format!("{base}/api/stop"))
            .json(&json!({ "ids": ["b"] }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(stopped, json!({ "ok": true, "stopped": 1 }));

        let b = wait_status(&client, &base, "b", &["stopped"], Duration::from_secs(5)).await;
        assert_eq!(b["done"], 0);
        let a = wait_status(
            &client,
            &base,
            "a",
            &["done", "error"],
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(a["status"], "done");
        assert_eq!(upstream.seen().len(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn config_api_saves_and_clamps() {
        let tmp = TempConfig::new();
        let base = serve(build_router(test_state(Config::default(), tmp.0.clone()))).await;
        let client = reqwest::Client::new();

        let saved: Value = client
            .post(format!("{base}/api/config"))
            .json(&json!({
                "base_url": " https://example.test ",
                "class_id": "42",
                "cookie": "sid=abc",
                "max_concurrency": "99",
                "timeout": 0,
                "retry": 2.5,
                "tasks": [
                    { "video_record_id": " 7 ", "start_time": "-1", "end_time": "20", "interval": 0, "sleep": "-2" },
                    "not a task"
                ]
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(saved, json!({ "ok": true }));

        let cfg: Value = get_json(&client, &format!("{base}/api/config")).await;
        assert_eq!(cfg["base_url"], "https://example.test");
        assert_eq!(cfg["class_id"], "42");
        assert_eq!(cfg["cookie"], "sid=abc");
        assert_eq!(cfg["max_concurrency"], 20);
        assert_eq!(cfg["timeout"], 1);
        assert_eq!(cfg["retry"], 2);
        assert_eq!(cfg["tasks"].as_array().unwrap().len(), 1);
        assert_eq!(cfg["tasks"][0]["video_record_id"], "7");
        assert_eq!(cfg["tasks"][0]["start_time"], 0);
        assert_eq!(cfg["tasks"][0]["interval"], 1);
        assert_eq!(cfg["tasks"][0]["sleep"], 0.0);
        assert!(!cfg["tasks"][0]["id"].as_str().unwrap().is_empty());

        // 已写入磁盘
        let on_disk: Value =
            serde_json::from_str(&std::fs::read_to_string(&tmp.0).unwrap()).unwrap();
        assert_eq!(on_disk["class_id"], "42");

        // 非法请求体不影响现有配置
        let saved: Value = client
            .post(format!("{base}/api/config"))
            .body("not json")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(saved["ok"], false);
        let cfg: Value = get_json(&client, &format!("{base}/api/config")).await;
        assert_eq!(cfg["class_id"], "42");
        let page = client
            .get(format!("{base}/"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(page.contains("视频观看进度上报控制台"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn run_rejects_unknown_task() {
        let tmp = TempConfig::new();
        let base = serve(build_router(test_state(Config::default(), tmp.0.clone()))).await;
        let client = reqwest::Client::new();

        let resp: Value = client
            .post(format!("{base}/api/run"))
            .json(&json!({ "ids": ["nope"] }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resp, json!({ "ok": false, "msg": "没有可运行的任务" }));

        let resp: Value = client
            .post(format!("{base}/api/stop"))
            .json(&json!({ "ids": null }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resp, json!({ "ok": true, "stopped": 0 }));
    }
}
