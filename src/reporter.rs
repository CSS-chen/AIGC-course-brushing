//! 上报逻辑：构造请求、重试、按区间推进进度。

use std::{sync::Arc, time::Duration};

use reqwest::{
    Client, StatusCode,
    header::{ACCEPT_ENCODING, COOKIE, HeaderMap, HeaderName, HeaderValue, ORIGIN, REFERER},
};
use tokio_util::sync::CancellationToken;

use crate::{
    config::{Config, Task},
    state::{ConcurrencyLimiter, Status, TaskState},
};

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

const UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36 Edg/154.0.0.0";

fn static_headers() -> HeaderMap {
    let pairs: &[(&str, &str)] = &[
        ("User-Agent", UA),
        ("Pragma", "no-cache"),
        ("Cache-Control", "no-cache"),
        ("sec-ch-ua-platform", "\"Windows\""),
        ("X-Requested-With", "XMLHttpRequest"),
        (
            "sec-ch-ua",
            "\"Not/A)Brand\";v=\"8\", \"Chromium\";v=\"154\", \"Edge\";v=\"154\"",
        ),
        (
            "Content-Type",
            "application/x-www-form-urlencoded; charset=UTF-8",
        ),
        ("sec-ch-ua-mobile", "?0"),
        ("Sec-Fetch-Site", "same-origin"),
        ("Sec-Fetch-Mode", "cors"),
        ("Sec-Fetch-Dest", "empty"),
        (
            "Accept-Language",
            "zh-CN,zh;q=0.9,en;q=0.8,en-GB;q=0.7,en-US;q=0.6",
        ),
    ];
    let mut headers = HeaderMap::new();
    for (name, value) in pairs {
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            headers.insert(name, value);
        }
    }
    headers
}

/// 为一个任务建立独立的会话（Cookie 等取自当前配置快照）。
fn build_client(cfg: &Config) -> Result<Client, BoxError> {
    let mut headers = static_headers();
    headers.insert(ORIGIN, HeaderValue::from_str(cfg.base_url.trim())?);
    headers.insert(COOKIE, HeaderValue::from_str(cfg.cookie.trim())?);
    // Accept-Encoding 与响应解压交给 reqwest（gzip / deflate）。
    headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("gzip, deflate"));

    Ok(Client::builder()
        .default_headers(headers)
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

/// 发送一个区间，失败时重试。返回是否成功；被停止时立即返回 false。
async fn send_one(
    client: &Client,
    url: &str,
    payload: &[(&str, &str)],
    referer: Option<&HeaderValue>,
    timeout: Duration,
    retry: u64,
    stop: &CancellationToken,
    state: &TaskState,
) -> bool {
    for attempt in 1..=retry {
        if stop.is_cancelled() {
            return false;
        }
        let mut req = client.post(url).form(payload).timeout(timeout);
        if let Some(r) = referer {
            req = req.header(REFERER, r);
        }

        match req.send().await {
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                let flat: String = body.split(['\n', '\r']).collect::<Vec<_>>().join(" ");
                let brief: String = flat.trim().chars().take(120).collect();
                if status == StatusCode::OK {
                    state.log(format!("-> 200 OK  {brief}"));
                    return true;
                }
                state.log(format!("-> HTTP {}  {brief}", status.as_u16()));
            }
            Err(e) => {
                state.log(format!("-> 请求异常({attempt}/{retry}): {e}"));
            }
        }
        if attempt < retry {
            // 可被停止打断的重试等待
            tokio::select! {
                _ = stop.cancelled() => return false,
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
        }
    }
    state.log("!! 放弃该区间");
    false
}

pub async fn run_task(
    state: &TaskState,
    cfg: &Config,
    task: &Task,
    stop: &CancellationToken,
) -> Result<(), BoxError> {
    let base_url = cfg.base_url.trim_end_matches('/');
    let url = format!("{base_url}/nin-coursebase/videoRecord/update");

    let vid = task.video_record_id.trim();
    let class_id = cfg.class_id.trim();
    let interval = task.interval.max(1);
    let start = task.start_time.max(0);
    let end = task.end_time;
    let gap = task.sleep.max(0.0);
    let timeout = Duration::from_secs(cfg.timeout.max(1));
    let retry = cfg.retry.max(1);

    if vid.is_empty() {
        state.log("缺少 VIDEO_RECORD_ID，已中止");
        state.set_status(Status::Error);
        return Ok(());
    }
    if class_id.is_empty() {
        state.log("缺少 CLASS_ID，请在全局配置中填写");
        state.set_status(Status::Error);
        return Ok(());
    }
    if end <= start {
        state.log(format!("结束秒({end}) 必须大于起始秒({start})，已中止"));
        state.set_status(Status::Error);
        return Ok(());
    }

    let total = (end - start + interval - 1) / interval;
    state.begin_run(total);

    // Referer 仅原样回传给服务器；值无法作为合法请求头时退化为不带。
    let referer_text = format!(
        "{base_url}/nin_files_v1.0/zykfilesinterface/gotoViewResource?filePath={}&courseResourceId={}&videoRecordId={vid}&classId={class_id}&lastTime={end}",
        cfg.file_path, cfg.course_resource_id
    );
    let referer = HeaderValue::from_str(&referer_text).ok();

    let client = build_client(cfg)?;
    state.log(format!(
        "开始 → videoRecordId={vid}  区间[{start},{end}]  共 {total} 个包"
    ));

    let (mut cur, mut idx, mut ok, mut fail) = (start, 0i64, 0i64, 0i64);
    while cur < end {
        if stop.is_cancelled() {
            break;
        }

        let prev = cur;
        cur = (cur + interval).min(end);
        idx += 1;

        let video_time = cur.to_string();
        let watch_time = format!("[{prev},{cur}]");
        let payload = [
            ("videoTime", video_time.as_str()),
            ("watchTime", watch_time.as_str()),
            ("videoRecordId", vid),
            ("lastTime", video_time.as_str()),
            ("classId", class_id),
        ];
        state.set_current(format!("[{idx}/{total}] {prev}→{cur}"));

        let sent = tokio::select! {
            _ = stop.cancelled() => false,
            sent = send_one(
                &client, &url, &payload, referer.as_ref(), timeout, retry, stop, state,
            ) => sent,
        };
        if sent {
            ok += 1;
        } else {
            fail += 1;
        }
        state.set_progress(idx, ok, fail);

        // 每包间隔（可被停止打断）；最后一个包之后不再等待
        if gap > 0.0 && cur < end {
            tokio::select! {
                _ = stop.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_secs_f64(gap)) => {}
            }
        }
    }

    if stop.is_cancelled() {
        state.log(format!("已停止：成功 {ok}，失败 {fail}"));
        state.finish_run(Status::Stopped);
    } else {
        state.log(format!("完成：成功 {ok}，失败 {fail}"));
        state.finish_run(Status::Done);
    }
    Ok(())
}

/// 启动一个任务（排队 → 运行）。已有同名任务在跑时返回 false。
pub fn start_task(
    state: &Arc<TaskState>,
    cfg: &Config,
    task: &Task,
    limiter: Arc<ConcurrencyLimiter>,
) -> bool {
    if state.is_running() {
        state.log("该任务正在运行中");
        return false;
    }

    let stop = state.begin();
    let state = Arc::clone(state);
    let (cfg, task) = (cfg.clone(), task.clone());

    tokio::spawn(async move {
        let released = limiter.acquire(&stop).await;
        if released {
            if let Err(e) = run_task(&state, &cfg, &task, &stop).await {
                state.log(format!("异常终止: {e}"));
                state.set_status(Status::Error);
            }
            limiter.release();
        } else {
            state.log("排队中被停止");
            state.set_status(Status::Stopped);
        }
        state.finish();
    });
    true
}
