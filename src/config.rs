//! 配置文件读写与规范化。

use std::{
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

pub fn new_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut x = nanos
        ^ (std::process::id() as u64).rotate_left(32)
        ^ COUNTER
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_mul(0x9E37_79B9_7F4A_7C15);

    (0..8)
        .map(|_| {
            // xorshift64*
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            ALPHABET[(x.wrapping_mul(0x2545_F491_4F6C_DD1D) % ALPHABET.len() as u64) as usize]
                as char
        })
        .collect()
}

// 兼容 Python 版写出的配置：数字字段可能是整数、浮点或数字字符串。
fn de_i64<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    let v = Value::deserialize(d)?;
    Ok(match v {
        Value::Number(n) => n.as_f64().unwrap_or(0.0) as i64,
        Value::String(s) => s.trim().parse::<f64>().map(|f| f as i64).unwrap_or(0),
        _ => 0,
    })
}

fn de_f64<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
    let v = Value::deserialize(d)?;
    Ok(match v {
        Value::Number(n) => n.as_f64().unwrap_or(0.0),
        Value::String(s) => s.trim().parse().unwrap_or(0.0),
        _ => 0.0,
    })
}

fn de_u64<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    Ok(de_i64(d)?.max(0) as u64)
}

fn ser_u64_as_f64<S: Serializer>(v: &u64, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_u64(*v)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Task {
    pub id: String,
    pub video_record_id: String,
    #[serde(deserialize_with = "de_i64")]
    pub start_time: i64,
    #[serde(deserialize_with = "de_i64")]
    pub end_time: i64,
    #[serde(deserialize_with = "de_i64")]
    pub interval: i64,
    #[serde(deserialize_with = "de_f64")]
    pub sleep: f64,
}

impl Default for Task {
    fn default() -> Self {
        Self {
            id: String::new(),
            video_record_id: String::new(),
            start_time: 0,
            end_time: 0,
            interval: 6,
            sleep: 0.0,
        }
    }
}

impl Task {
    pub fn normalize(&mut self) {
        if self.id.trim().is_empty() {
            self.id = new_id();
        }
        self.video_record_id = self.video_record_id.trim().to_string();
        self.start_time = self.start_time.max(0);
        self.interval = self.interval.max(1);
        self.sleep = self.sleep.max(0.0);
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub base_url: String,
    pub class_id: String,
    pub cookie: String,
    pub file_path: String,
    pub course_resource_id: String,
    #[serde(deserialize_with = "de_u64", serialize_with = "ser_u64_as_f64")]
    pub max_concurrency: u64,
    #[serde(deserialize_with = "de_u64", serialize_with = "ser_u64_as_f64")]
    pub timeout: u64,
    #[serde(deserialize_with = "de_u64", serialize_with = "ser_u64_as_f64")]
    pub retry: u64,
    pub tasks: Vec<Task>,
    /// Python 版会原样保留配置文件里的未知字段，这里同样带回去。
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            base_url: "https://aix.gdcmxy.edu.cn".to_string(),
            class_id: String::new(),
            cookie: String::new(),
            file_path: String::new(),
            course_resource_id: String::new(),
            max_concurrency: 5,
            timeout: 15,
            retry: 3,
            tasks: Vec::new(),
            extra: Map::new(),
        }
    }
}

impl Config {
    pub fn normalize(&mut self) {
        for t in &mut self.tasks {
            t.normalize();
        }
        self.max_concurrency = self.max_concurrency.clamp(1, 20);
        self.timeout = self.timeout.max(1);
        self.retry = self.retry.max(1);
    }
}

/// 读取配置文件；文件不存在或无法解析时退回默认配置。
pub fn load_config(path: &Path) -> Config {
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(_) => return Config::default(),
    };

    let data = match serde_json::from_str::<Value>(&text) {
        Ok(v) if v.is_object() => v,
        Ok(_) => {
            println!("[warn] 配置文件不是 JSON 对象，使用默认配置");
            return Config::default();
        }
        Err(e) => {
            println!("[warn] 配置文件解析失败，使用默认配置：{e}");
            return Config::default();
        }
    };

    // 先铺默认值，再用文件内容逐键覆盖；tasks 单独处理以跳过非对象元素。
    let mut merged = match serde_json::to_value(Config::default()) {
        Ok(Value::Object(m)) => m,
        _ => return Config::default(),
    };
    let tasks = data.get("tasks").and_then(Value::as_array).and_then(|arr| {
        let list: Vec<Value> = arr.iter().filter(|t| t.is_object()).cloned().collect();
        (!list.is_empty()).then(|| Value::Array(list))
    });
    for (k, v) in data.as_object().unwrap() {
        if k != "tasks" {
            merged.insert(k.clone(), v.clone());
        }
    }
    if let Some(tasks) = tasks {
        merged.insert("tasks".to_string(), tasks);
    }

    match serde_json::from_value::<Config>(Value::Object(merged)) {
        Ok(mut cfg) => {
            cfg.normalize();
            cfg
        }
        Err(e) => {
            println!("[warn] 配置文件字段类型有误，使用默认配置：{e}");
            Config::default()
        }
    }
}

/// 写入配置文件（先写临时文件再替换，避免写一半损坏）。
pub fn save_config(cfg: &Config, path: &Path) {
    let text = match serde_json::to_string_pretty(cfg) {
        Ok(t) => t,
        Err(e) => {
            println!("[warn] 保存配置失败：{e}");
            return;
        }
    };
    let tmp = path.with_extension("json.tmp");
    let result = std::fs::write(&tmp, text).and_then(|_| std::fs::rename(&tmp, path));
    if let Err(e) = result {
        let _ = std::fs::remove_file(&tmp);
        println!("[warn] 保存配置失败：{e}");
    }
}
