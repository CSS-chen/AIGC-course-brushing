# report-web

多视频观看进度批量上报（Web 控制台 + 并发任务），由 Python / Flask 版 `report_web.py` 用 Rust 重写。

## 功能

- 首次运行输入 CLASS_ID，自动保存到 `config.json`，之后无需再填
- 每个视频只需配置 VIDEO_RECORD_ID 与 END_TIME（视频总时长）
- 浏览器里增删任务、一键并发运行多个视频
- 支持随时停止、实时进度条与日志
- 配置文件与 Python 版互通：可直接读取 Python 版写出的 `config.json`

## 运行

```
cargo run --release
```

首次运行会提示输入 CLASS_ID，随后在浏览器打开 http://127.0.0.1:8000/。

## 命令行参数

| 参数 | 说明 |
| --- | --- |
| `--host <ADDR>` | 监听地址，默认 `127.0.0.1` |
| `--port <PORT>` | 监听端口，默认 `8000` |
| `--class-id <ID>` | 直接指定 CLASS_ID |
| `--config <PATH>` | 配置文件路径 |

## 配置文件

控制台里修改的全局配置与任务列表都会保存到 `config.json`。

## 与 Python 版的差异

- 依赖：无需安装 Python、Flask、requests，编译后只有一个可执行文件
- 并发：线程换成 tokio 异步任务，同时运行的任务数仍由“并发任务数”限制
- 配置读写：数字字段兼容整数、浮点和数字字符串；未知字段原样保留
- 保存配置时先写临时文件再替换，避免写入中断导致配置损坏

## 项目结构

```
Cargo.toml
src/
  main.rs      Web 服务、API 与启动流程
  config.rs    配置文件读写与规范化
  state.rs     任务状态、注册表与并发限流器
  reporter.rs  上报请求、重试与区间推进
web/
  index.html   控制台页面
```

## 测试

```
cargo test
```
