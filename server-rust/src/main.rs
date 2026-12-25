use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{
        header::{CONTENT_TYPE, HOST, ORIGIN},
        HeaderMap, StatusCode, Uri,
    },
    response::{IntoResponse, Response},
    routing::get,
    serve::ListenerExt,
    Router,
};
use futures_util::{SinkExt, StreamExt};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::broadcast;

// 与 web/index.html 一起编译进单文件；WEBLIGHT_STATIC_DIR 下的文件优先。
const EMBEDDED_HTML: &str = include_str!("../../web/index.html");
const PING_INTERVAL: Duration = Duration::from_secs(25);
const DEDUP_WINDOW: Duration = Duration::from_millis(250);
const MAX_FRAME_SIZE: usize = 4096;

struct Config {
    addr: String,
    static_dir: PathBuf,
    torch_path: String,
    on_value: String,
    off_value: String,
    allow_origin: String,
}

fn env_or(key: &str, fallback: &str) -> String {
    std::env::var(key)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| fallback.to_string())
}

// Android 上静态 musl 无 /etc/resolv.conf，getaddrinfo(":80") 会当主机名解析并失败；
// 把 ":port" 展开成显式 IPv4 通配地址。
fn normalize_addr(addr: &str) -> String {
    let addr = addr.trim();
    if addr.starts_with(':') {
        format!("0.0.0.0{addr}")
    } else {
        addr.to_string()
    }
}

impl Config {
    fn load() -> Self {
        // 旧设备的 init 环境 cwd 通常是 /，默认从可执行文件所在目录读静态页。
        let exe_dir = std::env::current_exe()
            .ok()
            .and_then(|p| p.parent().map(Path::to_path_buf))
            .unwrap_or_else(|| PathBuf::from("."));
        Self {
            addr: normalize_addr(&env_or("WEBLIGHT_ADDR", ":80")),
            static_dir: PathBuf::from(env_or(
                "WEBLIGHT_STATIC_DIR",
                exe_dir.to_string_lossy().as_ref(),
            )),
            torch_path: env_or(
                "WEBLIGHT_TORCH_PATH",
                "/sys/class/leds/flashlight/brightness",
            ),
            on_value: env_or("WEBLIGHT_ON_VALUE", "100"),
            off_value: env_or("WEBLIGHT_OFF_VALUE", "0"),
            allow_origin: std::env::var("WEBLIGHT_ALLOW_ORIGIN").unwrap_or_default(),
        }
    }
}

struct Dedup {
    max_seq: u64,
    last_cmd: String,
    last_at: Instant,
}

impl Dedup {
    fn new() -> Self {
        Self {
            max_seq: 0,
            last_cmd: String::new(),
            last_at: Instant::now(),
        }
    }

    fn is_duplicate(&mut self, seq: u64, cmd: &str) -> bool {
        let now = Instant::now();
        let duplicate = if seq > 0 {
            if seq <= self.max_seq {
                true
            } else {
                self.max_seq = seq;
                false
            }
        } else {
            cmd == self.last_cmd && now.duration_since(self.last_at) < DEDUP_WINDOW
        };
        if !duplicate {
            self.last_cmd = cmd.to_string();
            self.last_at = now;
        }
        duplicate
    }
}

struct AppState {
    cfg: Config,
    dedup: Mutex<Dedup>,
    updates: broadcast::Sender<&'static str>,
}

impl AppState {
    fn new(cfg: Config) -> Arc<Self> {
        let (updates, _) = broadcast::channel::<&'static str>(16);
        Arc::new(Self {
            cfg,
            dedup: Mutex::new(Dedup::new()),
            updates,
        })
    }

    fn status(&self) -> &'static str {
        match fs::read_to_string(&self.cfg.torch_path) {
            Ok(data) if data.trim() != self.cfg.off_value => "on",
            Ok(_) => "off",
            Err(err) => {
                eprintln!("读取手电筒状态失败: {err}");
                "off"
            }
        }
    }

    fn set_torch(&self, state: &str) -> std::io::Result<()> {
        let value = if state == "on" {
            &self.cfg.on_value
        } else {
            &self.cfg.off_value
        };
        fs::write(&self.cfg.torch_path, value)
    }

    fn handle_message(&self, raw: &str) {
        let mut text = raw.trim().to_ascii_lowercase();
        let mut seq = 0u64;
        if let Some((head, tail)) = text.split_once(':') {
            if let Ok(v) = head.parse::<u64>() {
                seq = v;
                text = tail.trim().to_string();
            }
        }
        if text != "on" && text != "off" {
            return;
        }
        if self.dedup.lock().unwrap().is_duplicate(seq, &text) {
            return;
        }
        if let Err(err) = self.set_torch(&text) {
            eprintln!("WebSocket 控制失败: {err}");
            return;
        }
        // 读回一次作为权威状态，广播给所有连接。
        let _ = self.updates.send(self.status());
    }
}

// 默认同源；WEBLIGHT_ALLOW_ORIGIN 可指定精确值或 *；无 Origin 的 C# 客户端视为可信。
fn origin_allowed(headers: &HeaderMap, allow_origin: &str) -> bool {
    let origin = match headers.get(ORIGIN).and_then(|v| v.to_str().ok()) {
        Some(o) => o,
        None => return true,
    };
    if allow_origin == "*" {
        return true;
    }
    if !allow_origin.is_empty() {
        return origin == allow_origin;
    }
    let host = headers
        .get(HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let origin_host = origin
        .split("://")
        .nth(1)
        .unwrap_or("")
        .split('/')
        .next()
        .unwrap_or("");
    origin_host.eq_ignore_ascii_case(host)
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Response {
    if !origin_allowed(&headers, &state.cfg.allow_origin) {
        return StatusCode::FORBIDDEN.into_response();
    }
    ws.max_message_size(MAX_FRAME_SIZE)
        .max_frame_size(MAX_FRAME_SIZE)
        .on_upgrade(move |socket| handle_socket(socket, state))
}

async fn handle_socket(socket: WebSocket, state: Arc<AppState>) {
    let (mut sender, mut receiver) = socket.split();
    let mut updates = state.updates.subscribe();
    let mut ping = tokio::time::interval(PING_INTERVAL);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ping.tick().await;

    // 连上立刻推一次当前状态，前端据此纠正乐观 UI。
    if sender.send(Message::from(state.status())).await.is_err() {
        return;
    }

    loop {
        tokio::select! {
            incoming = receiver.next() => match incoming {
                Some(Ok(Message::Text(text))) => state.handle_message(text.as_str()),
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                _ => {}
            },
            updated = updates.recv() => match updated {
                Ok(next_state) => {
                    if sender.send(Message::from(next_state)).await.is_err() {
                        break;
                    }
                }
                Err(_) => break,
            },
            _ = ping.tick() => {
                if sender.send(Message::Ping(Vec::<u8>::new().into())).await.is_err() {
                    break;
                }
            }
        }
    }
}

async fn static_handler(State(state): State<Arc<AppState>>, uri: Uri) -> Response {
    let path = uri.path();
    if path != "/" && path != "/index.html" {
        return StatusCode::NOT_FOUND.into_response();
    }
    let html = fs::read_to_string(state.cfg.static_dir.join("index.html"))
        .unwrap_or_else(|_| EMBEDDED_HTML.to_string());
    ([(CONTENT_TYPE, "text/html; charset=utf-8")], html).into_response()
}

async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut sigterm = signal(SignalKind::terminate()).expect("SIGTERM handler");
    let mut sigint = signal(SignalKind::interrupt()).expect("SIGINT handler");
    tokio::select! {
        _ = sigterm.recv() => {}
        _ = sigint.recv() => {}
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = Config::load();
    let state = AppState::new(cfg);
    let addr = state.cfg.addr.clone();
    let app = Router::new()
        .route("/ws", get(ws_handler))
        .fallback(static_handler)
        .with_state(state.clone());

    println!(
        "WebLight (rust) 启动于 {}，WebSocket /ws（手电筒节点 {}）",
        addr, state.cfg.torch_path
    );
    // tokio 默认不开 TCP_NODELAY：升级响应与首帧状态是两次小包写，
    // Nagle 叠加对端延迟 ACK 会把握手拖慢约 500ms。
    let listener = tokio::net::TcpListener::bind(&addr)
        .await?
        .tap_io(|stream| {
            let _ = stream.set_nodelay(true);
        });
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}
