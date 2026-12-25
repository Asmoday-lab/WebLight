use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::{IntoResponse, Response},
    routing::get,
    serve::ListenerExt,
    Router,
};
use futures_util::{SinkExt, StreamExt};
use http::{
    header::{CONTENT_TYPE, HOST, ORIGIN},
    HeaderMap, StatusCode, Uri,
};
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

// 与 web/index.html 一起编译进单文件；WEBLIGHT_STATIC_DIR 下的文件优先。
const EMBEDDED_HTML: &str = include_str!("../../web/index.html");
const PING_INTERVAL: Duration = Duration::from_secs(25);
const DEDUP_WINDOW: Duration = Duration::from_millis(250);
const MAX_FRAME_SIZE: usize = 4096;

type Tx = mpsc::UnboundedSender<Message>;

#[derive(Clone)]
struct Config {
    addr: String,
    static_dir: PathBuf,
    torch_path: String,
    on_value: String,
    off_value: String,
    ws_path: String,
    allow_origin: String,
}

fn env_or(key: &str, fallback: &str) -> String {
    std::env::var(key)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| fallback.to_string())
}

// Android 上静态 musl 无 /etc/resolv.conf，getaddrinfo(":80") 会当主机名解析并失败；
// 与 Go 的 net.Listen 语义对齐，把 ":port" 展开成显式 IPv4 通配地址。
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
            ws_path: env_or("WEBLIGHT_WS_PATH", "/ws"),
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
    cfg: Arc<Config>,
    clients: Mutex<HashMap<u64, Tx>>,
    dedup: Mutex<Dedup>,
    next_id: AtomicU64,
}

impl AppState {
    fn new(cfg: Config) -> Arc<Self> {
        Arc::new(Self {
            cfg: Arc::new(cfg),
            clients: Mutex::new(HashMap::new()),
            dedup: Mutex::new(Dedup::new()),
            next_id: AtomicU64::new(1),
        })
    }

    fn torch_on(&self) -> bool {
        match fs::read_to_string(&self.cfg.torch_path) {
            Ok(data) => data.trim() != self.cfg.off_value,
            Err(err) => {
                eprintln!("读取手电筒状态失败: {err}");
                false
            }
        }
    }

    fn status(&self) -> &'static str {
        if self.torch_on() {
            "on"
        } else {
            "off"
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

    fn broadcast(&self, state: &str) {
        let msg = Message::from(state);
        let mut clients = self.clients.lock().unwrap_or_else(|e| e.into_inner());
        clients.retain(|_, tx| tx.send(msg.clone()).is_ok());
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
        if self
            .dedup
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_duplicate(seq, &text)
        {
            return;
        }
        if let Err(err) = self.set_torch(&text) {
            eprintln!("WebSocket 控制失败: {err}");
            return;
        }
        // 读回一次作为权威状态，避免重复读 sysfs。
        let current = self.status().to_string();
        self.broadcast(&current);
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
        .write_buffer_size(0)
        .on_upgrade(move |socket| handle_socket(socket, state))
}

async fn handle_socket(socket: WebSocket, state: Arc<AppState>) {
    let (mut sender, mut receiver) = socket.split();
    let id = state.next_id.fetch_add(1, Ordering::Relaxed);
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();
    state
        .clients
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(id, tx);

    // 连上立刻推一次当前状态，前端据此纠正乐观 UI。
    let initial = Message::from(state.status());
    if sender.send(initial).await.is_err() {
        state
            .clients
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
        return;
    }

    let writer = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if sender.send(msg).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(msg)) = receiver.next().await {
        match msg {
            // axum/tungstenite 自动回 pong 与 close 帧。
            Message::Text(text) => state.handle_message(text.as_str()),
            Message::Close(_) => break,
            _ => {}
        }
    }

    state
        .clients
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&id);
    writer.abort();
}

// 保温 ping：对抗老设备 Wi-Fi 省电断链。
async fn ping_loop(state: Arc<AppState>) {
    let mut ticker = tokio::time::interval(PING_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    loop {
        ticker.tick().await;
        let mut clients = state.clients.lock().unwrap_or_else(|e| e.into_inner());
        clients.retain(|_, tx| tx.send(Message::Ping(Vec::<u8>::new().into())).is_ok());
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
    if cfg.on_value.parse::<i64>().is_err() {
        eprintln!("提示: WEBLIGHT_ON_VALUE={:?} 非数字，部分机型可能不生效", cfg.on_value);
    }
    let state = AppState::new(cfg);
    let addr = state.cfg.addr.clone();
    let ws_path = state.cfg.ws_path.clone();
    let app = Router::new()
        .route(&ws_path, get(ws_handler))
        .fallback(static_handler)
        .with_state(state.clone());

    tokio::spawn(ping_loop(state.clone()));

    println!(
        "WebLight (rust) 启动于 {}，WebSocket {}（手电筒节点 {}）",
        addr, ws_path, state.cfg.torch_path
    );
    // tokio 默认不开 TCP_NODELAY：升级响应与首帧状态是两次小包写，
    // Nagle 叠加对端延迟 ACK 会把握手拖慢约 500ms；与 Go 的 net/http 行为对齐。
    let listener = tokio::net::TcpListener::bind(&addr)
        .await?
        .tap_io(|stream| {
            if let Err(err) = stream.set_nodelay(true) {
                eprintln!("设置 TCP_NODELAY 失败: {err}");
            }
        });
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}
