# WebLight

旧安卓手机（ARMv7）跑 Rust 服务端读写闪光灯 sysfs，浏览器与 Windows 托盘客户端通过 80 端口的 WebSocket 控制开关。

[![Build](https://github.com/Asmoday-lab/WebLight/actions/workflows/build.yml/badge.svg)](https://github.com/Asmoday-lab/WebLight/actions/workflows/build.yml)
![Rust](https://img.shields.io/badge/Rust-stable-000000?logo=rust&logoColor=white)
![.NET](https://img.shields.io/badge/.NET-10-512BD4?logo=dotnet&logoColor=white)
![Port](https://img.shields.io/badge/port-80-brightgreen)
![Deps](https://img.shields.io/badge/server-axum%20%2B%20tokio-blue)

## 工作原理

```mermaid
flowchart LR
    B["浏览器<br/>/light/"] <-->|"3 × WebSocket"| N["nginx :80"]
    C["Windows 托盘<br/>3 × ClientWebSocket"] <-->|"WebSocket /ws"| N
    N <-->|"proxy_pass"| S["weblight_arm<br/>手机 :80"]
    S -->|"写 sysfs"| T["/sys/class/leds/flashlight/brightness"]
```

一次点击：3 条连接各发一次 `seq:on` → 服务端按 `seq` 去重 → 写一次 sysfs → 向所有连接广播状态。单条连接丢包时其余两条仍会到达，重复包直接丢弃。全程只占 80 一个端口。

## 快速开始

### 服务端（手机，需 root）

从 [Releases](https://github.com/Asmoday-lab/WebLight/releases) 下载 `WebLight-Server-v*.zip`，解压后：

```bash
mkdir -p /data/weblight
cp weblight_arm index.html /data/weblight/
chmod 755 /data/weblight/weblight_arm
/data/weblight/weblight_arm
```

服务端是单个静态链接二进制（`armv7-unknown-linux-musleabihf`，约 1 MB），页面已内嵌进二进制，单文件即可运行；同目录存在 `index.html` 时优先读取外部文件，便于不改二进制替换页面。支持 Android 4.4 / Linux 3.4，无需 glibc 或 bionic。

局域网访问 `http://手机IP/`。开机自启用 `scripts/weblight.sh`：Magisk 放 `/data/adb/service.d/`，传统 init 放 `/etc/init.d/`。

### nginx（可选）

挂到已有站点的 `/light/` 下：

```nginx
location = /light { return 301 /light/; }

location /light/ {
    proxy_pass http://192.168.1.11:80/;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_read_timeout 3600s;
}
```

`proxy_pass` 末尾的 `/` 不能少；`Host` 必须用 `$http_host`，`$host` 会丢端口导致同源校验 403。页面按自身路径推导 WebSocket 地址，无需额外配置。

### 客户端（Windows）

下载 `WebLight-Desktop-Client-v*.zip`，双击 `WebLight.exe`，托盘右键 →「设置…」填地址、录热键。需安装 [.NET 10 桌面运行时](https://dotnet.microsoft.com/download/dotnet/10.0)（framework-dependent 单文件，exe 约 1 MB）。

## 热键

点「点此录制」依次按下要用的键，停手约 1 秒自动完成，`Esc` 取消。

- 任意键组合：`End+PageDown`、`Ctrl+Alt+K`、`Win+Shift+F5`、`F8` 都可以。
- 触发条件是按下键集合与配置**完全相等**，与顺序无关；命中时只吞掉触发那一下。
- 组合里的键按下期间被占用，例如设 `End+PageDown` 后单独按 `End` 仍可用，但组合期间不再翻页。
- 单个字母/数字/符号会和打字冲突，一律拒绝；要单键请用 `F1`~`F24`。
- 左右 `Ctrl`/`Alt`/`Shift` 与两个 `Win` 键自动归一化，录右 Ctrl 按左 Ctrl 同样生效。
- `--settings` 启动可直接弹出设置窗口。客户端不写日志文件。

## 配置

`config_v2.ini` 与 exe 同目录，两行（默认热键 `Ctrl+F12`）：

```ini
35,34
http://192.168.1.11
```

第一行是虚拟键码列表（`35,34` = `End+PageDown`），第二行是服务器地址，可带路径前缀如 `http://域名/light`。旧三行配置读取时自动迁移。

服务端环境变量均可省略：

| 变量 | 默认值 | 说明 |
|---|---|---|
| `WEBLIGHT_ADDR` | `:80` | 监听地址，`:` 开头自动展开为 `0.0.0.0:port` |
| `WEBLIGHT_STATIC_DIR` | 可执行文件所在目录 | 静态页目录，`index.html` 缺失时回退到内嵌版本 |
| `WEBLIGHT_TORCH_PATH` | `/sys/class/leds/flashlight/brightness` | 手电筒节点 |
| `WEBLIGHT_ON_VALUE` | `100` | 开灯写入值 |
| `WEBLIGHT_OFF_VALUE` | `0` | 关灯写入值 |
| `WEBLIGHT_WS_PATH` | `/ws` | WebSocket 路径 |
| `WEBLIGHT_ALLOW_ORIGIN` | 空（仅同源） | 允许的 Origin，`*` 放开 |

## 接口

- `GET /ws` — 唯一动态端点。连上即推当前状态；收到 `seq:state`（如 `1734000000000:on`）或裸 `state` 时写硬件并广播；每 25 秒服务端发 ping 保温。
- `GET /` — 静态页面。

## 常见问题

**为什么用 WebSocket？** `fetch` 每次点击都要新建 TCP，老设备 Wi-Fi 丢包 12%，SYN 一丢就是几百毫秒到数秒的 RTO；SSE 又独占连接。WebSocket 让控制复用已有连接。

**为什么开三条连接？** 单条 TCP 丢包仍会重传。三条并发同一指令，单条丢包 12% 时三条全丢约 0.17%，配合服务端去重只执行一次。

**灯不亮？** 确认 `WEBLIGHT_TORCH_PATH` 存在（机型间节点名不同），再试 `WEBLIGHT_ON_VALUE` 改成 `1` 或 `255`；部分机型要求先授权相机才能点灯。

**HTTPS 页面连不上？** 浏览器拦截 `ws://` 混合内容。页面走 HTTP，或在代理上终结 TLS 改用 `wss://`。

## 目录

| 路径 | 内容 |
|---|---|
| `server-rust/` | Rust 服务端（axum + tokio），单二进制内嵌页面，静态 musl |
| `web/` | 单页前端，3 条连接 + 乐观 UI |
| `client/` | WinForms 托盘客户端，全局热键 + 3 条 `ClientWebSocket` |
| `scripts/` | 手机开机自启脚本 |
| `.github/` | Actions：交叉编译 ARMv7 Rust、发布 Windows 客户端 |

## 构建

Actions 在推 `main`/`master` 或手动触发时产出两个 artifact（`WebLight-Server-Package`、`WebLight-Desktop-Client`）；推 `v` 开头的 tag（如 `v2026.12.12`）会把两个包打成 zip 发布到 Releases。本地：

```bash
rustup target add armv7-unknown-linux-musleabihf
cargo install cargo-zigbuild --locked
cd server-rust && cargo zigbuild --release --target armv7-unknown-linux-musleabihf
cd client && dotnet publish -c Release -o publish
```

服务端产物在 `server-rust/target/armv7-unknown-linux-musleabihf/release/weblight`，打包时重命名为 `weblight_arm` 并附带 `web/index.html`。静态 musl 不依赖 glibc/bionic，可直接跑在 Android 4.4（内核 3.4）上。

仓库原名 `SmartLight`，旧地址自动跳转到 `Asmoday-lab/WebLight`。
