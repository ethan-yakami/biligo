# Biligo v2.0

<p align="center">
  <img src="assets/logo.png" alt="Biligo Logo" width="168"/>
</p>

<p align="center">
  <strong>高性能跨平台哔哩哔哩会员购辅助工具 &amp; 全端口实时横条总控台</strong><br/>
  基于 Go 1.25 零依赖后端引擎 + Vue 3 &amp; Element Plus 嵌入式 Web 控制台构建
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Version-v2.0-10b981?style=flat-square" alt="Version v2.0"/>
  <img src="https://img.shields.io/badge/Go-1.25-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.25"/>
  <img src="https://img.shields.io/badge/Vue-3.5-4FC08D?style=flat-square&logo=vuedotjs&logoColor=white" alt="Vue 3"/>
  <img src="https://img.shields.io/badge/Platform-Linux%20%7C%20macOS%20%7C%20Windows-3b82f6?style=flat-square" alt="Platforms"/>
  <img src="https://img.shields.io/badge/License-AGPL--3.0-f59e0b?style=flat-square" alt="AGPL-3.0"/>
</p>

---

## 项目特色

### 1. 单文件免密开箱即用，全平台无缝部署
- 前端静态资源直接嵌入 Go 二进制文件，**单文件即可运行**，零外部运行时依赖，适合无图形界面的 Linux 服务器、macOS 与 Windows 桌面环境。
- v2.0 全面移除繁琐的面板密码校验，同时通过 `localPanelOnly` 仅放行本机回环访问，兼顾多实例操作效率与本地数据安全。

### 2. 独立只读「全端口实时横条总控台（`biligo-hud`）」
- 独立轻量进程，**严格只读、零侵入**，与抢票主进程完全物理隔离，绝不抢占抢票资源。
- 直接读取系统内核 TCP 监听表（Linux `/proc/net/tcp*`、macOS `lsof`、Windows `netstat`），**3 秒自动发现本机 `1~65535` 任意端口**，也支持动态粘贴添加跨机节点。
- 基于原生 SSE 实时推送，提供**紧凑横条列表**与**极简胶囊 HUD** 双视图；出票后自动置顶高亮、播放提示音，并内嵌实时跳动的 **10 分钟支付倒计时**；开票冲刺窗口自动进入静默保护（停止一切轮询）。

### 3. 独立多源 RFC 5905 NTP 精准校时
- 并发向国内权威 NTP 池（阿里云、腾讯云、国家授时中心）进行四时间戳采样，采用最小往返延迟滤波消除网络不对称抖动，UDP 123 受限时无感回退至 B 站 HTTPS 时间戳接口。
- 严格对齐开售整点，避免提前撞墙浪费首发突发令牌。

### 4. 边缘测速优选 + SuperMode 多域名弹性调度
- **开票前全链路预热**：提前完成官方边缘 IP 并发测速择优、TLS 长连接池预热与会话停留状态锚定，开售瞬间省去冷握手耗时。
- **默认开启 SuperMode**：支持多官方 HTTPS 域名实时切换，遇限流（`429`）零等待切至已预热健康域名，单域名触发 `412` 自动 90 秒冷却隔离，识别软风控状态自动重置会话并换域。
- **静态代理专属对冲优化**：直连保持 `400ms` 极速熔断；启用代理时前 8 秒自动放宽至 `1100ms` 并在 `420ms` 触发备用预热域名并发对冲补发，既不误杀正常代理回包，也不干等卡死节点。

### 5. 科学回流引擎与同进程共享检测总线
- 混合模式（`rush_restock`）在开票高密度冲刺后平滑切入低密度回流捡漏，支持售罄/全限流早切熔断与迟到启动自动跳过盲冲。
- 内置同进程回流共享总线（`450ms` 去重合并相同票档检测，严格与首发冲刺物理隔离）、`±15%` 随机轮询抖动、`T+5m / 10m / 15m` 放票波次前自动重预热，以及 `screenList` 异常自愈降级。

### 6. Linux 高并发异步落盘与全开放 API
- Linux 平台自动启用 SQLite `WAL + synchronous=NORMAL` 与有界异步批量事务落盘，并记录 `.000` 毫秒级时间戳，高并发冲刺期热路径零磁盘阻塞且完整保留复盘日志。
- 全部后端能力通过开放 RESTful API 与 SSE 事件流暴露，详见 [`docs/api.md`](docs/api.md)。

---

## 用前需知

1. Biligo 仅用于**个人学习、研究网络并发与票务交互流程**，严禁用于商业用途。
2. 禁止使用本软件从事违法违规行为，包括但不限于黄牛倒票、恶意囤票等。
3. 使用者应自行确认使用行为**符合平台服务条款**。因使用本项目产生的账号限制、订单失败或其他后果，由使用者自行承担。

---

## 本地部署

<details>
<summary>展开查看主程序与 HUD 总控台部署说明</summary>

### 1. 准备文件

从 Release 下载对应系统架构的压缩包并解压，目录结构建议如下：

```text
biligo/
  biligo          # Linux / macOS（Windows 为 biligo.exe）
  biligo-hud      # 实时横条总控台（Windows 为 biligo-hud.exe）
  config.yaml     # 可选，不提供时按默认配置启动
```

可从 `config.example.yaml` 复制一份作为 `config.yaml`：

```yaml
server:
  addr: "127.0.0.1:8080"

database:
  path: "data/biligo.db"

logging:
  levels:
    - info
    - warn
    - error
  color: auto
  file:
    enabled: false
    path: "logs/biligo.log"
```

- `server.addr`：服务监听地址和端口，默认 `127.0.0.1:8080`。
- `database.path`：本地 SQLite 数据库路径，默认 `data/biligo.db`。
- `logging.file.enabled`：是否同时写入日志文件。

### 2. 启动主程序

Linux / macOS：

```bash
chmod +x ./biligo
./biligo -config config.yaml
```

Windows：

```powershell
.\biligo.exe -config config.yaml
```

启动后浏览器直接访问 `http://127.0.0.1:8080/` 即可进入 Web 控制台（免密直进）。

### 3. 启动实时横条总控台（`biligo-hud`）

Linux / macOS：

```bash
chmod +x ./biligo-hud
./biligo-hud -addr 127.0.0.1:19000 -open
```

Windows：

```powershell
.\biligo-hud.exe -addr 127.0.0.1:19000 -open
```

访问 `http://127.0.0.1:19000/` 即可自动发现本机所有在线 Biligo 端口；如需跨机监控远端 Linux 服务器，建议通过 SSH 端口转发（如 `ssh -N -L 28001:127.0.0.1:18080 root@<SERVER_IP>`）后在总控台添加 `127.0.0.1:28001`。

### 4. 常用环境变量

- `BILIGO_ADDR`：覆盖监听地址，例如 `127.0.0.1:18080`。
- `BILIGO_DB`：覆盖数据库路径，例如 `data/biligo.db`。
- `BILIGO_LOG_LEVELS`：日志等级（`info,warn,error`，设 `none` 关闭）。
- `BILIGO_LOG_COLOR`：日志颜色（`auto`、`always`、`never`）。
- `TZ`：时区，推荐 `Asia/Shanghai`。

</details>

## Docker 部署

<details>
<summary>展开查看 Docker 部署说明</summary>

本仓库支持构建内嵌前端的 Docker 镜像，容器启动后仅需映射一个端口即可同时提供 Web 控制台和 `/api`。

```bash
mkdir -p data logs
cp config.example.yaml config.yaml

docker build -t biligo:v2.0 .

docker run -d \
  --name biligo \
  -p 127.0.0.1:8080:8080 \
  -v "$PWD/config.yaml:/app/config.yaml" \
  -v "$PWD/data:/app/data" \
  -v "$PWD/logs:/app/logs" \
  -e TZ="Asia/Shanghai" \
  biligo:v2.0
```

启动后访问 `http://127.0.0.1:8080/`，可通过 `docker logs -f biligo` 查看运行日志。

</details>

---

## 平台尊重原则

本项目开发者尊重 **哔哩哔哩** 及其会员购票务系统的运营规则、商业权益和公平购票秩序。

Biligo 的目标是作为本地个人学习与研究工具，帮助用户理解票务流程、整理本地配置和观察任务状态，而不是绕过平台规则、规避安全校验或制造不公平竞争。使用本项目时，用户应自行确认相关行为符合平台服务条款、活动购票规则、实名规则及当地法律法规。

本项目不提供、不鼓励也不承诺以下行为：

1. 绕过验证码、人机校验、风控确认、实名确认、支付确认等平台安全机制。
2. 使用批量账号、批量下单、高频异常请求等方式占用平台资源。
3. 将本项目用于黄牛倒票、转售牟利、恶意囤票或其他破坏公平购票秩序的用途。
4. 承诺抢票成功率，或暗示可以稳定规避平台限制。

## 开源协议

本项目采用 **GNU Affero General Public License v3.0** 协议开源，SPDX 标识为 `AGPL-3.0-only`。

你可以在 AGPL-3.0 条款下使用、复制、修改和分发本项目。若你修改本项目并通过网络向他人提供服务，应按照 AGPL-3.0 的要求，向该服务的使用者提供对应版本的源代码。

## 特别鸣谢

- [biliTickerBuy](https://github.com/mikumifa/biliTickerBuy) 提供票务交互逻辑参考
- [BHYG](https://github.com/ZianTT/BHYG) 提供风控监测逻辑参考
