# Biligo v2.0

<p align="center">
  <img src="assets/logo.png" alt="Biligo Logo" width="160"/>
</p>

<p align="center">
  哔哩哔哩会员购辅助工具，单文件运行，自带网页控制台，支持 Windows / macOS / Linux。
</p>

## 项目特色

1. **自带网页界面**：单文件开箱即用，电脑和无桌面服务器都能直接部署使用。
2. **多端口实时监控台**：自带独立监控横条（`biligo-hud`），自动识别本机所有端口，一眼看清每个号的状态、有没有抢到以及付款倒计时，不影响抢票运行。
3. **自动校时与提前预热**：开票前自动校准服务器时间并提前建立连接，开售瞬间减少等待耗时。
4. **多线路防拥堵与代理支持**：默认开启多线路自动切换，支持手动配置静态代理，遇到限流或卡顿时自动切线重试。
5. **抢票 + 自动回流**：开票冲刺结束后自动转入回流捡漏，并在退票高峰期自动续抓余票。

## 用前需知

1. Biligo 仅用于**个人学习与研究**，严禁用于商业用途。
2. 禁止使用本软件从事黄牛倒票、恶意囤票等违规或违法行为。
3. 使用者应自行确认行为符合平台规则，由此产生的一切后果由使用者自行承担。

## 快速使用

<details>
<summary>展开查看本地与 Docker 使用说明</summary>

### 1. 启动主程序

从 [Releases](../../releases) 下载对应系统的压缩包并解压：

- **macOS / Linux**：
  ```bash
  chmod +x ./biligo
  ./biligo -config config.yaml
  ```
- **Windows**：直接运行 `biligo.exe`。

启动后在浏览器打开 `http://127.0.0.1:8080/` 即可使用。

> 如需同时开多个窗口，复制一份配置文件修改 `server.addr` 里的端口（如 `127.0.0.1:18081`）即可。

### 2. 启动监控总控台（可选）

同时运行多个端口时，可以打开同目录下的 `biligo-hud`（Windows 为 `biligo-hud.exe`）：

```bash
./biligo-hud -addr 127.0.0.1:19000 -open
```

浏览器打开 `http://127.0.0.1:19000/`，本机已开启的所有端口会自动出现在横条中。

### 3. Docker 部署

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

</details>

## 平台尊重原则

本项目开发者尊重 **哔哩哔哩** 及其会员购票务系统的运营规则、商业权益和公平购票秩序。

本项目不提供、不鼓励也不承诺以下行为：
1. 绕过验证码、人机校验、实名确认或支付确认等平台安全机制。
2. 将本项目用于黄牛倒票、转售牟利或其他破坏公平购票秩序的用途。
3. 承诺抢票成功率或规避平台限制。

## 开源协议

本项目基于 **AGPL-3.0-only** 协议开源。

## 特别鸣谢

- [biliTickerBuy](https://github.com/mikumifa/biliTickerBuy)
- [BHYG](https://github.com/ZianTT/BHYG)
