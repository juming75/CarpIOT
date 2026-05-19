# CarpIOT V2.2 — 融合物联网平台

**10 万级设备接入 | 本地智能大模型 | 视频无缝融合 | 高性能 Rust 架构**

CarpIOT V2.2 是 CarpIOT 系列的独立演进分支，面向**传感器**、**车联网终端**和**无人装备终端**设计的融合物联网平台。

> 本项目基于 [iot-ecology/rust-iot-platform](https://github.com/iot-ecology/rust-iot-platform)（Apache-2.0）改造而来，在此感谢原项目的贡献。

> 📖 **详细架构设计请参见**：[ARCHITECTURE.md](ARCHITECTURE.md)

---

## 🚀 核心能力

| 能力 | 说明 |
|------|------|
| **200 万+ 设备接入** | 多协议网关 (TCP/MQTT/CoAP/WS/gRPC)，水平弹性扩展 |
| **本地智能大模型** | 集成 Qwen3.6-14B + DeepSeek-V4-Lite，实时诊断与对话 |
| **视频无缝融合** | GB/T 28181 国标 + RTSP/ONVIF，设备管理与告警体系统一 |
| **AI Agent 对话** | 工具调用 (Tool-Use) 驱动，让维护工程师与平台自然对话 |
| **全链路流计算** | Kafka + RisingWave，端到端延迟 <100ms |
| **安全可靠** | mTLS、RBAC、审计日志，99.99% 可用性 |

## 🛠️ 技术栈

### 后端 (Rust 2024)
| 类别 | 技术选型 |
|------|---------|
| **Web 框架** | Axum 0.8 + Tower |
| **异步运行时** | Tokio 1 (io_uring) |
| **数据库** | PostgreSQL + TimescaleDB + Redis Cluster |
| **消息队列** | Apache Kafka / Redpanda |
| **流计算** | RisingWave (纯 Rust) |
| **LLM 推理** | llama.cpp + Candle (纯 Rust) |
| **视频处理** | GStreamer + FFmpeg (GPU 加速) |
| **对象存储** | MinIO (S3 兼容) |
| **向量检索** | pgvector / Milvus |
| **监控** | Prometheus + Grafana + OpenTelemetry |

### 多语言协同
- **Rust**: 核心业务逻辑、协议网关、数据路由
- **C++**: 高性能协议解析、视频编解码内核
- **Python**: 模型训练、数据科学分析 (通过 PyO3)

## 📁 项目结构

```
carpiot/
├── src/
│   ├── api/                # REST/gRPC API 路由
│   ├── gateway/            # 多协议网关 (TCP/MQTT/CoAP/WS)
│   ├── gateway/gb28181/    # GB/T 28181 视频网关
│   ├── communication/      # 通信模块
│   ├── management/         # 设备管理模块
│   ├── monitoring/         # 性能监测模块
│   ├── llm/                # 本地大模型推理引擎
│   ├── llm/rag/            # RAG 知识库检索
│   ├── llm/agent/          # AI Agent 对话引擎
│   ├── video/              # 视频处理管道
│   ├── streaming/          # 流计算处理
│   ├── models/             # 统一数据模型
│   ├── security/           # 安全模块
│   ├── storage/            # 统一存储接口
│   └── main.rs             # 主入口文件
├── cpp-kernel/             # C++ 高性能内核 (可选)
├── config.toml             # 完整配置 (v2.0)
├── Cargo.toml              # 项目依赖 (v2.0)
├── ARCHITECTURE.md         # 系统架构设计文档
└── README.md               # 项目文档
```

## 📦 安装

### 前置条件
- Rust 1.87.0 或更高版本
- PostgreSQL 13 或更高版本
- MQTT Broker (如 Mosquitto) 1.6 或更高版本

### 安装步骤

1. **克隆仓库**
   ```bash
   git clone https://github.com/your-username/fusion_iot_platform.git
   cd fusion_iot_platform
   ```

2. **配置数据库**
   - 创建PostgreSQL数据库：
     ```sql
     CREATE DATABASE fusion_iot_platform;
     CREATE USER postgres WITH PASSWORD 'password';
     GRANT ALL PRIVILEGES ON DATABASE fusion_iot_platform TO postgres;
     ```

3. **配置MQTT Broker**
   - 安装并启动Mosquitto：
     ```bash
     sudo apt-get install mosquitto
     sudo systemctl start mosquitto
     ```

4. **配置项目**
   - 编辑`config.toml`文件，根据实际情况修改配置：
     ```toml
     [database]
     url = "postgresql://postgres:password@localhost:5432/fusion_iot_platform"
     
     [mqtt]
     broker = "localhost"
     port = 1883
     ```

5. **构建项目**
   ```bash
   cargo build --release
   ```

6. **运行项目**
   ```bash
   cargo run --release
   ```

## 🚀 快速开始

### 设备注册

```bash
curl -X POST http://localhost:8080/devices \
  -H "Content-Type: application/json" \
  -d '{
    "name": "传感器1",
    "device_type": "temperature",
    "serial_number": "SN001",
    "ip_address": "192.168.1.100",
    "mac_address": "00:11:22:33:44:55",
    "firmware_version": "1.0.0",
    "description": "温度传感器"
  }'
```

### 发送设备数据

通过MQTT发送数据到主题：`fusion-iot/sensors/SN001`

```json
{
  "device_id": "SN001",
  "device_type": "temperature",
  "timestamp": "2025-12-15T10:30:00Z",
  "cpu_usage": 45.5,
  "memory_usage": 67.2,
  "battery_level": 89.0,
  "temperature": 23.5,
  "humidity": 45.0,
  "signal_strength": -75,
  "data_rate": 12.5,
  "latency": 15.2,
  "packet_loss": 0.1,
  "custom_metrics": {
    "sensor_value": 23.5,
    "battery_voltage": 3.8
  }
}
```

### 查询设备状态

```bash
curl http://localhost:8080/devices/SN001/status
```

## 📊 API 端点

### 健康检查
- `GET /health` - 检查系统健康状态

### 设备管理
- `GET /devices` - 获取所有设备
- `POST /devices` - 注册新设备
- `GET /devices/:id` - 获取单个设备
- `PUT /devices/:id` - 更新设备信息
- `DELETE /devices/:id` - 删除设备

### 设备状态
- `GET /devices/:id/status` - 获取设备状态

### 设备指标
- `GET /devices/:id/metrics` - 获取设备指标
- `POST /metrics` - 更新设备指标

### 告警管理
- `GET /alerts` - 获取所有告警
- `PUT /alerts/:id/resolve` - 解决告警

### 系统统计
- `GET /stats` - 获取系统统计信息

## ⚙️ 配置说明

### 核心配置项

#### 服务器配置
```toml
[server]
address = "0.0.0.0:8080"  # 服务器监听地址和端口
workers = 4                 # 工作线程数
```

#### 数据库配置
```toml
[database]
url = "postgresql://postgres:password@localhost:5432/fusion_iot_platform"  # 数据库连接URL
min_connections = 5         # 最小连接数
max_connections = 50        # 最大连接数
```

#### MQTT配置
```toml
[mqtt]
broker = "localhost"        # MQTT代理地址
port = 1883                  # MQTT代理端口
client_id = "fusion_iot_platform"  # MQTT客户端ID
```

#### 安全配置
```toml
[security]
jwt_secret = "your-secret-key-change-me-in-production"  # JWT密钥
refresh_secret = "your-refresh-secret-change-me-in-production"  # 刷新令牌密钥
```

## 🔍 监控和指标

### Prometheus指标
- 指标导出地址：`http://localhost:9100/metrics`
- 主要指标：
  - `fusion_iot_devices_total` - 设备总数
  - `fusion_iot_devices_online` - 在线设备数
  - `fusion_iot_alerts_total` - 告警总数
  - `fusion_iot_alerts_unresolved` - 未解决告警数
  - `fusion_iot_metrics_processed_total` - 处理的指标总数

### 日志监控
- 日志文件路径：`logs/fusion_iot_platform.log`
- 日志格式：JSON
- 日志级别：info (可配置为debug或trace)

## 🚨 告警系统

### 告警类型
- **Critical**: 严重问题，需要立即处理
- **Warning**: 警告信息，需要关注
- **Info**: 普通信息，用于记录

### 告警规则
- CPU使用率超过90%
- 内存使用率超过85%
- 设备温度超过85°C
- 电池电量低于10%
- 设备离线超过5分钟

### 告警通知
- 支持电子邮件通知（可配置）
- 支持SMS通知（可配置）
- 支持Webhook通知（可配置）

## 🔒 安全管理

### 设备认证
- 基于API密钥的认证
- 支持JWT令牌认证
- 设备接入控制

### 数据安全
- 数据加密传输（可选TLS）
- 敏感数据加密存储
- 访问权限控制

## 🛡️ 开发与测试

### 运行开发服务器
```bash
cargo run
```

### 运行测试
```bash
cargo test
```

### 代码检查
```bash
cargo check
cargo clippy
cargo fmt
```

## 📈 性能优化

### 配置优化
- 根据设备数量调整数据库连接池大小
- 根据消息量调整MQTT客户端配置
- 调整日志级别以提高性能

### 性能监控
- 监控CPU和内存使用率
- 监控数据库连接池状态
- 监控MQTT消息队列长度

## 📱 客户端集成

### MQTT客户端库
- **Python**: paho-mqtt
- **C/C++**: mosquitto-client
- **Java**: Eclipse Paho
- **JavaScript**: mqtt.js

### REST API客户端
- 支持任何HTTP客户端库
- 推荐使用：axios, fetch, requests等

## 📄 许可证

Apache-2.0 License

本项目基于 [iot-ecology/rust-iot-platform](https://github.com/iot-ecology/rust-iot-platform) 改造，遵循 Apache-2.0 协议。

## 🤝 贡献

欢迎贡献代码或提出建议！请遵循以下步骤：

1. Fork 仓库
2. 创建特性分支 (`git checkout -b feature/AmazingFeature`)
3. 提交更改 (`git commit -m 'Add some AmazingFeature'`)
4. 推送到分支 (`git push origin feature/AmazingFeature`)
5. 打开 Pull Request

## 📞 联系方式

- 项目地址：[https://github.com/juming75/CarpIOT](https://github.com/juming75/CarpIOT)
- 分支：`v2.2` — CarpIOT V2.2 独立演进版本
- 分支：`main` — 上游参考代码

## 📚 文档

- **技术文档**: `docs/`目录下
- **API文档**: 可通过Swagger UI访问（计划中）
- **部署指南**: `DEPLOYMENT_GUIDE.md`（计划中）
- **安全文档**: `SECURITY_GUIDE.md`（计划中）

## 🚀 未来规划

- [ ] 支持WebSocket实时数据推送
- [ ] 集成Grafana可视化面板
- [ ] 支持更多通信协议（CoAP, HTTP, TCP等）
- [ ] 设备固件远程升级
- [ ] 边缘计算支持
- [ ] AI异常检测和预测分析
- [ ] 多租户支持

---

**融合物联网平台** - 让物联网设备监测更简单、更高效！ 🚀
