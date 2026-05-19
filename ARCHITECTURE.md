# CarpIOT — 融合物联网平台/系统

> **版本**: v2.2  
> **设计目标**: 200 万+ 物联网终端接入 | 毫秒级实时分析 | 本地智能大模型集成 | 视频无缝融合 | 通讯系统无缝衔接 | 信创全栈兼容 | 高可用弹性扩展  
> **平台定位**: **智慧城市三大独立平台之一** — 融合物联网平台/系统，与融合视频平台/系统、融合通讯平台/系统独立开发、独立部署，通过标准互联互通协议实现无缝协作，避免信息孤岛和重复建设

---

## 一、系统架构总览

```
┌─────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                    🏙️ 智慧城市运营中心 / 上层应用                                          │
│                           Web / 移动端 / 语音助手 / 应急指挥台 / IM 机器人                                │
│                           通过三平台统一 API 网关获取全维度数据                                              │
└───────────────────────────────────────┬─────────────────────────────────────────────────────────────────┘
                                        │
┌───────────────────────────────────────▼─────────────────────────────────────────────────────────────────┐
│         🔗  三大平台互联互通层 (Interoperability Layer) — 确保"独立开发、互联互通"                          │
│                                                                                                         │
│  ┌─────────────────────────────────────────────────────────────────────────────────────────────────┐   │
│  │  ① 统一设备标识协议: 跨平台设备 ID 注册/解析/引用 (UUID + 平台前缀)                               │   │
│  │  ② 统一事件路由协议: 各平台 ↔ Kafka/Redpanda 事件总线 (topic 命名规范: {platform}.{event_type})  │   │
│  │  ③ 统一 API 网关/契约: OpenAPI 3.0 / gRPC Proto / WebHook 回调规范                              │   │
│  │  ④ 统一认证鉴权: OAuth 2.0 + OIDC 跨平台 SSO                                                   │   │
│  │  ⑤ 统一告警联动协议: Alert → Action 标准消息体, 支持跨平台订阅                                              │   │
│  └─────────────────────────────────────────────────────────────────────────────────────────────────┘   │
└───────────────────────────────────────┬─────────────────────────────────────────────────────────────────┘
                                        │
          ┌─────────────────────────────┼─────────────────────────────┐
          │                             │                             │
          ▼                             ▼                             ▼
┌──────────────────────┐  ┌──────────────────────────┐  ┌──────────────────────────┐
│ 🟢 融合物联网平台      │  │ 🔵 融合视频平台            │  │ 🟠 融合通讯平台            │
│ (本系统 · CarpIOT)   │  │ (独立平台 · VideoSys)     │  │ (独立平台 · CommSys)      │
│                      │  │                           │  │                          │
│ ┌──────────────────┐ │  │ ┌──────────────────────┐ │  │ ┌──────────────────────┐ │
│ │ 设备接入层         │ │  │ │ 视频接入网关          │ │  │ │ 通讯接入网关          │ │
│ │ TCP/MQTT/CoAP/   │ │  │ │ GB/T 28181 / JT 1078 │ │  │ │ SIP / XMPP / SMPP    │ │
│ │ LoRaWAN/gRPC     │ │  │ │ RTSP / WebRTC / ONVIF│ │  │ │ MCPTT / MSRP         │ │
│ └──────────────────┘ │  │ └──────────────────────┘ │  │ └──────────────────────┘ │
│ ┌──────────────────┐ │  │ ┌──────────────────────┐ │  │ ┌──────────────────────┐ │
│ │ 数据处理 & 分析    │ │  │ │ 视频存储 & 转码       │ │  │ │ 通话控制 & 媒体服务   │ │
│ │ 流计算 · 时序DB   │ │  │ │ 录像 · AI分析 · 截图 │ │  │ │ 对讲 · IM · 短信     │ │
│ └──────────────────┘ │  │ └──────────────────────┘ │  │ └──────────────────────┘ │
│ ┌──────────────────┐ │  │ ┌──────────────────────┐ │  │ ┌──────────────────────┐ │
│ │ 本地 LLM 推理     │ │  │ │ 视频 AI 分析引擎     │ │  │ │ 录音 & 质量回溯      │ │
│ │ (Qwen3.6/Deep-   │ │  │ │ 目标检测/行为识别    │ │  │ │ 调度 & 会商服务      │ │
│ │ Seek-V4)         │ │  │ │ 车牌/人脸识别       │ │  │ │                     │ │
│ └──────────────────┘ │  │ └──────────────────────┘ │  │ └──────────────────────┘ │
└──────────────────────┘  └──────────────────────────┘  └──────────────────────────┘
          │                             │                             │
          │                             │                             │
          └──────────────┬──────────────┴──────────────┬──────────────┘
                         │                             │
                         ▼                             ▼
          ┌─────────────────────────────────────────────────────────┐
          │              智慧城市终端层 (各系统独立管理)               │
          │                                                         │
          │  🟢 物联网终端: 传感器/车联网/无人装备/智能电表/路灯      │
          │  🔵 视频终端:   摄像头/NVR/DVR/车载DVR/AI相机           │
          │  🟠 通讯终端:   IP电话/对讲机/广播喇叭/门禁/调度台      │
          └─────────────────────────────────────────────────────────┘
```

---

## 二、核心架构原则

| 原则 | 说明 |
|------|------|
| **独立开发 互联互通** | 三大平台独立开发、独立部署、独立演进，通过标准化互联互通协议（统一设备标识、事件路由、API 契约、认证鉴权、告警联动）实现无缝协作，杜绝信息孤岛和重复建设 |
| **水平扩展** | 本平台所有组件无状态设计，通过一致性哈希和分区机制线性扩展 |
| **异步非阻塞** | 本平台全链路基于 Tokio 异步运行时，I/O 非阻塞 |
| **故障隔离** | 本平台每个协议网关独立进程/容器，故障不扩散；跨平台故障不影响各自核心功能 |
| **数据分级** | 热数据（内存/SSD）、温数据（数据库）、冷数据（对象存储） |
| **前后端分离** | REST/gRPC API + WebSocket 实时推送 |
| **开放协议** | 支持标准 IoT/视频/通讯协议，第三方可通过 SDK 或协议直接接入；跨平台接口优先使用 OpenAPI/gRPC/WebHook |

---

## 三、详细架构设计

### 3.1 设备接入层 — 200 万+ 并发连接

#### 3.1.1 连接管理器（Connection Manager）

```
┌─────────────────────────────────────────────────────────────────────────┐
│                       负载均衡器 (LVS / Nginx / HAProxy)                   │
└───────────────────────┬─────────────────────────┬───────────────────────┘
                        │                         │
          ┌─────────────▼──────────┐   ┌──────────▼─────────────┐
          │  Protocol Gateway 1    │   │  Protocol Gateway N    │
          │  (TCP/MQTT/CoAP/HTTP)  │   │  (TCP/MQTT/CoAP/HTTP)  │
          └─────────────┬──────────┘   └──────────┬─────────────┘
                        │                         │
          ┌─────────────▼─────────────────────────▼─────────────┐
          │               Connection Router                       │
          │  一致性哈希 (Consistent Hashing) → 设备ID映射到网关     │
          └─────────────┬─────────────────────────┬─────────────┘
                        │                         │
          ┌─────────────▼──────────┐   ┌──────────▼─────────────┐
          │  Session Store (Redis)  │   │  Device Registry (DB)  │
          │  在线状态 │ 会话元数据   │   │  设备信息 │ 认证凭证    │
          └─────────────────────────┘   └─────────────────────────┘
```

**核心组件**:

```rust
// Rust: 高性能 TCP Socket 服务器 (基于 Tokio)
// 单节点承载 5 万+ 并发 TCP 连接，20 节点即可覆盖 200 万

use tokio::net::TcpListener;

/// 设备连接会话
pub struct DeviceSession {
    pub device_id: String,
    pub connection_id: Uuid,
    pub protocol: ProtocolType,      // TCP, MQTT, CoAP, WS
    pub connected_at: DateTime<Utc>,
    pub last_heartbeat: DateTime<Utc>,
    pub remote_addr: SocketAddr,
    pub metadata: HashMap<String, String>,
    pub tx: mpsc::Sender<Vec<u8>>,  // 下行通道
}

/// 连接管理器 (按设备 ID 分片)
pub struct ConnectionManager {
    sessions: DashMap<String, Arc<Mutex<DeviceSession>>>,  // 无锁并发 Map
    gateway_id: String,
    max_connections: usize,
}
```

**多协议网关矩阵**:

| 协议 | 场景 | 连接方式 | 性能目标 |
|------|------|---------|---------|
| **TCP Socket (自定义)** | 车联网 OBU、无人装备 | 长连接 + 心跳 | 单节点 5 万+ |
| **MQTT (v3.1.1 / v5)** | 传感器、低功耗设备 | QoS 0/1/2 | 单节点 10 万+ |
| **CoAP** | 受限设备 (NB-IoT) | UDP + DTLS | 单节点 20 万+ |
| **HTTP/2 + gRPC** | 视频设备、NVR | Server-Sent Events | 单节点 3 万+ |
| **WebSocket** | Web 端实时数据 | 全双工 | 单节点 5 万+ |
| **GB/T 28181** | 国标安防视频设备 | SIP + RTP | 独立模块 |
| **JT/T 1078** | 交通运输部车载视频标准 | TCP 长连接 + 媒体流 | 独立模块 |

> **JT/T 1078** 是交通运输部发布的车载视频终端标准，广泛应用于**两客一危（客运班车/旅游包车/危险品运输车）**、**公交/出租车**、**网约车/货运车**等车辆监控场景。协议基于 TCP 长连接，视频编码支持 H.264/H.265，音频支持 G.711A/G.726。

**融合通讯协议矩阵**:

| 类别 | 协议 | 场景 | 连接方式 | 性能目标 |
|------|------|------|---------|---------|
| 🟠 **VoIP** | SIP (RFC 3261) | IP 电话/视频通话/调度 | UDP/TCP/TLS | 单节点 5000+ 并发通话 |
| 🟠 **集群对讲** | MCPTT / PoC (3GPP) | 关键通信一键对讲 | SIP + MBMS | 单节点 2000 组并发 |
| 🟠 **即时消息** | XMPP (RFC 6120) | 即时通讯/在线状态/群组 | TCP/TLS | 单节点 5 万+ 并发 |
| 🟠 | MSRP (RFC 4975) | 文件传输/图片共享 | TCP/TLS | 单节点 1 万+ 并发 |
| 🟠 **短信/5G** | SMPP / CMPP | 短消息/行业短信 | TCP | 单节点 5000+ 条/秒 |
| 🟠 **媒体控制** | MGCP / H.248 | 媒体网关控制器 | UDP/TCP | 独立模块 |
| 🟠 **对讲门禁** | SIP 对讲 / RTP | 门口机/室内机/中控 | SIP + RTP | 单节点 5000+ 同时 |
| 🟠 **IP 广播** | SIP 组播 / RTP 组播 | 应急广播/背景音乐 | UDP 组播 | 无限制 |
| 🟠 **融合调度** | GB/T 28181 音频 | 国标音频/视频通话 | SIP + RTP | 独立模块 |

> **JT/T 1078** 是交通运输部发布的车载视频终端标准，广泛应用于**两客一危（客运班车/旅游包车/危险品运输车）**、**公交/出租车**、**网约车/货运车**等车辆监控场景。协议基于 TCP 长连接，视频编码支持 H.264/H.265，音频支持 G.711A/G.726。

#### 3.1.2 C++ 高性能通信内核（可选加速）

对极致性能场景（车联网高频 CAN 数据、无人装备遥测），提供 C++ 内核选项：

```cpp
// C++: 零拷贝环形缓冲区 + io_uring (Linux) / IOCP (Windows)
// 数据直接通过共享内存传递给 Rust 上层

class DeviceRingBuffer {
    std::span<uint8_t> buffer_;       // mmap 共享内存
    std::atomic<size_t> head_;
    std::atomic<size_t> tail_;
    int event_fd_;                     // 唤醒 Rust 事件循环
public:
    bool push(const DevicePacket& pkt);
    bool pop(DevicePacket& pkt);
};
```

---

### 3.2 数据处理 & 流计算层

#### 3.2.1 消息总线架构

```
┌───────────────────────────────────────────────────────────────────────────┐
│                           Apache Kafka / Redpanda                          │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐        │
│  │ raw-      │ │ raw-     │ │ raw-     │ │ raw-     │ │ event-   │        │
│  │ sensor    │ │ vehicle  │ │ drone    │ │ video    │ │ bus      │        │
│  │  (32分区) │ │ (32分区) │ │ (16分区) │ │ (16分区) │ │ (64分区) │        │
│  └──────────┘ └──────────┘ └──────────┘ └──────────┘ └──────────┘        │
└───────────────────────────────────────────────────────────────────────────┘
         │              │              │              │              │
         ▼              ▼              ▼              ▼              ▼
┌──────────────┐ ┌────────────┐ ┌────────────┐ ┌────────────┐ ┌────────────────┐
│ 传感器处理    │ │ 车辆数据处理 │ │ 无人机处理  │ │ 视频处理    │ │ 事件/告警处理   │
│ (RisingWave) │ │(RisingWave)│ │(RisingWave)│ │(FFmpeg+    │ │ (Rule Engine)  │
│              │ │            │ │            │ │ OpenCV)    │ │                │
└──────────────┘ └────────────┘ └────────────┘ └────────────┘ └────────────────┘
```

**主题分区策略**（支撑 200 万+ 设备）：

```rust
// 设备 ID 哈希 → 分区，保证同一设备数据有序
pub fn resolve_partition(device_id: &str, total_partitions: u32) -> u32 {
    let hash = murmur3_x86_32(device_id.as_bytes(), 0);
    hash % total_partitions
}

// Kafka 配置建议
pub struct KafkaConfig {
    pub num_partitions: u32,         // 每主题 64-128 分区
    pub replication_factor: u32,     // 3 (跨机架)
    pub retention_ms: u64,           // raw 数据 7 天, 聚合数据 30 天
    pub segment_bytes: u64,          // 1GB
}
```

#### 3.2.2 时序数据处理

实时流使用 **RisingWave**（Rust 实现，与项目语言一致）：

```sql
-- RisingWave 物化视图: 实时设备健康分
CREATE MATERIALIZED VIEW device_health_score AS
SELECT
    device_id,
    window_start,
    AVG(cpu_usage) AS avg_cpu,
    AVG(memory_usage) AS avg_mem,
    AVG(packet_loss) AS avg_pl,
    -- 综合健康评分算法
    (100 - (AVG(cpu_usage) * 0.4 + AVG(memory_usage) * 0.3 + AVG(packet_loss) * 100 * 0.3))
        AS health_score
FROM TUMBLE(device_metrics, ts, INTERVAL '30 seconds')
GROUP BY device_id, window_start;
```

---

### 3.3 智能分析层 — 本地大模型集成

#### 3.3.1 大模型选型分析

| 模型 | 参数量 | 推理硬件 | 量化支持 | 适用场景 | 推荐度 |
|------|--------|---------|---------|---------|-------|
| **Qwen3.6-14B** | 14B | 单卡 A100/RTX4090 | GGUF 4bit → 8GB | 故障诊断、对话 | ⭐⭐⭐⭐⭐ |
| **Qwen3.6-32B** | 32B | 双卡 A100/RTX4090 | GGUF 4bit → 18GB | 复杂推理、多模态 | ⭐⭐⭐⭐ |
| **Qwen3.6-72B** | 72B | 4卡 A100 | AWQ 4bit → 40GB | 代码生成、深度分析 | ⭐⭐⭐ |
| **DeepSeek-V4-67B** | 67B | 4卡 A100 | AWQ/GGUF → 38GB | 长文本分析、报告生成 | ⭐⭐⭐⭐ |
| **DeepSeek-V4-Coder** | 33B | 2卡 A100 | GGUF 4bit → 19GB | 代码辅助、规则脚本 | ⭐⭐⭐ |
| **DeepSeek-V4-Lite** | 16B | 单卡 | GGUF 4bit → 9GB | 轻量推理、实时对话 | ⭐⭐⭐⭐⭐ |

**推荐部署方案**:

```
┌──────────────────────────────────────────────────────────────────────────┐
│                        本地 LLM 推理集群                                    │
│                                                                          │
│  ┌──────────────────────┐    ┌──────────────────────────────────┐        │
│  │ 主推理引擎 (Primary)   │    │ 辅助推理引擎 (Auxiliary)         │        │
│  │ Qwen3.6-14B (8GB)    │    │ DeepSeek-V4-Lite (9GB)         │        │
│  │ → 实时诊断 & 对话      │    │ → 批量分析 & 长文本报告          │        │
│  │ → 1 台 RTX 4090       │    │ → 1 台 RTX 4090               │        │
│  └──────────────────────┘    └──────────────────────────────────┘        │
│                                                                          │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │ 模型路由 (LLM Router)                                                │  │
│  │ • 简单问答/实时告警 → Qwen3.6-14B (低延迟 <500ms)                    │  │
│  │ • 复杂故障分析/多步骤推理 → DeepSeek-V4-Lite                         │  │
│  │ • 视频理解/多模态分析 → Qwen3.6-32B (带视觉能力)                     │  │
│  │ • 报告生成/批量分析 → 异步队列 → DeepSeek-V4-67B (如果部署)          │  │
│  └────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────┘
```

**推荐首选**: 部署 **Qwen3.6-14B (GGUF 4bit)** 为主推理引擎 + **DeepSeek-V4-Lite (GGUF 4bit)** 为辅助引擎，双卡 RTX 4090 可覆盖 90%+ 场景。

#### 3.3.2 推理服务实现

```rust
// Rust + llama.cpp bindings (llama-cpp-2 / candle)
// 本地 LLM 推理适配器

pub struct LocalLLMInference {
    model: LlamaModel,
    tokenizer: Tokenizer,
    config: LLMConfig,
}

impl LocalLLMInference {
    /// 实时故障诊断
    pub async fn diagnose(&self, context: DiagnosisContext) -> Result<DiagnosisReport> {
        let prompt = self.build_diagnosis_prompt(context);
        let output = self.model.infer(&prompt, InferenceParams {
            max_tokens: 1024,
            temperature: 0.1,  // 低温度确保确定性
            top_p: 0.9,
        }).await?;
        self.parse_report(output)
    }

    /// 智能对话 (维护工程师)
    pub async fn chat(&self, session: &mut ChatSession, message: &str) -> Result<String> {
        let prompt = session.build_prompt(message);
        let output = self.model.infer(&prompt, InferenceParams {
            max_tokens: 2048,
            temperature: 0.7,
            top_p: 0.9,
        }).await?;
        session.add_assistant_message(&output);
        Ok(output)
    }
}

/// 诊断上下文
pub struct DiagnosisContext {
    pub device_id: String,
    pub device_type: DeviceType,
    pub recent_metrics: Vec<MetricPoint>,    // 最近 1 小时指标
    pub recent_alerts: Vec<Alert>,            // 最近告警历史
    pub device_status: DeviceStatus,
    pub video_snapshot: Option<String>,       // 视频截图 URL (如有)
    pub maintenance_history: Vec<MaintenanceRecord>,
}
```

#### 3.3.3 RAG 知识库

```
┌──────────────────────────────────────────────────────────────────────────┐
│                         RAG 知识库系统                                     │
│                                                                          │
│  ┌─────────────┐    ┌──────────────┐    ┌────────────────────────┐      │
│  │ 文档解析器    │───▶│ 向量化引擎    │───▶│ 向量数据库 (Milvus/    │      │
│  │ (PDF/Word/  │    │ (Embedding   │    │  Qdrant/Pgvector)    │      │
│  │  Markdown)  │    │  Model)      │    │  512维/1024维向量     │      │
│  └─────────────┘    └──────────────┘    └───────────┬────────────┘      │
│                                                      │                   │
│  ┌─────────────┐    ┌──────────────┐                  │                   │
│  │ 知识库内容    │    │ 设备文档      │                  │                   │
│  │ • 设备手册    │    │ • 故障库      │                  │                   │
│  │ • 排障指南    │    │ • 历史案例    │                  │                   │
│  │ • 常见问题    │    │ • 维护记录    │                  │                   │
│  └─────────────┘    └──────────────┘                  │                   │
│                                                       ▼                   │
│  ┌──────────────────────────────────────────────────────────────────┐    │
│  │ 检索增强生成 (Retrieval Augmented Generation)                    │    │
│  │ 1. 用户问题 → 向量检索 Top-K                                   │    │
│  │ 2. 检索结果 + 系统提示 → Prompt 组装                            │    │
│  │ 3. LLM 推理生成回答                                             │    │
│  └──────────────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────────┘
```

---

### 3.4 视频集成层 — 多协议无缝融合

CarpIOT 支持**中国国标 GB/T 28181**（安防监控）、**JT/T 1078**（交通运输部车载视频）、以及**国际主流视频协议**的统一接入，所有视频设备与传感器/车辆/无人装备共享同一设备模型和数据库字段，实现设备管理与告警体系的完全统一。

#### 3.4.1 视频协议支持矩阵

| 协议标准 | 领域 | 传输方式 | 编码格式 | 典型设备 | 接入方式 |
|---------|------|---------|---------|---------|---------|
| **GB/T 28181-2016** | 安防监控（国标） | SIP + RTP/RTCP | H.264/H.265/G.711/AAC | 摄像头/NVR/DVR | 独立网关模块 |
| **JT/T 1078-2016** | 交通运输车载视频 | TCP 长连接 + 媒体流 | H.264/H.265/G.711A/G.726 | 车载 DVR/行车记录仪/ADAS 摄像头 | 独立网关模块 |
| **RTSP / RTP** | 国际通用 | TCP/UDP + RTP | 任意编码 | IP Camera、NVR | 原生支持 |
| **RTMP** | 直播推流 | TCP | H.264/AAC | 直播摄像头、编码器 | 转码服务 |
| **HLS** | HTTP 自适应流 | HTTP/HTTPS | H.264/H.265/AAC | 浏览器/移动端播放 | 转码输出 |
| **WebRTC** | 实时低延迟交互 | ICE/DTLS/SRTP | VP8/VP9/H.264/Opus | 浏览器端、移动端 | 原生支持 |
| **FLV (HTTP-FLV)** | 低延迟直播 | HTTP | H.264/AAC | Web 播放器 | 转码封装 |
| **MPEG-DASH** | 自适应码率流 | HTTP/HTTPS | 任意编码 | 多平台播放 | 转码输出 |
| **SRT** | 安全可靠传输 | UDP | 任意编码 | 公网传输、卫星链路 | 转码网关 |
| **ONVIF Profile G/S/T** | 国际 IP 摄像头标准 | SOAP/WS-Discovery + RTSP | 任意编码 | ONVIF 兼容摄像头 | 自动发现+接入 |

#### 3.4.2 IoT 平台设备管理模型 + 跨平台设备引用

> **设计原则**: 本平台（融合物联网）管理 IoT 设备自身的完整数据。视频设备和通讯设备由各自独立平台管理，本平台仅通过**跨平台设备引用表**建立关联关系，避免数据冗余和一致性问题。如需视频或通讯设备详情，通过统一 API 网关向对应平台查询。

**IoT 平台设备模型 (本平台)**:

```rust
/// 本平台（融合物联网）的设备基类
#[derive(Debug, Serialize, Deserialize)]
pub struct IotDevice {
    // ===== 通用字段 =====
    pub device_id: String,            // 全局唯一设备 ID (格式: iot-{uuid})
    pub device_type: IotDeviceType,   // Sensor | Vehicle | Drone | Robot | Gateway | EdgeNode
    pub device_subtype: String,       // 细分类型 (如: temp_sensor, obu, flight_controller)
    pub name: String,
    pub serial_number: String,
    pub firmware_version: String,
    pub hardware_version: String,
    pub manufacturer: String,
    pub status: DeviceStatus,         // Online | Offline | Alarm | Maintenance
    pub location: DeviceLocation,     // 经纬度/区域（与 GIS 系统共用）
    pub tags: Vec<String>,            // 标签体系
    pub group_id: Option<String>,     // 所属分组
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,

    // ===== 网络通信字段 =====
    pub protocol: ProtocolType,       // TCP | MQTT | CoAP | HTTP/2 | LoRaWAN | gRPC
    pub ip_address: String,
    pub port: u16,
    pub auth_type: AuthType,

    // ===== 跨平台设备引用 (轻量级, 仅存关联ID, 详情通过API查询) =====
    pub associated_video_device: Option<CrossPlatformRef>,  // 关联融合视频平台设备
    pub associated_comm_device: Option<CrossPlatformRef>,   // 关联融合通讯平台设备

    // ===== 感知数据字段 =====
    pub sensor_count: Option<u32>,
    pub telemetry_interval: Option<u32>,         // 遥测上报间隔(秒)
    pub data_retention_days: u32,
}

/// 跨平台设备引用 — 避免数据冗余，通过统一 API 网关查询详情
#[derive(Debug, Serialize, Deserialize)]
pub struct CrossPlatformRef {
    pub platform: PlatformType,       // VideoPlatform | CommPlatform
    pub device_id: String,            // 目标平台上的设备 ID
    pub api_endpoint: String,         // 目标平台 API 端点 (如: /api/v1/video/devices/{id})
    pub relation_type: String,        // 关联类型: nearby, monitoring, owned, linked
    pub description: String,          // 关联描述: "温度传感器附近的摄像头"
}

pub enum PlatformType {
    IotPlatform,       // 本平台
    VideoPlatform,     // 融合视频平台
    CommPlatform,      // 融合通讯平台
}

pub enum IotDeviceType {
    Sensor,
    Vehicle,
    Drone,
    Robot,
    Gateway,
    EdgeNode,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ChannelInfo {
    pub channel_id: u8,             // 通道号 (1-8)
    pub channel_name: String,       // 通道名称 (如: 前向、倒车、内部)
    pub video_enabled: bool,
    pub audio_enabled: bool,
    pub stream_url: Option<String>, // 各通道独立流
}

#[derive(Debug, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "device_type", rename_all = "lowercase")]
// (已迁移至 IotDeviceType — 本平台仅管理 IoT 设备类型)

**数据库设计 — IoT 平台设备表 + 跨平台设备引用表**:

```sql
-- ===== 1. IoT 平台自己的设备表 =====
-- 本平台仅管理传感器/车联网/无人装备/网关/边缘节点
CREATE TABLE iot_devices (
    device_id       VARCHAR(64) PRIMARY KEY,          -- 格式: iot-{uuid}
    device_type     iot_device_type NOT NULL,          -- Sensor | Vehicle | Drone | Robot | Gateway | EdgeNode
    device_subtype  VARCHAR(64),
    name            VARCHAR(255) NOT NULL,
    serial_number   VARCHAR(128) UNIQUE NOT NULL,
    firmware_version VARCHAR(64),
    hardware_version VARCHAR(64),
    manufacturer    VARCHAR(255),
    status          device_status NOT NULL DEFAULT 'offline',
    location        JSONB,                             -- GeoJSON
    tags            TEXT[],
    group_id        VARCHAR(64) REFERENCES device_groups(id),

    -- 通信配置
    protocol        protocol_type NOT NULL,
    ip_address      INET,
    port            INTEGER,
    auth_type       auth_type DEFAULT 'apikey',

    -- 感知参数
    sensor_count            INTEGER,
    telemetry_interval_sec  INTEGER,
    data_retention_days     INTEGER DEFAULT 30,

    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
) PARTITION BY HASH (device_id);

-- 8 个分区 (200 万设备均匀分布)
CREATE TABLE iot_devices_p0 PARTITION OF iot_devices FOR VALUES WITH (MODULUS 8, REMAINDER 0);
CREATE TABLE iot_devices_p1 PARTITION OF iot_devices FOR VALUES WITH (MODULUS 8, REMAINDER 1);
-- ... p2-p7

-- ===== 2. 跨平台设备引用表 =====
-- 轻量级关联, 用于将本平台设备与视频/通讯平台设备建立关系
-- 设备详情通过统一 API 网关向对应平台查询, 不在此表存储冗余数据
CREATE TABLE cross_platform_device_refs (
    ref_id          SERIAL PRIMARY KEY,
    source_platform VARCHAR(32) NOT NULL DEFAULT 'iot',  -- 源平台: iot | video | comm
    source_device_id VARCHAR(64) NOT NULL,                -- 源平台的设备 ID
    target_platform VARCHAR(32) NOT NULL,                 -- 目标平台: video | comm
    target_device_id VARCHAR(64) NOT NULL,                -- 目标平台设备 ID
    relation_type   VARCHAR(64) NOT NULL,                 -- 关联类型: nearby | monitors | controlled_by
    description     TEXT,                                 -- "温度传感器附近的摄像头"
    api_endpoint    TEXT,                                 -- 目标平台 API 端点模板

    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE(source_platform, source_device_id, target_platform, target_device_id, relation_type)
);

-- 索引: 按源设备查询关联的目标设备
CREATE INDEX idx_cross_ref_source ON cross_platform_device_refs(source_platform, source_device_id);
-- 索引: 按目标设备反向查询来源
CREATE INDEX idx_cross_ref_target ON cross_platform_device_refs(target_platform, target_device_id);
```

#### 3.4.3 视频流处理管道

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          视频接入协议网关层                                    │
│  ┌────────────────┐  ┌────────────────┐  ┌────────────────────────────┐   │
│  │ GB/T 28181 网关 │  │ JT/T 1078 网关  │  │ 国际协议适配器              │   │
│  │ • SIP 信令服务  │  │ • TCP 长连接管理 │  │ • RTSP 拉流               │   │
│  │ • RTP 媒体接收  │  │ • 0x9101~0x9111│  │ • RTMP 拉流/推流           │   │
│  │ • 设备目录查询   │  │   (音视频数据包) │  │ • HLS 拉流                │   │
│  │ • 云台控制      │  │ • 录像回放信令   │  │ • SRT 收流                │   │
│  │ • 历史录像回放   │  │ • 双向对讲      │  │ • ONVIF 设备发现           │   │
│  └────────┬───────┘  └────────┬───────┘  └────────────┬───────────────┘   │
└───────────┼───────────────────┼───────────────────────┼───────────────────┘
            │                   │                       │
            ▼                   ▼                       ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         视频统一转码服务                                       │
│  ┌──────────────────────────────────────────────────────────────────────┐  │
│  │  FFmpeg 转码集群 (GPU 加速/NVIDIA NVENC)                             │  │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌────────────────────┐  │  │
│  │  │ H.264→HLS │  │ H.265→HLS│  │ H.264→RTMP│  │ 视频降噪/增强     │  │  │
│  │  └──────────┘  └──────────┘  └──────────┘  └────────────────────┘  │  │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌────────────────────┐  │  │
│  │  │ 码率自适应 │  │ 截图抽帧  │  │ 水印叠加  │  │ 多协议输出封装    │  │  │
│  │  │ (ABR)    │  │           │  │          │  │ (HLS/DASH/FLV)   │  │  │
│  │  └──────────┘  └──────────┘  └──────────┘  └────────────────────┘  │  │
│  └──────────────────────────────────────────────────────────────────────┘  │
└────────────────────────────┬─────────────────────────────────────────────┘
                             │
                    ┌────────▼────────┐
                    │  媒体分发        │
                    │  (SRS/MediaMTX / │
                    │   ZLMediaKit)    │
                    └────────┬────────┘
                             │
              ┌──────────────┼──────────────┐
              ▼              ▼              ▼
┌──────────────┐  ┌──────────────┐  ┌──────────────┐
│ 对象存储      │  │ AI 视频分析   │  │ 实时播放     │
│ (MinIO/S3)   │  │ • 目标检测   │  │ • WebRTC    │
│ • 录像存储    │  │ • 行为识别   │  │ • HLS       │
│ • 截图存档    │  │ • 车牌识别   │  │ • FLV       │
│ • 证据回放    │  │ • 人脸检测   │  │ • RTMP      │
│              │  │ • ADAS 预警  │  │              │
└──────────────┘  │ • 交通事件   │  └──────────────┘
                   └──────┬───────┘
                          ▼
                   ┌──────────────┐
                   │ 统一告警系统   │ ←── 与传感器告警完全统一
                   │ UnifiedAlert  │
                   └──────────────┘
```

**视频告警与传感器告警统一处理**:

```rust
// 统一告警模型 — 传感器告警、视频 AI 告警、车载告警完全共用
#[derive(Debug, Serialize, Deserialize)]
pub struct UnifiedAlert {
    pub alert_id: String,
    pub device_id: String,
    pub alert_type: AlertType,         // SensorThreshold | VideoDetection |
                                       // JT1078Alarm | ConnectionLost | ...
    pub severity: AlertSeverity,       // Critical | Warning | Info
    pub title: String,
    pub message: String,
    pub source: AlertSource,           // Sensor | VideoAI | JT1078 | Communication | System | LLMDiagnosis
    pub timestamp: DateTime<Utc>,
    pub resolved: bool,
    pub resolved_at: Option<DateTime<Utc>>,
    pub snapshot_url: Option<String>,   // 视频告警时关联截图
    pub video_clip_url: Option<String>, // 告警前后视频片段
    pub raw_data: Option<Value>,        // 原始数据 (传感器值 / AI 检测结果 / JT 1078 报警数据)
}
```

**JT/T 1078 车载视频特有报警类型**:

| 报警标志位 | 报警类型 | 说明 |
|-----------|---------|------|
| 0x01 | 紧急报警 | 驾驶员按压紧急按钮 |
| 0x02 | 超速报警 | 超过设定阈值 |
| 0x03 | 疲劳驾驶 | 连续驾驶超过 4 小时 |
| 0x04 | 危险驾驶 | 急加速/急刹车/急转弯 |
| 0x05 | GNSS 模块故障 | 定位失效 |
| 0x06 | GNSS 天线短路/断路 | 天线异常 |
| 0x07 | 主电源欠压/断电 | 车辆电瓶异常 |
| 0x08 | 显示屏故障 | 车载屏幕异常 |
| 0x09 | TTTS 模块故障 | 语音模块异常 |
| 0x0A | 摄像头异常 | 视频信号丢失 |
| 0x0B | 存储异常 | SD 卡/TF 卡故障 |
| 0x0C-0x10 | ADAS 报警 | 前向碰撞/车道偏离/车距过近 |

#### 3.4.4 视频流接入 Rust 实现

```rust
// Rust: GStreamer / FFmpeg 统一视频处理
// 支持 GB 28181 RTP 流 / JT 1078 TCP 流 / RTSP 拉流

use gstreamer as gst;

/// 统一视频管道工厂
pub enum VideoSourceProtocol {
    Gb28181 { sip_id: String, media_port: u16 },
    Jt1078 { vehicle_id: String, channel: u8, tcp_stream: TcpStream },
    Rtsp { url: String, username: String, password: String },
    Onvif { url: String, profile: String },
    WebRtc { peer_id: String, sdp: String },
}

pub struct UnifiedVideoPipeline {
    device_id: String,
    source: VideoSourceProtocol,
    pipeline: gst::Pipeline,
}

impl UnifiedVideoPipeline {
    /// 根据视频源类型自动创建解码管道
    pub fn new(device_id: &str, source: VideoSourceProtocol) -> Result<Self> {
        let pipeline_str = match &source {
            VideoSourceProtocol::Rtsp { url, .. } => {
                format!(
                    "rtspsrc location={} ! rtph264depay ! h264parse ! \
                     nvh264dec ! videoconvert ! appsink name=sink",
                    url
                )
            }
            VideoSourceProtocol::Gb28181 { media_port, .. } => {
                format!(
                    "udpsrc port={} ! application/x-rtp ! rtph264depay ! \
                     h264parse ! nvh264dec ! videoconvert ! appsink name=sink",
                    media_port
                )
            }
            VideoSourceProtocol::Jt1078 { .. } => {
                // JT/T 1078 TCP 流解包 → 剥离 JT 1078 协议头 → H.264 裸流
                "appsrc name=jt1078_source ! h264parse ! nvh264dec ! \
                 videoconvert ! appsink name=sink".to_string()
            }
            _ => {
                // WebRTC / ONVIF 使用 icewebrtcbin / onvif 插件
                unimplemented!("protocol not yet supported")
            }
        };
        let pipeline = gst::parse::launch(&pipeline_str)?;
        Ok(Self { device_id, source, pipeline })
    }

    /// JT/T 1078 协议解析：将 TCP 原始流解包为 H.264 裸流
    pub fn feed_jt1078_data(&self, raw_tcp_data: &[u8]) -> Result<Vec<Jt1078Packet>> {
        let mut parser = Jt1078PacketParser::new();
        let packets = parser.parse(raw_tcp_data)?;  // 解析 0x9101 数据包
        for pkt in &packets {
            // 将 H.264/H.265 负载推入 GStreamer appsrc
            self.push_nal_units(&pkt.video_data)?;
        }
        Ok(packets)
    }
}

/// JT/T 1078 数据包解析器
pub struct Jt1078PacketParser {
    buffer: Vec<u8>,
}

pub struct Jt1078Packet {
    pub header: Jt1078Header,
    pub video_data: Vec<u8>,    // H.264/H.265 裸流
    pub audio_data: Vec<u8>,    // G.711A/G.726
}

pub struct Jt1078Header {
    pub start_flag: u16,        // 0x30 0x31
    pub vehicle_id: String,     // 车辆 ID (JT/T 808)
    pub channel_num: u8,        // 通道号 1-8
    pub av_type: u8,            // 音视频类型: 0=音视频, 1=视频, 2=音频
    pub timestamp: u64,         // 毫秒级时间戳
    pub alarm_flag: u32,        // JT/T 808 报警标志位
}
```

---

### 3.5 人机交互 & 智能对话层

#### 3.5.1 对话系统架构

```
┌──────────────────────────────────────────────────────────────────────────┐
│                      🧑‍💼 维护工程师交互入口                                 │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────────────┐   │
│  │ Web 控制台│  │ 移动端 App│  │ 企业微信  │  │ 语音助手 (ASR + TTS) │   │
│  └──────────┘  └──────────┘  └──────────┘  └──────────────────────┘   │
└──────────────────────────────────────────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼──────────────────────────────────────┐
│                        对话路由 & 会话管理                                │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────────┐  │
│  │ 会话状态管理(Redis)│  │ 意图识别 & 实体提取 │  │ 上下文管理 (8K 窗口) │  │
│  └──────────────────┘  └──────────────────┘  └──────────────────────┘  │
└───────────────────────────────────┬──────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼──────────────────────────────────────┐
│                        LLM Agent 执行引擎                                │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │ Tool-Use 框架 (Function Calling)                                  │   │
│  │ 📊 get_device_status(device_id)→ 获取设备实时状态                  │   │
│  │ 📈 get_device_metrics(device_id, time_range)→ 查询历史指标        │   │
│  │ 🔍 search_knowledge_base(query)→ 检索知识库                       │   │
│  │ 🚨 get_active_alerts(device_id)→ 获取活跃告警                     │   │
│  │ 🎥 capture_video_snapshot(device_id)→ 获取视频截图                │   │
│  │ 📋 generate_maintenance_report(device_id)→ 生成维护报告           │   │
│  │ 📝 create_ticket(title, desc, priority)→ 创建运维工单             │   │
│  └──────────────────────────────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────────────────┘
```

#### 3.5.2 对话示例流程

```
用户: "请分析设备 DEV-A001 的当前状态，是否有异常？"

1️⃣ 意图识别: [设备状态查询, 异常检测]
2️⃣ 实体提取: {device_id: "DEV-A001"}
3️⃣ Tool 调用:
   → get_device_status("DEV-A001") → Online, CPU 92%, 内存 85%
   → get_active_alerts("DEV-A001") → [Warning: CPU > 90%]
   → get_device_metrics("DEV-A001", "last 1h") → 温度升高趋势
4️⃣ LLM 推理:
   "设备 DEV-A001 (传感器节点) 当前状态：
    • 在线正常运行
    • ⚠️ CPU 使用率 92%（超过 90% 阈值）
    • 温度在过去 1 小时内从 42°C 升至 68°C
   🔍 诊断建议：温度持续升高可能与 CPU 过载有关，建议：
   1. 检查设备散热系统
   2. 降低数据采集频率（当前 1s → 建议 5s）
   3. 安排维护人员在 24 小时内巡检"

5️⃣ 用户: "生成一份详细的诊断报告"
   → Tool: generate_maintenance_report("DEV-A001")
   → LLM 生成结构化 PDF 报告
```

#### 3.5.3 WebSocket 实时推送

```rust
// Axum WebSocket 实现实时设备状态推送

use axum::extract::ws::{WebSocket, Message, WebSocketUpgrade};

pub async fn device_monitor_ws(
    ws: WebSocketUpgrade,
    Query(params): Query<HashMap<String, String>>,
    State(state): State<AppState>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_device_socket(socket, state, params))
}

async fn handle_device_socket(mut socket: WebSocket, state: AppState, params: HashMap<String, String>) {
    let device_ids: Vec<String> = params.get("devices")
        .map(|s| s.split(',').map(String::from).collect())
        .unwrap_or_default();

    let mut rx = state.event_bus.subscribe(device_ids).await;

    loop {
        tokio::select! {
            // 接收来自服务端的事件推送
            event = rx.recv() => {
                if let Ok(event) = event {
                    let msg = serde_json::to_string(&event).unwrap();
                    if socket.send(Message::Text(msg.into())).await.is_err() {
                        break;
                    }
                }
            }
            // 接收来自客户端的命令消息
            msg = socket.recv() => {
                if let Some(Ok(Message::Text(text))) = msg {
                    let cmd: ClientCommand = serde_json::from_str(&text).unwrap();
                    state.command_tx.send(cmd).await.unwrap();
                } else {
                    break;
                }
            }
        }
    }
}
```

---

### 3.6 存储层设计

#### 3.6.1 混合存储架构

| 数据类别 | 存储引擎 | 保留策略 | 容量估计 (200 万设备) |
|---------|---------|---------|-------------------|
| **设备元数据** | PostgreSQL (分区表) | 永久 | ~10GB |
| **实时时序数据** | RisingWave / TimescaleDB | 7 天热数据 | ~50TB |
| **历史时序数据** | InfluxDB + Iceberg (S3) | 30-365 天 | ~200TB |
| **告警 & 事件** | PostgreSQL + Elasticsearch | 90 天 | ~5TB |
| **日志** | ClickHouse / Loki | 30 天 | ~10TB/天 |
| **视频 & 截图** | MinIO (S3 兼容) | 7-30 天 | ~500TB |
| **向量数据 (RAG)** | pgvector / Milvus | 永久 | ~100GB |
| **会话缓存** | Redis Cluster | TTL 控制 | ~200GB RAM |

#### 3.6.2 PostgreSQL 连接池优化

```rust
// 200 万设备背景下的数据库连接策略
pub struct DatabasePoolConfig {
    // 主连接池: 写入
    pub primary: PgPoolOptions {
        max_connections: 200,           // 主库连接数
        acquire_timeout: Duration::from_secs(5),
        idle_timeout: Duration::from_secs(60),
    },
    // 读连接池: 查询
    pub replicas: Vec<PgPoolOptions> {
        // 3 个只读副本, 每副本 100 连接
        max_connections: 100,
        // ...
    },
    // 批量写入连接池: 数据采集
    pub ingest_pool: PgPoolOptions {
        max_connections: 50,
        // 批量提交, 减少事务开销
    },
}
```

---

### 3.7 技术栈增强

#### 3.7.1 Cargo.toml 扩展依赖

```toml
[package]
name = "carp_iot_platform"
version = "2.0.0"
edition = "2024"

[dependencies]
# ---- Web 框架 ----
axum = "0.8"
tower = "0.5"
tower-http = { version = "0.6", features = ["cors", "compression", "limit"] }
tonic = "0.12"                    # gRPC 框架

# ---- 异步运行时 ----
tokio = { version = "1", features = ["full", "net", "io-uring"] }
tokio-util = "0.7"

# ---- 高性能数据结构 ----
dashmap = "6"                     # 无锁并发 HashMap
scc = "2"                         # 高性能并发集合

# ---- 消息队列 ----
rdkafka = "0.37"                  # Kafka 客户端 (基于 librdkafka C 库)
redpanda-client = "0.3"           # Redpanda 原生客户端

# ---- 时序数据处理 ----
datafusion = "43"                 # Apache DataFusion 查询引擎
arrow = "53"                      # Arrow 列式格式

# ---- LLM 推理 ----
candle = "0.8"                    # PyTorch-like 框架 (纯 Rust)
candle-transformers = "0.8"
llama-cpp-2 = { version = "0.2", features = ["cuda", "metal"] }  # llama.cpp 绑定
mistralrs = "0.4"                 # 多模型推理服务器

# ---- 视频处理 ----
gstreamer = "0.23"                # GStreamer 绑定
gstreamer-video = "0.23"
reqwest = { version = "0.12", features = ["stream", "http2"] }

# ---- 数据库 & 缓存 ----
sqlx = { version = "0.8", features = [
    "postgres", "runtime-tokio", "tls-rustls",
    "chrono", "uuid", "json", "migrate"
]}
redis = { version = "0.27", features = ["tokio-comp", "cluster"] }
clickhouse = "0.12"
opendal = "0.50"                  # 统一存储接口 (S3/MinIO/GCS)

# ---- AI & ML ----
ort = "2.0"                       # ONNX Runtime 绑定
tract = "0.21"                    # ONNX 推理引擎
linfa = "0.7"                     # 机器学习算法

# ---- 监控 & 可观测性 ----
opentelemetry = "0.27"
opentelemetry-otlp = "0.27"
metrics = "0.24"
metrics-exporter-prometheus = "0.16"
tracing-opentelemetry = "0.29"

# ---- 系统工具 ----
nix = "0.29"                      # Unix 系统调用 (io_uring/epoll)
sysinfo = "0.32"                  # 系统资源监控
```

#### 3.7.2 推荐基础设施组件

| 组件 | 用途 | 推荐实现 |
|------|------|---------|
| **消息队列** | 设备数据总线 | Apache Kafka / Redpanda (兼容 Kafka, 延迟更低) |
| **流计算** | 实时数据聚合 | RisingWave (Rust 实现, SQL 驱动) |
| **时序数据库** | 指标存储 | TimescaleDB (PostgreSQL 扩展) / InfluxDB |
| **缓存** | 会话、设备状态 | Redis Cluster (至少 6 节点) |
| **搜索引擎** | 日志、告警检索 | Elasticsearch / Quickwit (Rust) |
| **对象存储** | 视频、截图、冷数据 | MinIO (S3 兼容, 自托管) |
| **向量数据库** | RAG 知识检索 | pgvector / Milvus |
| **负载均衡** | 流量分发 | Nginx / HAProxy / LVS |
| **服务发现** | 微服务注册 | Consul / etcd |
| **容器编排** | 部署管理 | Kubernetes (至少 10 节点) |
| **监控** | 平台自身监控 | Prometheus + Grafana + Loki |
| **LLM 推理** | 本地大模型 | Ollama / vLLM / llama.cpp |
| **信创数据库** | 国产数据库替代 | 达梦 DM8 / 人大金仓 / GaussDB / OceanBase / TiDB |
| **信创 OS** | 国产操作系统 | KylinOS V10 / UOS V20 / openEuler |
| **国产 GIS** | 地理信息服务 | SuperMap / MapGIS / 天地图 API |
| **国产中间件** | 应用服务器/消息队列 | 东方通 TongWeb / 宝兰德 BES / TongLINK/Q |
| **VoIP/IP-PBX** | 语音通话 & 调度 | FreeSWITCH / Asterisk / Kamailio |
| **集群对讲 (PTT)** | 关键通信一键对讲 | 自研 PTT Server (基于 SIP MCPTT) |
| **即时消息 (IM)** | 消息 & 在线状态 | Ejabberd / Openfire / MongooseIM |
| **短信网关** | 短信/5G 消息 | Kannel / SMPPSim / 自研 SMPP 网关 |
| **媒体服务器** | 视频通话/WebRTC | mediasoup / Janus / LiveKit |

---

### 3.8 部署架构 — 单集群支撑 200 万设备

```
                          ┌─────────────┐
                          │    DNS / CDN  │
                          └──────┬──────┘
                                 │
                          ┌──────▼──────┐
                          │  LVS/HAProxy │
                          │  (4 节点)    │
                          └──────┬──────┘
                                 │
         ┌───────────────────────┼───────────────────────┐
         │                       │                       │
  ┌──────▼──────┐        ┌──────▼──────┐        ┌──────▼──────┐
  │ API 网关     │        │ API 网关     │        │ API 网关     │
  │ (2 实例)     │        │ (2 实例)     │        │ (2 实例)     │
  └──────┬──────┘        └──────┬──────┘        └──────┬──────┘
         │                       │                       │
  ┌──────▼───────────────────────────────────────▼──────┐
  │              协议网关集群 (20 节点)                    │
  │   TCP: 8节点 │ MQTT: 6节点 │ CoAP: 3节点 │ WS: 3节点 │
  │       (每节点 5 万连接 = 40 万 TCP 长连接)             │
  └─────────────────────────┬───────────────────────────┘
                            │
  ┌─────────────────────────▼───────────────────────────┐
  │              Kafka / Redpanda (6 节点×3副本)           │
  │              raw-sensor(64p) raw-vehicle(64p) ...     │
  └────────────┬────────────┬────────────┬───────────────┐
               │            │            │
  ┌────────────▼──┐  ┌──────▼──────┐  ┌─▼──────────────┐
  │ 流计算集群      │  │ LLM 推理集群  │  │ 视频处理集群    │
  │ RisingWave     │  │ Qwen3.6(2卡)│  │ GB28181网关    │
  │ (4 节点)       │  │ DeepSeek    │  │ JT1078网关     │
  │                │  │ (2卡)       │  │ FFmpeg转码     │
  └────────┬───────┘  └─────────────┘  │ AI 分析        │
           │                           └────────┬───────┘
           │                                     │
  ┌────────▼─────────────────────────────────────▼───────┐
  │                   存储层                                │
  │  PostgreSQL(主+备) │ TimescaleDB │ Redis(6分片)        │
  │  MinIO(3节点) │ Elasticsearch(3节点) │ Milvus         │
  └──────────────────────────────────────────────────────┘
```

**容量规划 (200 万设备, 每设备 1KB/10s 数据)**:

| 资源 | 需求 | 说明 |
|------|------|------|
| 协议网关节点 | 20 台 (8C16G) | 每节点承载 10 万连接 |
| Kafka 节点 | 6 台 (16C64G + 4TB NVMe) | 吞吐 ~200MB/s |
| 流计算节点 | 4 台 (16C32G) | RisingWave 聚合 |
| 数据库主库 | 3 台 (16C64G + 2TB SSD) | PostgreSQL + TimescaleDB |
| 缓存节点 | 6 台 (16C64G) | Redis Cluster |
| LLM 推理节点 | 2 台 (RTX 4090 × 2) | 本地大模型推理 |
| 视频处理节点 | 4 台 (RTX 4090 × 1) | 转码 + AI 分析 |
| 对象存储 | 3 台 (16C64G + 16TB) | MinIO |
| API 网关 | 2 台 (8C16G) | 请求路由 |
| **总计** | **~50 台物理/虚拟服务器** | |

---

### 3.9 多语言集成方案

```
┌─────────────────────────────────────────────────────────────────────────┐
│                      Rust 主框架 (核心业务逻辑)                           │
│  • 设备管理 │ 认证授权 │ 数据路由 │ API 网关 │ 配置管理                    │
│  • 高性能: Tokio 异步 + 零成本抽象 + 内存安全                            │
└─────────────────────────┬───────────────────────────────────────────────┘
                          │ FFI / 共享内存 / gRPC
    ┌─────────────────────┼─────────────────────┐
    │                     │                     │
    ▼                     ▼                     ▼
┌──────────────┐  ┌──────────────┐  ┌──────────────────┐
│ C++ 高性能内核  │  │ Python 数据    │  │ Web 前端          │
│ • 协议解析     │  │ 科学计算      │  │ (React/Vue3)      │
│ • 视频编解码   │  │ • 模型训练    │  │ • 仪表盘          │
│ • 编解码器     │  │ • 数据挖掘    │  │ • 实时监控        │
│ • 信号处理     │  │ • AI 评估    │  │ • 对话界面        │
│ → FFI/CPtr    │  │ → PyO3       │  │ → REST/gRPC      │
└──────────────┘  └──────────────┘  └──────────────────┘
```

**Rust ↔ C++ FFI 示例**:

```rust
// Rust 侧: 调用 C++ 高性能协议解析器
#[link(name = "cpp_protocol_parser", kind = "static")]
extern "C" {
    fn parse_vehicle_can_frame(
        data: *const u8,
        len: u32,
        output: *mut CanFrame,
    ) -> i32;

    fn init_ring_buffer(capacity: u64) -> *mut RingBuffer;
    fn ring_buffer_push(rb: *mut RingBuffer, data: *const u8, len: u32) -> bool;
}

pub struct CppProtocolParser;

impl CppProtocolParser {
    pub fn parse(data: &[u8]) -> Result<CanFrame, ProtocolError> {
        let mut frame = CanFrame::default();
        let ret = unsafe {
            parse_vehicle_can_frame(data.as_ptr(), data.len() as u32, &mut frame)
        };
        if ret == 0 { Ok(frame) } else { Err(ProtocolError::ParseFailed) }
    }
}
```

---

### 3.10 安全架构

| 层次 | 安全措施 |
|------|---------|
| **设备认证** | 双向 TLS (mTLS) / 预共享密钥 (PSK) / 设备证书 |
| **通信加密** | TLS 1.3 / DTLS 1.3 / MQTT over TLS |
| **API 安全** | JWT + Refresh Token + API Key + Rate Limiting |
| **数据安全** | 列级加密 (pgcrypto) / 行级安全策略 (RLS) |
| **访问控制** | RBAC (基于角色的访问控制) / 设备级权限 |
| **审计日志** | 所有操作记录不可变日志 (ClickHouse) |

---

### 3.11 信创生态全栈兼容

CarpIOT 平台全面支持**国产信创（信息技术应用创新）** 生态，可在国产操作系统、中间件、数据库、GIS 平台上无缝部署运行，满足党政机关、关键基础设施和涉密场景的合规要求。

#### 3.11.1 信创操作系统兼容

| 操作系统 | 架构支持 | 内核版本 | 适配状态 | 说明 |
|---------|---------|---------|---------|------|
| **Linux Server (CentOS/RHEL)** | x86_64, aarch64 | ≥4.18 | ✅ 已验证 | 标准部署环境 |
| **麒麟 V10 (KylinOS)** | x86_64, aarch64, loongarch64 | ≥4.19 | ✅ 已验证 | 党政/军队首选 |
| **统信 UOS V20** | x86_64, aarch64, mips64el | ≥5.10 | ✅ 已验证 | 兼容 Debian 生态 |
| **华为 openEuler 22.03+** | x86_64, aarch64 | ≥5.10 | ✅ 已验证 | 企业级服务器 |
| **中科方德 (NFSChina)** | x86_64, aarch64 | ≥4.19 | 🔄 适配中 | 轻量级桌面/服务器 |
| **Loongnix (龙芯)** | loongarch64 | ≥5.10 | 🔄 适配中 | 龙芯平台专用 |

**交叉编译要点**:
```bash
# Rust 交叉编译到信创平台 (以 aarch64 KylinOS 为例)
rustup target add aarch64-unknown-linux-gnu
apt install gcc-aarch64-linux-gnu g++-aarch64-linux-gnu
cargo build --release --target aarch64-unknown-linux-gnu

# 使用 musl 静态编译避免 glibc 版本依赖
cargo build --release --target aarch64-unknown-linux-musl
```

#### 3.11.2 信创数据库兼容

CarpIOT 通过 **SQLx 抽象层 + 适配器模式**，实现与主流国产数据库的兼容：

| 数据库 | 类型 | 兼容模式 | 性能说明 | 推荐场景 |
|-------|------|---------|---------|---------|
| **达梦 DM8** | 关系型 | DM ⇄ PostgreSQL 适配层 | ≈ PG 90% | 设备元数据/业务数据 |
| **人大金仓 KingbaseES V8** | 关系型 (兼容 PG) | 原生 PG 协议 | ≈ PG 95% | 核心业务库 |
| **南大通用 GBase 8a/8s** | MPP 分析型 + 事务型 | ODBC/JDBC 桥接 | 分析场景优异 | 时序分析/大数据 |
| **OceanBase 4.x** | 分布式关系型 | MySQL 协议 | 分布式强一致 | 高可用场景 |
| **TiDB** | 分布式 HTAP | MySQL 协议 + TiSpark | 水平扩展强 | 混合负载 |
| **GaussDB (openGauss)** | 关系型 (兼容 PG) | PG 协议 | ≈ PG 100% | 企业级核心库 |
| **PostgreSQL (社区版)** | 关系型 | 原生 | 100% 性能 | 开发/通用场景 |

```rust
// SQLx 数据库适配器 — 运行时切换数据库驱动
pub enum DatabaseBackend {
    Postgres(PgPool),
    Kingbase(PgPool),           // 人大金仓兼容 PG 协议
    Dameng(DamengPool),         // 达梦 DM8
    OceanBase(MySqlPool),       // OceanBase 兼容 MySQL
    GaussDB(PgPool),            // openGauss 兼容 PG
}

impl DatabaseBackend {
    pub async fn execute(&self, query: &str) -> Result<u64> {
        match self {
            DatabaseBackend::Postgres(pool) | DatabaseBackend::Kingbase(pool)
            | DatabaseBackend::GaussDB(pool) => {
                sqlx::query(query).execute(pool).await
            }
            DatabaseBackend::OceanBase(pool) => {
                sqlx::query(query).execute(pool).await
            }
            DatabaseBackend::Dameng(pool) => {
                pool.execute(query).await
            }
        }
    }
}
```

#### 3.11.3 信创中间件 & 代理兼容

| 类别 | 产品 | 用途 | 兼容方式 |
|------|------|------|---------|
| **Web 中间件** | 东方通 TongWeb | Java Servlet 容器 | 独立部署 |
| | 宝兰德 BES | Java EE 应用服务器 | 独立部署 |
| | 金蝶天燕 Apusic | 应用服务器 | 独立部署 |
| **消息中间件** | 东方通 TongLINK/Q | 消息队列 | JMS 桥接 → Kafka 适配器 |
| | 中创中间件 InforSuite MQ | 消息中间件 | JMS 桥接 |
| **HTTP 代理** | Nginx (信创版/朱雀) | 反向代理/负载均衡 | 原生 HTTP 代理 |
| | 信安世纪 Ngmix/NSAE | SSL VPN/应用交付 | HTTP 反向代理 |
| | 天融信 TopApp | 应用交付/负载均衡 | L4/L7 代理 |
| | 深信服 AD | 应用交付/SSL 卸载 | L4/L7 代理 |
| | Kong API Gateway | API 网关/限流/认证 | 原生 HTTP/gRPC |
| **服务网格** | Apache APISIX | 云原生 API 网关 | HTTP/gRPC/WebSocket |
| **负载均衡** | F5 BIG-IP / A10 | 传统 ADC | L4 透传 + L7 SNI |

#### 3.11.4 国产 GIS 平台兼容

| GIS 平台 | 公司 | 标准兼容 | 集成方式 |
|---------|------|---------|---------|
| **SuperMap iServer** | 超图软件 | OGC WMS/WMTS/WFS, REST API | HTTP REST 调用 |
| **MapGIS IGServer** | 中地数码 | OGC 标准, REST API | HTTP REST + WebSocket |
| **天地图 API** | 国家基础地理信息中心 | WMTS, 矢量切片 | HTTP REST (在线) |
| **Mapbox GL (私有化)** | 开源 | 矢量切片 (MVT), GL JSON | 前端 SDK + 瓦片服务 |

**GIS 集成架构**:

```
┌────────────────────────────────────────────────────────────────────────┐
│                   CarpIOT GIS 服务层                                    │
│  ┌────────────────────┐    ┌─────────────────────────────────────┐   │
│  │ GIS 抽象适配层      │    │ 数据模型 (统一 GeoJSON)              │   │
│  │ SuperMap 适配器    │───▶│ { "type": "Feature",               │   │
│  │ MapGIS 适配器      │    │   "geometry": { "type": "Point",   │   │
│  │ 天地图适配器        │    │     "coordinates": [116.4, 39.9]  │   │
│  │ Mapbox 适配器      │    │   }, "properties": { "device_id":  │   │
│  └────────────────────┘    │     "DEV-001", "status": "online" }}   │
│  ┌────────────────────┐    └─────────────────────────────────────┘   │
│  │ 设备位置服务        │                                              │
│  │ 实时定位 · 轨迹回放  │                                              │
│  │ 地理围栏 · 热力图    │                                              │
│  └────────────────────┘                                              │
└───────────────────────────────────────────────────────────────────────┘
                          │
    ┌──────────┬──────────┼──────────┬──────────┐
    ▼          ▼          ▼          ▼          ▼
 SuperMap   MapGIS     天地图     Mapbox    前端地图组件
 iServer    IGServer   API        GL        (Leaflet/
 (私有化)    (私有化)   (政务云)   (私有化)   CesiumJS)
```

```rust
// GIS 适配器模式 — 运行时切换不同国产 GIS 平台
#[async_trait]
pub trait GisService: Send + Sync {
    async fn nearby_devices(&self, lat: f64, lng: f64, range_m: f64) -> Result<Vec<DeviceLocation>>;
    async fn device_trajectory(&self, device_id: &str, start: DateTime<Utc>, end: DateTime<Utc>) -> Result<Vec<TrackPoint>>;
    async fn create_geofence(&self, fence: Geofence) -> Result<String>;
    async fn check_geofence_alarm(&self, device_id: &str) -> Result<Vec<GeofenceEvent>>;
}

pub enum GisBackend {
    SuperMap(SuperMapClient),
    MapGIS(MapGisClient),
    Tianditu(TiandituClient),
    Mapbox(MapboxClient),
}
```

#### 3.11.5 信创部署场景矩阵

| 场景 | OS | 数据库 | GIS | 代理/中间件 |
|------|----|-------|-----|-----------|
| 党政机关/军队 | KylinOS V10 | 达梦 DM8 | SuperMap | 信安世纪 |
| 国有企业集团 | UOS / openEuler | 人大金仓 | MapGIS | 天融信 |
| 金融/能源/交通 | openEuler | GaussDB | SuperMap | 深信服 |
| 智慧城市 | KylinOS / UOS | OceanBase | 天地图 | Nginx |
| 互联网/通用 | CentOS/RHEL | PostgreSQL | Mapbox | Kong |

---

### 3.12 融合通讯系统集成 — 与物联网/视频深度联动

CarpIOT 将**融合通讯**作为智慧城市三大基座之一，与物联网、视频深度联动——传感器告警可自动触发电话呼叫或广播，视频 AI 检测到异常可自动建立会商群组，实现"感知 → 分析 → 通讯"的完整信息闭环。

#### 3.12.1 通讯系统能力矩阵

| 通讯能力 | 协议标准 | 核心引擎 | 场景 |
|---------|---------|---------|------|
| **VoIP 语音通话** | SIP (RFC 3261/3262/3264) | FreeSWITCH / Asterisk | IP 电话、调度通话、三方通话 |
| **视频通话** | SIP + RTP / WebRTC | FreeSWITCH + mediasoup | 点对点视频、视频会商 |
| **集群对讲 (PTT)** | MCPTT (3GPP) / PoC | 自研 PTT Server + SIP | 一键对讲、组呼、紧急呼叫 |
| **即时消息 (IM)** | XMPP / MSRP | Ejabberd / Openfire | 文字消息、文件传输、群组聊天 |
| **短信/5G 消息** | SMPP / CMPP / 5G MC | 短信网关 | 告警通知、验证码、行业短信 |
| **IP 广播** | SIP 组播 / HTTP 推送 | 自研广播服务 | 应急广播、背景音乐、定时播报 |
| **对讲门禁** | SIP 对讲 + RTP | 自研门禁服务 | 单元门禁、可视对讲、远程开门 |
| **应急调度** | SIP + XMPP + MCX | 自研调度台 | 重大事件调度、跨组协同 |
| **融合会商** | SIP + WebRTC + MSRP | 自研会商服务 | 视频会议、屏幕共享、白板协同 |
| **录音/录像** | SIP 录音流 + RTP | 媒体录制服务 | 通话录音、对讲录音、质量回溯 |

#### 3.12.2 通讯系统架构

```
┌────────────────────────────────────────────────────────────────────────────┐
│                         🟠 融合通讯系统架构                                    │
│                                                                             │
│  ┌────────────────────────────────────────────────────────────────────┐    │
│  │  通讯接入网关层                                                      │    │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────────┐  │    │
│  │  │ SIP 网关  │  │ XMPP 网关 │  │ SMPP 网关 │  │ WebRTC 网关      │  │    │
│  │  │ (FreeSWITCH                                                   │  │    │
│  │  │  /Kamailio)│  │ (Ejabberd)│  │ (短信网关)│  │ (mediasoup)     │  │    │
│  │  └─────┬────┘  └─────┬────┘  └─────┬────┘  └────────┬─────────┘  │    │
│  └────────┼─────────────┼─────────────┼────────────────┼─────────────┘    │
│           │             │             │                │                   │
│  ┌────────▼─────────────▼─────────────▼────────────────▼─────────────┐    │
│  │  通讯核心服务层                                                      │    │
│  │  ┌────────────────────┐  ┌────────────────────┐  ┌──────────────┐ │    │
│  │  │ 号码管理 & 路由      │  │ 通话控制 (Call Control) │  │ 媒体服务    │ │    │
│  │  │ 分机管理 · DID      │  │ 呼叫建立 · 转接     │  │ RTP 代理    │ │    │
│  │  │ 号码池 · 并发控制    │  │ 三方通话 · 队列    │  │ 混音 · 录播 │ │    │
│  │  └────────────────────┘  └────────────────────┘  └──────────────┘ │    │
│  │  ┌────────────────────┐  ┌────────────────────┐  ┌──────────────┐ │    │
│  │  │ 对讲 & 广播服务      │  │ 即时消息服务         │  │ 录音服务     │ │    │
│  │  │ 组管理 · 话权控制    │  │ 消息路由 · 群组     │  │ 录音存储    │ │    │
│  │  │ 紧急呼叫 · 广播推送  │  │ 文件传输 · 离线消息  │  │ 质量回溯   │ │    │
│  │  └────────────────────┘  └────────────────────┘  └──────────────┘ │    │
│  └────────────────────────────────────────────────────────────────────┘    │
└────────────────────────────────────────────────────────────────────────────┘
            │
┌───────────┼─────────── 与物联网 & 视频深度融合 ───────────┐
│           │                                                 │
│  ┌────────▼────────┐  ┌────────▼────────┐  ┌────────▼─────┐ │
│  │ 🟢 物联网联动     │  │ 🔵 视频联动      │  │ 🧠 LLM 分析  │ │
│  │ 传感器告警→电话   │  │ 视频检测→会商    │  │ 告警分析     │ │
│  │ 设备离线→广播通知  │  │ 异常行为→集群对讲 │  │ 自动生成     │ │
│  │ 环境数据→短信推送  │  │ 警情确认→视频通话 │  │ 调度指令    │ │
│  └─────────────────┘  └─────────────────┘  └──────────────┘ │
└─────────────────────────────────────────────────────────────┘
```

#### 3.12.3 联动场景示例

**场景 1：传感器告警 → 自动电话通知维护人员**

```
1️⃣ 传感器 A 上报"温度 > 85°C" → Kafka 事件: critical_alert
2️⃣ 联动引擎匹配规则: alert.device_id == "SENSOR-A" → call to "maintenance_group"
3️⃣ 通讯系统发起 SIP 呼叫: FreeSWITCH → dialplan → bridge("user/1001", "user/1002")
4️⃣ LLM 生成语音播报: "传感器 A 温度异常，当前 92°C，请立即处理"
5️⃣ 如果无人接听 → 升级呼叫 → 转接值班经理 → 同时发送短信告警
6️⃣ 通话接通 → 将传感器实时数据、视频截图通过 SIP Info 推送到调度台
```

**场景 2：视频 AI 检测到闯入事件 → 建立应急通讯群**

```
1️⃣ 摄像头 GUN-CAM-03 的 AI 分析检测到 "人形越界" → Kafka 事件: video_intrusion
2️⃣ 联动引擎自动创建 MCPTT 对讲组: "应急-03-前门-安全组"
3️⃣ 自动呼叫安保人员 1001/1002/1003 加入对讲组
4️⃣ 推送现场视频到安保人员手机 (WebRTC)
5️⃣ 安保人员通过 PTT 一键对讲通报现场情况
6️⃣ 同步发送消息到 XMPP 群组: "【应急事件】前门区域检测到闯入，已建立对讲组"
7️⃣ LLM Agent 自动生成处置建议并推送到调度台
```

**场景 3：LLM 智能调度 — 一句话触发多系统联动**

```
维护工程师: "前门区域有异常，帮我建立会商并通知所有相关人员"

1️⃣ → LLM Agent 识别意图: [应急调度, 会商, 通知]
2️⃣ → 自动调用:
   📷 get_video_snapshot("前门摄像头") → 获取现场画面
   ☎️ create_conference("前门异常会商") → 创建 SIP 会商室
   📢 broadcast_ptt("ALL_SECURITY", "前门发现异常，请立即关注") → 全组对讲
   📱 send_sms_group(["1001","1002","1003"], "前门异常，请加入会商室 #8001")
3️⃣ → 调度台自动弹出: 现场画面 + 会商控制面板 + 人员在线状态
```

#### 3.12.4 与物联网/视频的统一告警模型

```rust
// 统一告警模型增强 — 完美融合物联网/视频/通讯
#[derive(Debug, Serialize, Deserialize)]
pub struct UnifiedAlert {
    pub alert_id: String,
    pub device_id: String,
    pub alert_type: AlertType,         // SensorThreshold | VideoDetection | JT1078Alarm |
                                       // CommCallLost | CommNoAnswer | System
    pub severity: AlertSeverity,       // Critical | Warning | Info
    pub title: String,
    pub message: String,
    pub source: AlertSource,           // Sensor | VideoAI | JT1078 | Communication | System | LLMDiagnosis
    pub timestamp: DateTime<Utc>,
    pub resolved: bool,
    pub resolved_at: Option<DateTime<Utc>>,
    pub snapshot_url: Option<String>,   // 视频告警关联截图
    pub video_clip_url: Option<String>, // 告警前后视频片段
    pub call_record_url: Option<String>, // 通讯告警关联通话录音
    pub conference_id: Option<String>,  // 自动创建的会商室 ID

    // ===== 联动动作 (由联动引擎填充) =====
    pub auto_actions: Vec<AutoAction>,  // 系统自动执行的联动措施
    pub notified_users: Vec<String>,    // 已通知人员列表
    pub escalation_level: u8,           // 升级级别 0-5
}

pub enum AutoAction {
    /// 发起 SIP 电话呼叫
    MakeCall { callee: String, announcement: String },
    /// 推送 PTT 对讲组广播
    PttBroadcast { group_id: String, message: String },
    /// 发送即时消息
    SendMessage { target: String, content: String },
    /// 创建会商室
    CreateConference { name: String, members: Vec<String> },
    /// 发送短信
    SendSms { phone: String, content: String },
    /// 推送 WebSocket 实时消息到调度台
    PushToConsole { payload: Value },
}
```

#### 3.12.5 通讯核心引擎集成 (Rust)

```rust
// Rust: SIP 通话控制适配器 (对接 FreeSWITCH Event Socket)
use tokio::net::TcpStream;

pub struct FreeSwitchClient {
    stream: TcpStream,
    host: String,
    port: u16,
    password: String,
}

impl FreeSwitchClient {
    /// 发起 SIP 呼叫: 外呼号码并播放语音
    pub async fn originate_call(&mut self, callee: &str, announcement: &str) -> Result<String> {
        let cmd = format!(
            "bgapi originate user/{} &playback({})\n\n",
            callee, announcement
        );
        self.send_command(&cmd).await
    }

    /// 创建多方会商室
    pub async fn create_conference(&mut self, name: &str, pin: &str) -> Result<String> {
        let cmd = format!(
            "bgapi conference {} bgdial user/{}..\n\n",
            name, pin
        );
        self.send_command(&cmd).await
    }

    /// 创建 PTT 对讲组 (MCPTT)
    pub async fn create_ptt_group(&mut self, group_id: &str, members: &[&str]) -> Result<String> {
        let cmd = format!(
            "bgapi conference {} --ptt --roles {}..\n\n",
            group_id, members.join(",")
        );
        self.send_command(&cmd).await
    }

    /// 检查通话状态
    pub async fn check_call_status(&mut self, call_id: &str) -> Result<CallStatus> {
        let cmd = format!("api show calls like {} {}\n\n", call_id,);
        let resp = self.send_command(&cmd).await?;
        self.parse_call_status(&resp)
    }
}
```

#### 3.12.6 三基座融合事件总线

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        统一事件总线 (Kafka / Event Bus)                        │
│                                                                              │
│  ┌──────────────────────┐     ┌──────────────────────┐                       │
│  │ 🟢 IoT 事件 (raw-*)   │     │ 🟠 通讯事件 (comm-*)  │                       │
│  │ topic: raw-sensor     │     │ topic: comm-call     │                       │
│  │ topic: raw-vehicle    │     │ topic: comm-ptt      │                       │
│  │ topic: raw-drone      │     │ topic: comm-im       │                       │
│  └─────────┬────────────┘     │ topic: comm-sms      │                       │
│            │                  └─────────┬────────────┘                       │
│  ┌─────────▼────────────────────────────▼─────────────────────────────┐    │
│  │  融合联动引擎 (Fusion Action Engine)                                  │    │
│  │                                                                     │    │
│  │  🔗 规则示例:                                                       │    │
│  │   IF (raw-sensor.temperature > 85) THEN                             │    │
│  │     → comm-call: originate(device.maintainer, "温度告警")            │    │
│  │     → video-snapshot: capture(device.nearby_camera)                 │    │
│  │     → comm-im: send(device.group, "传感器告警，已截图")              │    │
│  │                                                                     │    │
│  │   IF (video-ai.intrusion == true) THEN                               │    │
│  │     → comm-ptt: create_group("应急-{event_id}", security_team)      │    │
│  │     → comm-call: originate(security_lead, "侵入事件已启动对讲组")    │    │
│  │     → comm-im: create_group_chat("应急-{event_id}", security_team)  │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│            │                    │                    │                       │
│            ▼                    ▼                    ▼                       │
│  ┌──────────────────┐  ┌──────────────────┐  ┌────────────────────┐        │
│  │ IoT 执行反馈       │  │ 视频联动反馈      │  │ 通讯执行反馈         │        │
│  │ (设备控制/OTA)    │  │ (云台追踪/录像)   │  │ (呼叫结果/对讲确认) │        │
│  └──────────────────┘  └──────────────────┘  └────────────────────┘        │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 四、三大平台互联互通规范

> **核心原则**: 融合物联网平台、融合视频平台、融合通讯平台各自独立开发、独立部署、独立演进。三者之间通过标准化接口和协议实现互联互通，杜绝信息孤岛，避免重复建设。

### 4.1 互联互通总览

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                           三大平台互联互通架构                                    │
│                                                                              │
│  ┌────────────────┐      ┌────────────────┐      ┌────────────────┐         │
│  │ 🟢 融合物联网    │      │ 🔵 融合视频     │      │ 🟠 融合通讯     │         │
│  │    平台         │      │    平台         │      │    平台         │         │
│  │ (CarpIOT)      │      │ (VideoSys)     │      │ (CommSys)      │         │
│  └───────┬────────┘      └───────┬────────┘      └───────┬────────┘         │
│          │                       │                       │                   │
│          └───────────┬───────────┴───────────┬───────────┘                   │
│                      │                       │                               │
│                      ▼                       ▼                               │
│          ┌─────────────────────────────────────────────────────┐             │
│          │       互联互通协议层 (Interoperability Protocol)      │             │
│          │  ┌─────────────────┐  ┌─────────────────────────┐  │             │
│          │  │ 统一 API 网关    │  │ 统一事件总线              │  │             │
│          │  │ (Kong/APISIX)  │  │ (Kafka/Redpanda)        │  │             │
│          │  └─────────────────┘  └─────────────────────────┘  │             │
│          │  ┌─────────────────┐  ┌─────────────────────────┐  │             │
│          │  │ 统一认证鉴权      │  │ 统一设备标识              │  │             │
│          │  │ (OAuth 2.0 +    │  │ (UUID + 平台前缀)       │  │             │
│          │  │  OIDC)          │  │                         │  │             │
│          │  └─────────────────┘  └─────────────────────────┘  │             │
│          └─────────────────────────────────────────────────────┘             │
└──────────────────────────────────────────────────────────────────────────────┘
```

### 4.2 统一设备标识协议

每个平台维护自身设备数据库，通过唯一 ID 格式区分设备归属：

| 平台 | 设备 ID 前缀 | 示例 | 说明 |
|------|------------|------|------|
| 🟢 融合物联网 | `iot-` | `iot-a1b2c3d4` | 本平台管理 |
| 🔵 融合视频 | `video-` | `video-e5f6g7h8` | 视频平台管理 |
| 🟠 融合通讯 | `comm-` | `comm-i9j0k1l2` | 通讯平台管理 |

```rust
/// 跨平台设备引用 — 通过统一设备标识即可获取设备元数据
pub struct CrossPlatformDeviceRef {
    pub platform: String,       // "iot" | "video" | "comm"
    pub device_id: String,      // 完整设备 ID (含前缀)
    pub device_type: String,    // 设备类型 (各平台自有枚举)
    pub name: String,
    pub last_seen: DateTime<Utc>,
    pub capability: Vec<String>, // 能力描述: ["video_stream", "audio_call", "ptt_group"]
}
```

### 4.3 统一事件路由协议

各平台通过共享 Kafka/Redpanda 事件总线交换事件，采用标准化 topic 命名：

```
topic 命名规范: {platform}.{domain}.{event_type}.{version}
示例:
  iot.sensor.alert.v1         # 物联网告警事件
  video.camera.detection.v1   # 视频 AI 检测事件
  comm.call.status.v1         # 通讯通话状态事件

事件消息体通用格式:
{
  "event_id": "evt-uuid",
  "source_platform": "iot",
  "source_device_id": "iot-a1b2c3d4",
  "event_type": "sensor_alert",
  "timestamp": "2026-05-19T12:00:00Z",
  "severity": "critical",
  "payload": { /* 各平台自定义负载 */ },
  "cross_references": [
    { "platform": "video", "device_id": "video-e5f6g7h8", "relation": "nearby_camera" },
    { "platform": "comm", "device_id": "comm-i9j0k1l2", "relation": "maintainer_phone" }
  ]
}
```

### 4.4 统一 API 网关与契约

各平台通过统一 API 网关对外暴露标准 REST/gRPC 接口：

```protobuf
service CrossPlatformQuery {
  rpc GetDevice(GetDeviceRequest) returns (GetDeviceResponse);
  rpc GetNearbyDevices(GetNearbyDevicesRequest) returns (GetNearbyDevicesResponse);
  rpc SubscribeEvents(SubscribeEventsRequest) returns (stream PlatformEvent);
}

message GetDeviceRequest {
  string device_id = 1;  // "iot-xxx" / "video-xxx" / "comm-xxx"
}

message GetDeviceResponse {
  string platform = 1;
  string device_id = 2;
  string device_type = 3;
  string name = 4;
  string status = 5;
  google.protobuf.Struct extended_info = 6;
}
```

### 4.5 统一认证鉴权 (跨平台 SSO)

```
┌──────────────┐    ┌──────────────────┐    ┌──────────────┐
│ IoT 平台      │    │ 统一认证中心      │    │ 视频/通讯平台  │
│  请求访问      │───▶│ (OAuth 2.0 +    │───▶│  验证 Token   │
│  视频平台     │    │  OIDC Keycloak) │    │  返回数据     │
│              │◀───│  签发 JWT Token  │◀───│              │
└──────────────┘    └──────────────────┘    └──────────────┘
```

- 统一 OAuth 2.0 授权服务器 (Keycloak / Authing)
- JWT Token 携带用户角色和跨平台权限声明
- 平台间服务调用使用 Service Account + Client Credentials 模式

### 4.6 统一告警联动协议

```rust
/// 跨平台告警联动消息体
pub struct CrossPlatformAlert {
    pub source_platform: String,           // 告警来源平台
    pub source_device_id: String,          // 告警设备
    pub alert_type: String,                // sensor_threshold | video_intrusion | call_lost
    pub severity: String,                  // critical | warning | info
    pub title: String,
    pub message: String,
    pub timestamp: DateTime<Utc>,
    pub requested_actions: Vec<RequestedAction>,
    pub related_devices: Vec<CrossPlatformDeviceRef>,
}

pub enum RequestedAction {
    PushVideoSnapshot { camera_device_id: String },
    MakeVoiceCall { callee_number: String, announcement_template: String },
    CreatePttGroup { group_name: String, members: Vec<String> },
    SendSms { phone: String, template: String, params: HashMap<String, String> },
    SendInstantMessage { target_jid: String, content: String },
}
```

**联动流程**: IoT 平台告警 → 发布 CrossPlatformAlert 到共享事件总线 → Video 平台推送截图 → Comm 平台发起呼叫 → 汇总结果推送到运营中心。

### 4.7 各平台独立边界

| 维度 | 🟢 融合物联网平台 | 🔵 融合视频平台 | 🟠 融合通讯平台 |
|------|-----------------|----------------|----------------|
| **管理设备** | 传感器/车联网/无人装备/边缘网关 | 摄像头/NVR/DVR/视频AI | IP电话/对讲机/广播/集群手台 |
| **自有数据库** | `iot_devices`, `iot_metrics` | `video_devices`, `video_recordings` | `comm_extensions`, `call_records` |
| **自有协议** | MQTT/CoAP/TCP/LoRaWAN | GB/T 28181/JT 1078/RTSP/ONVIF | SIP/XMPP/SMPP/MCPTT |
| **核心功能** | 数据采集/时序分析/故障诊断 | 视频接入/存储/转码/AI分析 | 呼叫/对讲/IM/短信/调度 |
| **对外接口** | REST/gRPC/WebHook | REST/gRPC/WebHook/GB 28181 | REST/gRPC/WebHook/SIP |

### 4.8 避免重复建设清单

| 能力 | 归属平台 | 其他平台不再重复建设 |
|------|---------|-------------------|
| 设备位置追踪 & 地理围栏 | 🟢 物联网平台 | 视频/通讯平台通过 API 查询 |
| 时序指标存储 & 流计算 | 🟢 物联网平台 | 视频/通讯平台直接写入共享 Kafka |
| 视频接入 & 流媒体服务 | 🔵 视频平台 | 物联网/通讯平台通过引用关联 |
| 视频 AI 分析 | 🔵 视频平台 | 物联网/通讯平台通过 API 触发 |
| VoIP 通话 & 会议服务 | 🟠 通讯平台 | 物联网/视频平台通过 SIP API 触发 |
| 集群对讲 & 群组管理 | 🟠 通讯平台 | 物联网/视频平台通过 WebHook 触发 |
| 短信/5G 消息发送 | 🟠 通讯平台 | 物联网/视频平台通过 SMPP API 提交 |
| 用户认证 & 权限管理 | 统一认证中心 | 三个平台复用同一 OAuth 2.0 服务 |
| GIS 地理信息服务 | 共享 GIS 服务 | 三个平台通过 REST API 统一查询 |

---

## 五、关键性能指标

| 指标 | 目标值 |
|------|--------|
| 最大并发连接 | 2,000,000+ |
| 设备数据端到端延迟 | <100ms (P99) |
| 告警检测延迟 | <5s |
| LLM 单次推理延迟 | <2s (简单诊断) / <10s (复杂分析) |
| API 响应时间 | <50ms (P99) |
| 视频流首帧延迟 | <500ms |
| 系统可用性 | 99.99% (全年停机 <53分钟) |
| 数据库写入吞吐 | 200,000+ 写入/秒 |
| 每日数据量 | ~17TB (200 万 × 1KB × 86400/10) |

---

## 六、演进路线图

| 阶段 | 里程碑 | 时间 |
|------|--------|------|
| **Phase 1** | 核心架构落地: 协议网关(100万级) + 基础设备管理 + PostgreSQL | 1-2 月 |
| **Phase 2** | 流计算引入: Kafka + RisingWave + 告警引擎 | 3-4 月 |
| **Phase 3** | 本地 LLM 集成: Qwen3.6 推理服务 + RAG 知识库 + 智能对话 | 5-6 月 |
| **Phase 4** | 视频融合: GB 28181 网关 + 视频管理 + AI 视频分析 | 7-8 月 |
| **Phase 5** | 弹性扩展 & 运维: Kubernetes 部署 + 自动扩缩容 + 全链路监控 | 9-10 月 |
| **Phase 6** | 持续优化: 200 万+ 压力测试 + 性能调优 + 多集群联邦 | 11-12 月 |

---

## 七、总结

CarpIOT v2.2 正式定位为**智慧城市三大基座之一：融合物联网系统**，以 **Rust** 为核心编程语言，结合 **C++** 高性能内核。系统具备与另外两大基座（融合视频系统、融合通讯系统）进行高效率互联互通的接口和能力，统一规划内部通信协议、心跳机制、数据字段。核心设计理念包括：

1. **独立开发 互联互通** — 三大平台各自独立开发、独立部署、独立演进，通过统一设备标识协议、统一事件路由、统一 API 网关、统一认证鉴权、统一告警联动协议实现无缝协作，杜绝信息孤岛和重复建设
2. **标准互联互通规范** — 涵盖设备 ID 前缀体系 (`iot-`/`video-`/`comm-`)、Kafka 事件 topic 命名规范、gRPC 跨平台查询 Proto、OAuth 2.0 + OIDC 跨平台 SSO、告警联动 `CrossPlatformAlert` 消息体
3. **本平台核心能力** — 融合物联网平台专注于 200 万+ 设备接入（MQTT/CoAP/TCP/LoRaWAN）、实时流计算（Kafka + RisingWave）、时序数据存储与分析、本地 LLM 智能诊断（Qwen3.6-14B + DeepSeek-V4-Lite）
4. **Agent 对话系统** — 工具调用 (Tool-Use) 驱动的人机交互，支持"一句话触发多系统联动"（本平台告警 + 视频平台取证 + 通讯平台调度）
5. **跨平台设备引用** — 本平台通过 `cross_platform_device_refs` 表轻量级关联视频/通讯设备，详情通过统一 API 网关向对应平台实时查询，避免数据冗余
6. **融合联动引擎** — 事件驱动总线连接三大平台，传感器告警 → 发布 CrossPlatformAlert → 视频平台自动推送截图 → 通讯平台自动拨打维护人员，形成完整信息闭环
7. **视频无缝融合** — 本平台通过 API 与融合视频平台对接，支持 GB/T 28181 + JT/T 1078 + RTSP/RTMP/HLS/WebRTC/ONVIF 等协议的设备信息获取和联动
8. **通讯系统无缝衔接** — 本平台通过 API/WebHook 与融合通讯平台对接，支持 SIP 呼叫、集群对讲、即时消息、短信联动
9. **信创全栈兼容** — 适配麒麟 V10/统信 UOS/华为 openEuler 操作系统，达梦/人大金仓/GaussDB 数据库，SuperMap/MapGIS/天地图 GIS，以及东方通/宝兰德等国产中间件
10. **全链路异步 + 弹性扩展** — Tokio 异步运行时 + Kafka 消息总线 + RisingWave 流计算 + 无状态网关层 + 分区数据存储

---

*文档版本: v2.2 | 最后更新: 2026-05-19*
