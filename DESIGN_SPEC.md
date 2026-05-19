# CarpIOT — 融合物联网系统 详细设计规范

> **版本**: v2.2  
> **定位**: 智慧城市三大基座之一 — 融合物联网系统  
> **设计目标**: 高效、强壮、弹性扩展的系统架构，具备与融合视频系统、融合通讯系统高效率互联互通的接口和能力，统一规划内部通信协议、心跳机制、数据字段

---

## 一、系统模块架构

### 1.1 模块总览

```
carpiot/
├── src/
│   ├── main.rs                          # 系统入口、模块组装、优雅关闭
│   │
│   ├── gateway/                         # 🟢 设备接入网关层
│   │   ├── mod.rs
│   │   ├── tcp/                         # TCP Socket 长连接服务器
│   │   │   ├── mod.rs
│   │   │   ├── listener.rs              # 连接监听 & accept
│   │   │   ├── session.rs               # 会话管理 (200 万+ 级)
│   │   │   ├── codec.rs                 # 自定义协议编解码器
│   │   │   └── keepalive.rs             # TCP Keep-Alive 心跳
│   │   ├── mqtt/                        # MQTT v3.1.1 / v5
│   │   │   ├── mod.rs
│   │   │   ├── broker.rs                # 轻量 MQTT Broker
│   │   │   ├── session.rs               # 会话 & 遗嘱消息
│   │   │   └── topic.rs                 # 主题路由 & ACL
│   │   ├── coap/                        # CoAP / LwM2M
│   │   │   ├── mod.rs
│   │   │   ├── server.rs                # CoAP 服务器
│   │   │   └── resource.rs              # 资源定义
│   │   ├── http/                        # HTTP/2 + gRPC
│   │   │   ├── mod.rs
│   │   │   └── grpc.rs                  # gRPC 设备接入
│   │   ├── lorawan/                     # LoRaWAN 网关
│   │   │   ├── mod.rs
│   │   │   └── packet.rs                # LoRaWAN 包解析
│   │   └── connection/                  # 连接管理器
│   │       ├── mod.rs
│   │       ├── manager.rs               # 统一连接管理器 (核心引擎)
│   │       ├── router.rs                # 一致性哈希路由
│   │       ├── session_store.rs         # 会话存储 (Redis)
│   │       └── rate_limiter.rs          # 连接速率限制 & 防抖
│   │
│   ├── protocol/                        # 🟢 内部协议定义
│   │   ├── mod.rs
│   │   ├── heartbeat.rs                 # 三层心跳协议实现
│   │   ├── device_packet.rs             # 设备数据包通用格式
│   │   ├── command.rs                   # 下行指令定义
│   │   ├── event.rs                     # 内部事件定义
│   │   └── codec.rs                     # 协议编解码器
│   │
│   ├── device/                          # 🟢 设备管理核心
│   │   ├── mod.rs
│   │   ├── registry.rs                  # 设备注册 & 生命周期
│   │   ├── shadow.rs                    # 设备影子 (Device Shadow)
│   │   ├── status.rs                    # 设备状态机
│   │   ├── profile.rs                   # 设备配置模板
│   │   ├── firmware.rs                  # OTA 固件升级
│   │   └── tag_group.rs                 # 标签 & 分组管理
│   │
│   ├── data/                            # 🟢 数据处理管道
│   │   ├── mod.rs
│   │   ├── ingestion.rs                 # 数据采集入口
│   │   ├── transform.rs                 # 数据清洗 & 转换
│   │   ├── aggregation.rs              # 时间窗口聚合
│   │   ├── tsdb.rs                      # 时序数据存储
│   │   └── cold_storage.rs             # 冷数据归档
│   │
│   ├── stream/                          # 🟢 流计算引擎
│   │   ├── mod.rs
│   │   ├── kafka.rs                     # Kafka 生产者/消费者
│   │   ├── risingwave.rs               # RisingWave SQL 执行
│   │   └── rule_engine.rs              # 规则引擎 (告警规则)
│   │
│   ├── alert/                           # 🟢 告警系统
│   │   ├── mod.rs
│   │   ├── detector.rs                  # 告警检测器
│   │   ├── rule.rs                      # 告警规则管理
│   │   ├── dedup.rs                     # 告警去重 & 抑制
│   │   ├── escalation.rs               # 告警升级机制
│   │   └── notification.rs             # 告警通知 (本平台)
│   │
│   ├── llm/                             # 🟢 本地智能大模型
│   │   ├── mod.rs
│   │   ├── inference.rs                 # 推理引擎封装
│   │   ├── diagnose.rs                  # 故障诊断管道
│   │   ├── agent.rs                     # LLM Agent 对话引擎
│   │   ├── rag.rs                       # RAG 知识库检索
│   │   └── prompt.rs                    # 提示词模板
│   │
│   ├── interconnect/                    # 🔗 跨平台互联互通 (核心新增)
│   │   ├── mod.rs
│   │   ├── contract.rs                  # 互联互通契约定义
│   │   ├── api_gateway.rs              # 统一 API 网关客户端
│   │   ├── event_bus.rs                # 跨平台事件总线
│   │   ├── auth.rs                      # 跨平台 OAuth 2.0
│   │   ├── heartbeat.rs                # 跨平台心跳探测
│   │   ├── video_adapter.rs            # 融合视频平台适配器
│   │   ├── comm_adapter.rs             # 融合通讯平台适配器
│   │   └── cross_ref.rs                # 跨平台设备引用管理
│   │
│   ├── api/                             # 🟢 对外 API (REST + gRPC)
│   │   ├── mod.rs
│   │   ├── rest/                        # RESTful API
│   │   │   ├── mod.rs
│   │   │   ├── device.rs               # 设备管理 API
│   │   │   ├── data.rs                 # 数据查询 API
│   │   │   ├── alert.rs                # 告警管理 API
│   │   │   └── system.rs               # 系统管理 API
│   │   ├── grpc/                        # gRPC API
│   │   │   ├── mod.rs
│   │   │   └── service.rs
│   │   └── middleware.rs               # 认证/限流/日志中间件
│   │
│   ├── model/                           # 🟢 数据模型
│   │   ├── mod.rs
│   │   ├── device.rs                    # 设备模型
│   │   ├── metric.rs                    # 指标模型
│   │   ├── alert.rs                     # 告警模型
│   │   ├── event.rs                     # 事件模型
│   │   └── interconnect.rs             # 互联互通数据模型
│   │
│   ├── storage/                         # 🟢 存储抽象层
│   │   ├── mod.rs
│   │   ├── postgres.rs                  # PostgreSQL 实现
│   │   ├── redis.rs                     # Redis 实现
│   │   ├── clickhouse.rs                # ClickHouse 实现
│   │   ├── s3.rs                        # MinIO/S3 实现
│   │   └── cache.rs                     # 多级缓存
│   │
│   ├── security/                        # 🟢 安全
│   │   ├── mod.rs
│   │   ├── auth.rs                      # 认证
│   │   ├── tls.rs                       # TLS 管理
│   │   ├── rbac.rs                      # 权限控制
│   │   └── audit.rs                     # 审计日志
│   │
│   ├── monitor/                         # 🟢 可观测性
│   │   ├── mod.rs
│   │   ├── metrics.rs                   # 指标采集
│   │   ├── tracing.rs                   # 链路追踪
│   │   ├── health.rs                    # 健康检查
│   │   └── pprof.rs                     # 性能分析
│   │
│   ├── config/                          # 🟢 配置管理
│   │   ├── mod.rs
│   │   └── settings.rs                 # 配置结构体 & 热加载
│   │
│   └── error/                           # 🟢 错误处理
│       ├── mod.rs
│       └── kinds.rs                     # 错误类型定义
│
├── proto/                               # gRPC Proto 定义
│   ├── device.proto                     # 设备管理 Proto
│   ├── data.proto                       # 数据查询 Proto
│   ├── alert.proto                      # 告警 Proto
│   └── cross_platform.proto            # 跨平台互联互通 Proto
│
├── migrations/                          # 数据库迁移
│   ├── 001_iot_devices.sql
│   ├── 002_device_metrics.sql
│   ├── 003_alerts.sql
│   └── 004_cross_platform_refs.sql
│
├── cpp-kernel/                          # C++ 高性能内核 (可选)
│   ├── protocol_parser/
│   ├── ring_buffer/
│   └── video_codec/
│
├── config/
│   ├── default.toml                     # 默认配置
│   ├── production.toml                  # 生产配置
│   └── xinchuang.toml                   # 信创环境配置
│
├── config.toml
├── Cargo.toml
├── ARCHITECTURE.md
├── DESIGN_SPEC.md                       # 本文档
└── README.md
```

### 1.2 模块依赖关系

```
main.rs
 ├── config       ← 配置加载 (config-rs)
 ├── gateway/*    ← 协议网关 (tokio + dashmap)
 │    └── protocol/*  ← 内部协议解析
 ├── device/*     ← 设备管理 (sqlx + redis)
 ├── data/*       ← 数据处理 (kafka + clickhouse)
 ├── stream/*     ← 流计算
 ├── alert/*      ← 告警引擎
 ├── llm/*        ← 智能分析 (candle + llama.cpp)
 ├── interconnect/*  ← 互联互通层 (重点模块)
 │    ├── video_adapter.rs  → HTTP/gRPC → 融合视频平台
 │    ├── comm_adapter.rs   → HTTP/SIP → 融合通讯平台
 │    └── event_bus.rs      → Kafka → 共享事件总线
 ├── api/*        ← 对外 API 层
 ├── storage/*    ← 存储抽象
 ├── security/*   ← 安全
 └── monitor/*    ← 可观测性
```

---

## 二、功能模块详细设计

### 2.1 连接管理器 (Connection Manager)

```rust
/// 统一连接管理器 — 管理所有协议类型的设备连接
pub struct ConnectionManager {
    /// 所有活跃会话 (无锁并发 Map, 200 万+ 级别)
    sessions: Arc<DashMap<String, DeviceSession>>,
    /// 按网关 ID 分片的会话索引
    gateway_index: Arc<DashMap<String, HashSet<String>>>,
    /// 连接限速器 (每网关)
    rate_limiter: RateLimiter,
    /// 配置
    config: ConnectionConfig,
}

impl ConnectionManager {
    /// 注册新连接
    pub async fn register(
        &self,
        device_id: String,
        protocol: ProtocolType,
        conn_tx: mpsc::Sender<Vec<u8>>,
        remote_addr: SocketAddr,
    ) -> Result<()>;

    /// 注销连接 (设备离线/超时)
    pub async fn unregister(&self, device_id: &str) -> Result<()>;

    /// 发送下行指令到设备
    pub async fn send_command(&self, device_id: &str, cmd: DownstreamCommand) -> Result<()>;

    /// 获取在线设备数
    pub fn online_count(&self) -> usize;

    /// 批量获取设备状态
    pub fn batch_status(&self, device_ids: &[String]) -> Vec<DeviceStatus>;
}

/// 设备会话结构
pub struct DeviceSession {
    pub device_id: String,
    pub protocol: ProtocolType,
    pub protocol_version: String,
    pub connected_at: Instant,
    pub last_heartbeat: Instant,
    pub remote_addr: SocketAddr,
    pub tx: mpsc::Sender<Vec<u8>>,           // 下行通道
    pub metadata: DeviceSessionMetadata,
    pub heartbeat_config: HeartbeatConfig,     // 独立心跳配置
}

/// 200 万级会话存储策略
/// 热数据: ARC (内存) — 最近活跃会话
/// 温数据: Redis Cluster — 设备影子 + 离线消息
/// 冷数据: PostgreSQL — 历史连接记录
pub struct SessionStore {
    hot: Arc<DashMap<String, DeviceSession>>,   // 内存热数据
    warm: RedisPool,                              // Redis 持久化
    cold: PgPool,                                 // 历史归档
}
```

### 2.2 设备状态机

```
                    ┌──────────┐
                    │  CREATED  │  ← 设备注册入库
                    └─────┬────┘
                          │ 首次上线
                    ┌─────▼────┐
              ┌────▶│  ONLINE   │◀──── 心跳恢复
              │     └─────┬────┘
              │           │ 心跳超时
              │     ┌─────▼──────┐
              │     │  HEARTBEAT  │  ← 心跳超时窗口期
              │     │   TIMEOUT   │    (可配置, 默认 30s)
              │     └─────┬──────┘
              │           │ 超时期满
              │     ┌─────▼────┐
              │     │  OFFLINE  │─────▶ 触发告警
              │     └─────┬────┘
              │           │ 长时间离线 (>24h)
              │     ┌─────▼──────┐
              │     │  DEACTIVE   │  ← 设备失活
              │     └─────┬──────┘
              │           │ 管理员重激活
              └───────────┘

    其他状态:
    ┌───────────┐    ┌────────────┐    ┌──────────────┐
    │ MAINTENANCE│    │  FIRMWARE   │    │   ALARM      │
    │  (维护中)  │    │ (固件升级中)│    │  (告警中)    │
    └───────────┘    └────────────┘    └──────────────┘
```

```rust
pub enum DeviceStatus {
    Created,          // 已注册, 未上线
    Online,           // 在线 (心跳正常)
    HeartbeatTimeout, // 心跳超时 (窗口期内)
    Offline,          // 离线 (已触发告警)
    Deactivated,      // 失活 (需人工介入)
    Maintenance,      // 维护模式
    FirmwareUpgrade,  // 固件升级中
    Alarm,            // 告警状态
}
```

---

## 三、互联互通接口规范 (Cross-Platform)

### 3.1 互联互通契约

```rust
/// ============================================================
/// 三大平台互联互通核心契约
///   融合物联网  ←→  融合视频
///   融合物联网  ←→  融合通讯
/// ============================================================

/// 平台标识枚举
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum PlatformId {
    Iot,        // 融合物联网平台
    Video,      // 融合视频平台
    Comm,       // 融合通讯平台
}

impl PlatformId {
    pub fn prefix(&self) -> &'static str {
        match self {
            PlatformId::Iot   => "iot",
            PlatformId::Video => "video",
            PlatformId::Comm  => "comm",
        }
    }
    /// 从设备 ID 解析所属平台
    pub fn from_device_id(device_id: &str) -> Option<Self> {
        if device_id.starts_with("iot-")   => Some(Self::Iot),
        if device_id.starts_with("video-") => Some(Self::Video),
        if device_id.starts_with("comm-")  => Some(Self::Comm),
        _ => None,
    }
}
```

### 3.2 互联互通接口定义

```rust
/// ============================================================
/// 融合物联网 → 融合视频平台 接口 (IoT → Video)
/// ============================================================
#[async_trait]
pub trait VideoPlatformClient: Send + Sync {
    /// 1. 获取视频设备详情 (通过 IoT 设备关联的视频设备 ID)
    async fn get_video_device(&self, video_device_id: &str) -> Result<VideoDeviceInfo>;

    /// 2. 获取视频设备最近的截图
    async fn capture_snapshot(&self, video_device_id: &str) -> Result<Vec<u8>>;

    /// 3. 获取视频设备实时流地址 (RTSP/HLS/WebRTC)
    async fn get_stream_url(&self, video_device_id: &str, protocol: StreamProtocol) -> Result<String>;

    /// 4. 触发视频 AI 分析 (返回检测结果)
    async fn trigger_ai_detection(&self, video_device_id: &str, detection_type: DetectionType) -> Result<AiDetectionResult>;

    /// 5. 查询视频设备在线状态
    async fn get_video_device_status(&self, video_device_id: &str) -> Result<DeviceStatus>;

    /// 6. 获取视频设备历史录像列表
    async fn list_recordings(&self, video_device_id: &str, start: DateTime<Utc>, end: DateTime<Utc>) -> Result<Vec<RecordingInfo>>;

    /// 7. 健康检查: 视频平台是否在线
    async fn health_check(&self) -> Result<HealthStatus>;
}

/// ============================================================
/// 融合物联网 → 融合通讯平台 接口 (IoT → Comm)
/// ============================================================
#[async_trait]
pub trait CommPlatformClient: Send + Sync {
    /// 1. 发起 SIP 语音呼叫
    async fn make_voice_call(&self, callee: &str, announcement: &str) -> Result<CallSession>;

    /// 2. 创建集群对讲组
    async fn create_ptt_group(&self, group_name: &str, members: &[String]) -> Result<PttGroup>;

    /// 3. 向对讲组发送广播
    async fn ptt_broadcast(&self, group_id: &str, message: &str) -> Result<()>;

    /// 4. 发送即时消息
    async fn send_im_message(&self, target: &str, content: &str) -> Result<()>;

    /// 5. 发送短信
    async fn send_sms(&self, phone: &str, content: &str) -> Result<SmsStatus>;

    /// 6. 获取通讯设备在线状态
    async fn get_comm_device_status(&self, comm_device_id: &str) -> Result<DeviceStatus>;

    /// 7. 创建多方会商室
    async fn create_conference(&self, name: &str, members: &[String]) -> Result<ConferenceRoom>;

    /// 8. 健康检查: 通讯平台是否在线
    async fn health_check(&self) -> Result<HealthStatus>;
}
```

### 3.3 跨平台事件总线协议

```rust
/// ============================================================
/// 跨平台事件消息体 (Kafka Topic 标准格式)
///   Topic 命名: {platform}.{domain}.{event_type}.v1
///   示例: iot.alert.sensor_high_temp.v1
///         video.detection.intrusion.v1
///         comm.call.emergency.v1
/// ============================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrossPlatformEvent {
    /// 事件唯一 ID
    pub event_id: String,
    /// 来源平台
    pub source_platform: PlatformId,
    /// 来源设备 ID
    pub source_device_id: String,
    /// 事件类型 (各平台自有定义)
    pub event_type: String,
    /// 事件发生时间
    pub timestamp: DateTime<Utc>,
    /// 严重级别
    pub severity: EventSeverity,
    /// 事件标题 (简短描述)
    pub title: String,
    /// 事件详情
    pub message: String,

    /// 关联设备 (跨平台引用)
    pub related_devices: Vec<CrossPlatformDeviceRef>,

    /// 联动请求 (可选, 请求其他平台执行的动作)
    pub requested_actions: Vec<CrossPlatformAction>,

    /// 扩展字段
    pub extensions: HashMap<String, Value>,
}

/// 跨平台联动动作
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CrossPlatformAction {
    // ---- 视频平台动作 ----
    CaptureSnapshot {
        camera_id: String,
        reason: String,
    },
    StartRecording {
        camera_id: String,
        duration_sec: u32,
    },
    TriggerAiAnalysis {
        camera_id: String,
        detection_type: DetectionType,
    },

    // ---- 通讯平台动作 ----
    VoiceCall {
        callee: String,
        announcement_template: String,
        params: HashMap<String, String>,
    },
    PttBroadcast {
        group_id: String,
        message_content: String,
    },
    CreateConference {
        name: String,
        members: Vec<String>,
    },
    SendSms {
        phone: String,
        content_template: String,
        params: HashMap<String, String>,
    },
    SendIm {
        target: String,   // JID / 用户 ID
        content: String,
    },
}

/// 跨平台设备引用
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrossPlatformDeviceRef {
    pub platform: PlatformId,
    pub device_id: String,        // 含前缀: iot-xxx / video-xxx / comm-xxx
    pub relation_type: String,    // nearby | monitors | controlled_by | linked
    pub description: String,
    pub api_endpoint: Option<String>, // 实时查询 API 路径
}
```

### 3.4 跨平台心跳协议

```rust
/// ============================================================
/// 跨平台心跳协议 — 三大平台间互相探测存活状态
/// 周期: 10 秒
/// 超时阈值: 3 次 (30 秒无响应视为平台离线)
/// ============================================================

/// 跨平台心跳请求 (每 10 秒由各平台主动发起)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrossPlatformHeartbeat {
    /// 源平台标识
    pub source_platform: PlatformId,
    /// 源平台实例 ID (多实例部署时区分)
    pub instance_id: String,
    /// 时间戳
    pub timestamp: DateTime<Utc>,
    /// 序列号 (用于检测消息乱序)
    pub sequence: u64,
    /// 本平台承载的设备在线数
    pub online_device_count: u64,
    /// 本平台自身健康状态
    pub self_health: HealthStatus,
    /// 本平台支持的接口版本
    pub api_version: String,
}

/// 跨平台心跳响应
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrossPlatformHeartbeatAck {
    pub source_platform: PlatformId,
    pub instance_id: String,
    pub timestamp: DateTime<Utc>,
    pub sequence: u64,
    pub ack_sequence: u64,      // 确认的心跳序列号
    pub self_health: HealthStatus,
    pub api_version: String,
}

/// 跨平台心跳管理器
pub struct CrossPlatformHeartbeatManager {
    /// 目标平台 (Video / Comm)
    target_platform: PlatformId,
    /// HTTP 客户端 (通过统一 API 网关)
    client: reqwest::Client,
    /// 心跳端点 URL
    heartbeat_url: String,
    /// 上次心跳时间
    last_heartbeat: Mutex<Option<Instant>>,
    /// 连续失败次数
    consecutive_failures: AtomicU32,
    /// 平台状态
    peer_status: RwLock<PeerPlatformStatus>,
}

impl CrossPlatformHeartbeatManager {
    /// 启动心跳监控
    pub async fn start(self: Arc<Self>) {
        let mut seq = 0u64;
        loop {
            seq += 1;
            let heartbeat = CrossPlatformHeartbeat {
                source_platform: PlatformId::Iot,
                instance_id: self.instance_id.clone(),
                timestamp: Utc::now(),
                sequence: seq,
                online_device_count: self.get_online_count().await,
                self_health: self.get_self_health().await,
                api_version: "2.2".to_string(),
            };

            match self.send_heartbeat(&heartbeat).await {
                Ok(ack) => {
                    self.consecutive_failures.store(0, Ordering::Release);
                    *self.last_heartbeat.lock() = Some(Instant::now());
                    self.update_peer_status(PeerStatus::Online, &ack);
                    tracing::debug!("平台 {} 心跳正常", self.target_platform);
                }
                Err(e) => {
                    let fails = self.consecutive_failures.fetch_add(1, Ordering::AcqRel) + 1;
                    if fails >= 3 {
                        tracing::warn!("平台 {} 连续 {} 次心跳失败 → 标记离线", self.target_platform, fails);
                        self.update_peer_status(PeerStatus::Offline, None);
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    }

    /// 获取对端平台当前状态
    pub fn get_peer_status(&self) -> PeerPlatformStatus {
        self.peer_status.read().clone()
    }
}

/// 对端平台状态
#[derive(Debug, Clone)]
pub struct PeerPlatformStatus {
    pub platform: PlatformId,
    pub status: PeerStatus,              // Online | Offline | Degraded
    pub last_heartbeat: Option<DateTime<Utc>>,
    pub online_device_count: u64,
    pub api_version: String,
    pub latency_ms: u64,                 // 心跳往返延迟
}

pub enum PeerStatus {
    Online,
    Offline,
    Degraded,    // 部分可用
}
```

### 3.5 互联互通健康检查 API

```rust
// ========== 三个平台统一暴露的健康检查端点 ==========

// 每个平台必须实现的 REST 端点:
// GET /api/v1/health
// GET /api/v1/health/detailed

#[derive(Debug, Serialize)]
pub struct CrossPlatformHealthResponse {
    pub platform: PlatformId,
    pub instance_id: String,
    pub version: String,
    pub uptime_seconds: u64,
    pub status: HealthStatus,
    pub online_devices: u64,
    pub services: Vec<ServiceHealth>,
    pub api_endpoints: Vec<ApiEndpoint>,  // 对外暴露的所有接口
}

pub struct ServiceHealth {
    pub name: String,          // "device_manager", "data_ingestion", "alert_engine"...
    pub status: HealthStatus,
    pub latency_ms: u64,
}

pub struct ApiEndpoint {
    pub path: String,          // "/api/v1/devices/{id}"
    pub method: String,        // "GET"
    pub protocol: String,      // "REST" | "gRPC"
    pub description: String,
}
```

---

## 四、三层心跳机制

### 4.1 心跳层级总览

```
                    ┌─────────────────────────────────────────────────────┐
                    │                  三层心跳架构                         │
                    ├─────────────────────────────────────────────────────┤
                    │  L1: 设备 ⇄ 平台心跳                                 │
                    │  L2: 平台内服务心跳 (网关 ↔ 引擎)                     │
                    │  L3: 跨平台心跳 (IoT ↔ Video / IoT ↔ Comm)          │
                    └─────────────────────────────────────────────────────┘
```

| 层级 | 名称 | 参与方 | 周期 | 超时阈值 | 触发动作 |
|------|------|--------|------|---------|---------|
| **L1** | 设备心跳 | 终端设备 ↔ 协议网关 | 30s (可配置) | 3 次 = 90s | 状态 → Offline, 触发告警 |
| **L2** | 服务心跳 | 网关 ↔ 流计算 ↔ 存储 | 5s | 3 次 = 15s | 服务降级, 切换备用节点 |
| **L3** | 跨平台心跳 | IoT ↔ Video / IoT ↔ Comm | 10s | 3 次 = 30s | 标记对端平台离线, 告警 |

### 4.2 L1: 设备 ⇄ 平台心跳

```rust
/// ============================================================
/// L1 设备心跳 — 设备终端与本平台网关之间的保活机制
/// ============================================================

/// 设备 → 平台 心跳请求 (设备上报)
#[derive(Debug, Serialize, Deserialize)]
pub struct DeviceHeartbeat {
    pub device_id: String,
    pub timestamp: DateTime<Utc>,
    pub sequence: u64,                    // 序列号 (防重放)
    pub status_flags: u32,               // 状态标志位 (见下方定义)
    pub battery_level: Option<u8>,       // 电量 (0-100), 电池设备必填
    pub rssi: Option<i16>,               // 信号强度 (dBm)
    pub cpu_usage: Option<f32>,          // CPU 使用率
    pub memory_usage: Option<f32>,       // 内存使用率
    pub firmware_version: Option<String>,// 固件版本
    pub metrics_snapshot: Vec<MetricPoint>, // 最近指标快照 (可选)
}

/// 设备心跳状态标志位 (bitmask)
pub mod device_heartbeat_flags {
    pub const NORMAL:           u32 = 0x00;   // 正常
    pub const LOW_BATTERY:      u32 = 0x01;   // 电量不足 (<20%)
    pub const SENSOR_FAULT:     u32 = 0x02;   // 传感器故障
    pub const COMMUNICATION_ERR: u32 = 0x04;  // 通信异常
    pub const MEMORY_FULL:      u32 = 0x08;   // 存储满
    pub const TEMPERATURE_HIGH: u32 = 0x10;   // 温度过高
    pub const FIRMWARE_READY:   u32 = 0x20;   // 固件升级就绪
    pub const NEED_MAINTENANCE: u32 = 0x40;   // 需要维护
}

/// 平台 → 设备 心跳响应 (下行)
#[derive(Debug, Serialize, Deserialize)]
pub struct DeviceHeartbeatAck {
    pub device_id: String,
    pub timestamp: DateTime<Utc>,
    pub server_time: DateTime<Utc>,      // 服务器时间 (设备校时)
    pub ack_sequence: u64,               // 确认的序列号
    pub next_heartbeat_interval: u32,    // 建议的下次心跳间隔(秒)
    pub pending_commands: u32,           // 待执行命令数

    /// 服务器指令 (如设备需要立即执行的动作)
    pub commands: Vec<ServerCommand>,
}

pub enum ServerCommand {
    /// 立即上报当前所有指标
    ReportAllMetrics,
    /// 调整采集间隔
    AdjustCollectionInterval { interval_sec: u32 },
    /// 固件升级通知
    FirmwareUpgrade { version: String, url: String, md5: String },
    /// 重启设备
    Reboot { delay_sec: u32 },
    /// 进入维护模式
    EnterMaintenance { duration_min: u32 },
}

/// L1 心跳处理引擎
pub struct L1HeartbeatEngine {
    /// 心跳超时定时器 (按设备粒度)
    timeout_watchers: Arc<DashMap<String, Instant>>,
    /// 心跳间隔配置 (可在运行时调整)
    interval_config: Arc<RwLock<HashMap<String, u32>>>,
    /// 离线回调
    on_device_offline: Box<dyn Fn(String) + Send + Sync>,
}

impl L1HeartbeatEngine {
    /// 处理设备心跳上报
    pub async fn handle_heartbeat(&self, hb: DeviceHeartbeat) -> Result<DeviceHeartbeatAck> {
        // 1. 更新设备会话最后心跳时间
        self.update_last_heartbeat(&hb.device_id);
        // 2. 更新设备影子
        self.update_device_shadow(&hb).await;
        // 3. 检查状态标志位
        if hb.status_flags != 0 {
            self.process_status_flags(&hb).await;
        }
        // 4. 返回响应
        Ok(DeviceHeartbeatAck {
            device_id: hb.device_id,
            timestamp: Utc::now(),
            server_time: Utc::now(),
            ack_sequence: hb.sequence,
            next_heartbeat_interval: self.get_interval(&hb.device_id),
            pending_commands: self.query_pending(&hb.device_id).await as u32,
            commands: self.drain_commands(&hb.device_id).await,
        })
    }

    /// 心跳超时检测 (后台任务)
    pub async fn detect_timeouts(&self) {
        let mut interval = tokio::time::interval(Duration::from_secs(10));
        loop {
            interval.tick().await;
            let now = Instant::now();
            let mut timed_out = Vec::new();
            // 遍历所有设备会话, 检查是否超时
            for entry in self.timeout_watchers.iter() {
                let device_id = entry.key().clone();
                let last_hb = entry.value();
                let elapsed = now.duration_since(*last_hb);
                let timeout = self.get_timeout(&device_id);
                if elapsed > timeout {
                    timed_out.push(device_id);
                }
            }
            // 批量处理超时设备
            for device_id in timed_out {
                self.timeout_watchers.remove(&device_id);
                (self.on_device_offline)(device_id.clone());
                // 发布设备离线事件到 Kafka
                self.publish_offline_event(&device_id).await;
            }
        }
    }

    /// 获取超时阈值 (支持设备级别定制)
    fn get_timeout(&self, device_id: &str) -> Duration {
        let base = self.interval_config.read()
            .get(device_id).copied().unwrap_or(30);
        Duration::from_secs(base as u64 * 3)  // 默认 3 次
    }
}
```

**TCP 协议层心跳编码**:

```rust
// TCP 长连接心跳包格式 (二进制, Little-Endian)
//
// ┌─────────┬──────────┬──────────┬──────────┬──────────┐
// │ 魔数     │ 包类型   │ 设备ID   │ 时间戳    │ 负载     │
// │ 2 bytes │ 1 byte   │ 16 bytes │ 8 bytes  │ N bytes  │
// │ 0xCAFE  │ 0x01=h/b│ (UUID)   │ (ms UTC) │ (可变)   │
// │         │ 0x02=ack│          │          │          │
// └─────────┴──────────┴──────────┴──────────┴──────────┘
//
// 最小心跳包: 27 bytes

#[repr(C, packed)]
pub struct TcpHeartbeatPacket {
    pub magic: u16,            // 0xCAFE
    pub packet_type: u8,       // 0x01 = Heartbeat, 0x02 = Ack
    pub device_id: [u8; 16],  // UUID 二进制
    pub timestamp_ms: i64,     // Unix 毫秒时间戳
    pub status_flags: u32,     // 设备状态标志
    pub reserved: [u8; 8],    // 保留 (未来扩展)
}
// 总大小: 2 + 1 + 16 + 8 + 4 + 8 = 39 bytes
```

### 4.3 L2: 平台内服务心跳

```rust
/// ============================================================
/// L2 服务心跳 — 平台内部各服务模块之间的健康探测
/// ============================================================

/// 服务注册信息 (启动时注册到 Redis)
#[derive(Debug, Serialize, Deserialize)]
pub struct ServiceRegistration {
    pub service_id: String,          // 服务唯一 ID
    pub service_name: String,        // "gateway-tcp-1", "stream-kafka-2"
    pub service_type: ServiceType,   // Gateway | Stream | Storage | Alert | LLM | Api
    pub instance_id: String,
    pub host: String,
    pub port: u16,
    pub start_time: DateTime<Utc>,
    pub metadata: HashMap<String, String>,
}

/// L2 心跳管理器
pub struct L2HeartbeatManager {
    self_reg: ServiceRegistration,
    redis: RedisPool,
}

impl L2HeartbeatManager {
    /// 注册并开始服务心跳 (每 5 秒)
    pub async fn start(self: Arc<Self>) {
        // 注册到 Redis (带 TTL 15s, 宕机自动过期)
        let key = format!("service:heartbeat:{}", self.self_reg.service_id);
        loop {
            let value = serde_json::to_string(&self.self_reg).unwrap();
            let _: () = redis::cmd("SET")
                .arg(&key).arg(&value)
                .arg("EX").arg(15u64)
                .query_async(&mut *self.redis.get().await?)
                .await?;
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    /// 获取所有在线服务
    pub async fn get_online_services(&self) -> Result<Vec<ServiceRegistration>> {
        let keys: Vec<String> = redis::cmd("KEYS")
            .arg("service:heartbeat:*")
            .query_async(&mut *self.redis.get().await?)?;
        let mut services = Vec::new();
        for key in keys {
            let val: String = redis::cmd("GET")
                .arg(&key)
                .query_async(&mut *self.redis.get().await?)?;
            if let Ok(reg) = serde_json::from_str(&val) {
                services.push(reg);
            }
        }
        Ok(services)
    }
}
```

### 4.4 L3: 跨平台心跳

见 3.4 节 `CrossPlatformHeartbeatManager` — 三大平台之间互相探测存活状态，周期 10 秒，3 次失败标记对端离线。

---

## 五、统一数据字段字典

### 5.1 字段命名规范

| 规范 | 规则 | 示例 |
|------|------|------|
| **命名风格** | snake_case | `device_id`, `firmware_version` |
| **时间字段** | RFC 3339 (ISO 8601) | `2026-05-19T12:00:00Z` |
| **布尔字段** | 前缀 `is_` / `has_` / `enabled` | `is_online`, `video_enabled` |
| **枚举字段** | 后缀 `_type` / `_status` | `device_type`, `connection_status` |
| **ID 字段** | 明确的前缀标识 | `iot-{uuid}`, `video-{uuid}` |
| **数量字段** | 后缀 `_count` | `sensor_count`, `channel_count` |
| **速率字段** | 后缀 `_rate` / `_per_sec` | `data_rate`, `packets_per_sec` |
| **时间间隔** | 后缀 `_interval_sec` / `_timeout_ms` | `heartbeat_interval_sec` |

### 5.2 核心字段定义

#### 5.2.1 IoT 设备基本字段

| 字段 | 类型 | 长度 | 必需 | 说明 |
|------|------|------|------|------|
| `device_id` | VARCHAR | 64 | ✅ | 格式: `iot-{uuid}` |
| `device_type` | ENUM | - | ✅ | Sensor, Vehicle, Drone, Robot, Gateway, EdgeNode |
| `device_subtype` | VARCHAR | 64 | ❌ | 制造商自定义细分类型 |
| `name` | VARCHAR | 255 | ✅ | 设备显示名称 |
| `serial_number` | VARCHAR | 128 | ✅ | 制造商序列号 (唯一) |
| `firmware_version` | VARCHAR | 64 | ❌ | 当前固件版本 |
| `hardware_version` | VARCHAR | 64 | ❌ | 硬件版本 |
| `manufacturer` | VARCHAR | 255 | ❌ | 制造商 |
| `status` | ENUM | - | ✅ | Created, Online, HeartbeatTimeout, Offline, Deactivated |
| `protocol` | ENUM | - | ✅ | TCP, MQTT, CoAP, HTTP2, LoRaWAN, gRPC |
| `protocol_version` | VARCHAR | 16 | ❌ | 协议版本号 (如 MQTT 5.0) |
| `ip_address` | INET | - | ❌ | 设备 IP 地址 |
| `port` | INTEGER | - | ❌ | 设备端口 |
| `location` | JSONB | - | ❌ | GeoJSON: `{"type":"Point","coordinates":[116.4,39.9]}` |
| `tags` | TEXT[] | - | ❌ | 标签数组 `["env-sensor","floor-3"]` |
| `auth_type` | ENUM | - | ✅ | apikey, jwt, mtls, psk |
| `data_retention_days` | INTEGER | - | ❌ | 数据保留天数 (默认 30) |
| `created_at` | TIMESTAMPTZ | - | ✅ | 创建时间 |
| `updated_at` | TIMESTAMPTZ | - | ✅ | 更新时间 |

#### 5.2.2 互联互通公共字段

| 字段 | 类型 | 说明 | 三平台一致 |
|------|------|------|-----------|
| `platform` | ENUM | `iot`, `video`, `comm` | ✅ |
| `device_id` | VARCHAR(64) | 含前缀格式: `iot-xxx` / `video-xxx` / `comm-xxx` | ✅ |
| `cross_platform_id` | VARCHAR(64) | 跨平台统一引用 ID (由 IoT 平台生成) | ✅ |
| `last_heartbeat` | TIMESTAMPTZ | 最后心跳时间 | ✅ |
| `heartbeat_interval_sec` | INTEGER | 心跳间隔(秒) | ✅ |
| `expected_timeout_ms` | INTEGER | 期望超时时间(毫秒) | ✅ |
| `consecutive_failures` | INTEGER | 连续失败次数 | ✅ |
| `status_code` | INTEGER | 状态码 (3 平台统一枚举) | ✅ |
| `api_version` | VARCHAR(8) | 接口版本号 | ✅ |

#### 5.2.3 统一状态码

```rust
/// 跨平台统一状态码 — IoT / Video / Comm 三系统共用
pub enum UnifiedStatusCode {
    // ===== 正常 (0-99) =====
    Ok                  = 0,     // 正常
    Online              = 10,    // 在线
    Idle                = 20,    // 空闲
    Working             = 30,    // 工作中
    Charging            = 40,    // 充电中

    // ===== 警告 (100-199) =====
    LowBattery          = 100,   // 电量不足
    HighTemperature     = 110,   // 温度过高
    HighCpuUsage        = 120,   // CPU 高负载
    MemoryLow           = 130,   // 内存不足
    StorageNearFull     = 140,   // 存储将满
    WeakSignal          = 150,   // 信号弱
    HeartbeatMissed     = 160,   // 心跳丢失 (仍在线, 但超时窗口期)

    // ===== 告警 (200-299) =====
    DeviceOffline       = 200,   // 设备离线
    SensorFault         = 210,   // 传感器故障
    CommunicationLost   = 220,   // 通信丢失
    FirmwareError       = 230,   // 固件异常
    HardwareFault       = 240,   // 硬件故障
    DataAnomaly         = 250,   // 数据异常

    // ===== 维护 (300-399) =====
    UnderMaintenance    = 300,   // 维护中
    FirmwareUpgrading   = 310,   // 固件升级中
    Rebooting           = 320,   // 重启中
    Deactivated         = 330,   // 已注销
}

/// 跨平台心跳响应状态码
pub enum HeartbeatResponseCode {
    HbOk                = 0,     // 心跳正常
    HbAccepted          = 1,     // 心跳已接收, 但有待执行指令
    HbIntervalAdjusted  = 2,     // 心跳间隔已调整 (返回新间隔)
    HbDeviceNotFound    = 1001,  // 设备未注册
    HbAuthFailed        = 1002,  // 认证失败
    HbRateLimited       = 1003,  // 频率限制
}
```

#### 5.2.4 跨平台互通数据字段格式

```json
{
  "cross_platform_device_ref": {
    "platform": "iot",
    "device_id": "iot-a1b2c3d4",
    "device_type": "sensor",
    "name": "温度传感器-3F-A区",
    "status_code": 10,
    "last_heartbeat": "2026-05-19T12:00:00Z",
    "heartbeat_interval_sec": 30,
    "location": {
      "type": "Point",
      "coordinates": [116.397, 39.908]
    },
    "capabilities": ["telemetry", "alarm", "ota"],
    "associated_devices": [
      {
        "platform": "video",
        "device_id": "video-e5f6g7h8",
        "relation": "nearby_camera",
        "description": "距此设备 15 米的摄像头"
      },
      {
        "platform": "comm",
        "device_id": "comm-i9j0k1l2",
        "relation": "maintainer_phone",
        "description": "负责此设备的维护工程师电话"
      }
    ]
  }
}
```

### 5.3 三平台协调的字段一致性

以下字段在 IoT / Video / Comm 三平台中保持**完全一致的定义**：

| 字段路径 | 类型 | 含义 | 一致性要求 |
|---------|------|------|-----------|
| `$.device_id` | string | 设备 ID | 前缀格式统一 |
| `$.status_code` | integer | 状态码 | 统一枚举值 |
| `$.last_heartbeat` | ISO8601 | 最后心跳 | 格式一致 |
| `$.heartbeat_interval_sec` | integer | 心跳间隔 | 含义一致 |
| `$.platform` | string | 所属平台 | 三值固定 |
| `$.timestamp` | ISO8601 | 时间戳 | 格式一致, 统一 UTC |
| `$.severity` | string | 严重级别 | critical/warning/info 一致 |
| `$.location` | GeoJSON | 位置 | GeoJSON 格式一致 |
| `$.api_version` | string | 接口版本 | 语义版本一致 |

---

## 六、工程实现要点

### 6.1 Rust 核心模块入口

```rust
// src/main.rs — 系统启动与模块组装

#[tokio::main]
async fn main() -> Result<()> {
    // 1. 加载配置
    let config = AppConfig::load()?;

    // 2. 初始化可观测性
    init_observability(&config.observability);

    // 3. 初始化存储层
    let store = Arc::new(StorageLayer::new(&config.storage).await?);

    // 4. 初始化跨平台互联互通层
    let interconnect = Arc::new(InterconnectLayer::new(
        &config.interconnect,
        store.clone(),
    ).await?);

    // 5. 启动跨平台心跳
    tokio::spawn({
        let hb = interconnect.heartbeat_manager.clone();
        async move { hb.start().await }
    });

    // 6. 启动协议网关
    let gateway = Arc::new(GatewayLayer::new(
        &config.gateway,
        store.clone(),
        interconnect.clone(),
    ).await?);

    // 7. 启动流计算引擎
    let stream = Arc::new(StreamEngine::new(&config.stream, store.clone()).await?);

    // 8. 启动告警引擎
    let alert = Arc::new(AlertEngine::new(&config.alert, store.clone(), interconnect.clone()).await?);

    // 9. 启动 LLM 推理服务
    let llm = Arc::new(LlmService::new(&config.llm).await?);

    // 10. 启动 API 服务
    let app = create_router(store, gateway, stream, alert, llm, interconnect);
    let listener = tokio::net::TcpListener::bind(&config.server.address).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}
```

### 6.2 错误处理策略

```rust
// src/error/kinds.rs — 统一错误类型

#[derive(Debug, thiserror::Error)]
pub enum PlatformError {
    // ---- 设备相关 ----
    #[error("设备未找到: {0}")]
    DeviceNotFound(String),
    #[error("设备离线: {0}")]
    DeviceOffline(String),
    #[error("设备认证失败: {0}")]
    AuthFailed(String),

    // ---- 连接相关 ----
    #[error("连接已达上限: {current}/{max}")]
    ConnectionLimit { current: usize, max: usize },
    #[error("心跳超时: {0}")]
    HeartbeatTimeout(String),

    // ---- 跨平台互联互通 ----
    #[error("对端平台 {0} 不可达 (心跳丢失)")]
    PeerPlatformUnreachable(String),
    #[error("跨平台 API 调用失败: {0}")]
    CrossPlatformApiFailed(String),
    #[error("跨平台协议不兼容: 本平台 v{local}, 对端 v{peer}")]
    ProtocolIncompatible { local: String, peer: String },

    // ---- 数据相关 ----
    #[error("数据序列化失败: {0}")]
    SerializationFailed(String),
    #[error("存储错误: {0}")]
    StorageError(String),
    #[error("Kafka 错误: {0}")]
    KafkaError(String),

    // ---- 内部错误 ----
    #[error("内部错误: {0}")]
    Internal(String),
}
```

### 6.3 配置结构

```rust
// src/config/settings.rs — 核心配置结构

#[derive(Debug, Deserialize, Clone)]
pub struct AppConfig {
    pub server: ServerConfig,
    pub gateway: GatewayConfig,
    pub protocol: ProtocolConfig,
    pub heartbeat: HeartbeatConfig,
    pub interconnect: InterconnectConfig,  // 互联互通配置
    pub streaming: StreamingConfig,
    pub storage: StorageConfig,
    pub alert: AlertConfig,
    pub llm: LlmConfig,
    pub security: SecurityConfig,
    pub monitoring: MonitoringConfig,
}

#[derive(Debug, Deserialize, Clone)]
pub struct HeartbeatConfig {
    /// L1: 设备心跳间隔 (秒)
    pub l1_device_interval_sec: u32,
    /// L1: 设备心跳超时倍数 (interval × N)
    pub l1_timeout_multiplier: u32,
    /// L1: 心跳超时检测间隔 (秒)
    pub l1_detect_interval_sec: u32,

    /// L2: 服务心跳间隔 (秒)
    pub l2_service_interval_sec: u32,
    /// L2: 服务 TTL (秒, Redis 自动过期)
    pub l2_service_ttl_sec: u32,

    /// L3: 跨平台心跳间隔 (秒)
    pub l3_cross_platform_interval_sec: u32,
    /// L3: 跨平台心跳超时次数
    pub l3_timeout_count: u32,
}

#[derive(Debug, Deserialize, Clone)]
pub struct InterconnectConfig {
    pub enabled: bool,

    /// 融合视频平台 API 基础 URL
    pub video_platform_url: String,
    /// 融合视频平台 API 认证 Token
    pub video_platform_token: String,
    /// 视频平台心跳端点
    pub video_heartbeat_endpoint: String,

    /// 融合通讯平台 API 基础 URL
    pub comm_platform_url: String,
    /// 融合通讯平台 API 认证 Token
    pub comm_platform_token: String,
    /// 通讯平台心跳端点
    pub comm_heartbeat_endpoint: String,

    /// 跨平台事件总线 (Kafka)
    pub event_bus: KafkaConfig,

    /// 统一 API 网关地址
    pub api_gateway_url: String,

    /// 统一认证中心
    pub auth_center_url: String,
    pub auth_client_id: String,
    pub auth_client_secret: String,
}
```

---

## 七、部署方案

### 7.1 最小部署拓扑 (支持 200 万设备)

```
┌─────────────────────────────────────────────────────────────────────┐
│  负载均衡 (HAProxy / LVS × 2)                                        │
│  暴露端口: 8080 (IoT API), 9000 (TCP), 1883 (MQTT), 5683 (CoAP)   │
└────────────────────────────┬────────────────────────────────────────┘
                             │
     ┌───────────────────────┼───────────────────────┐
     │                       │                       │
┌────▼────┐           ┌─────▼─────┐           ┌─────▼─────┐
│ TCP 网关 │           │ MQTT 网关  │           │ HTTP/WS   │
│ × 8 节点 │           │ × 6 节点   │           │ × 4 节点  │
│ (5万/节点)│           │ (7万/节点) │           │ (5万/节点)│
└────┬────┘           └─────┬─────┘           └─────┬─────┘
     │                       │                       │
     └───────────────────────┼───────────────────────┘
                             │
                    ┌────────▼────────┐
                    │   Kafka × 6    │
                    │  (64 分区×3副本)│
                    └────────┬────────┘
                             │
     ┌───────────────────────┼───────────────────────┐
     │                       │                       │
┌────▼────┐           ┌─────▼─────┐           ┌─────▼─────┐
│ 流计算    │           │ 数据存储   │           │ LLM 推理   │
│ × 4 节点 │           │ × 6 节点  │           │ × 2 节点  │
│ Rising-  │           │ PG+Redis  │           │ Qwen3.6  │
│ Wave     │           │ +CH+MinIO │           │ DeepSeek │
└─────────┘           └───────────┘           └──────────┘

跨平台互联互通:
┌─────────────┐          ┌─────────────┐          ┌─────────────┐
│ 统一 API 网关│ ←─L3──▶ │ 统一事件总线 │ ←─L3──▶ │ 统一认证中心 │
│ (Kong × 2)  │   心跳   │ (共享Kafka) │   心跳   │ (Keycloak×2)│
└─────────────┘          └─────────────┘          └─────────────┘
```

### 7.2 弹性伸缩策略

| 组件 | 伸缩策略 | 触发条件 | 冷启动时间 |
|------|---------|---------|-----------|
| 协议网关 | 基于连接数 HPA | CPU > 70% 或 连接数 > 80% 容量 | <30s |
| Kafka | 基于吞吐量扩分区 | 吞吐 > 200MB/s | 手动规划 |
| 流计算 | 基于延迟 HPA | 处理延迟 > 500ms | <60s |
| 存储 | 基于磁盘 HPA | 磁盘 > 75% | 自动扩容 |
| LLM 推理 | 基于请求队列 HPA | 排队数 > 100 | <120s (需加载模型) |

---

*文档版本: v2.2 | 最后更新: 2026-05-19 | 定位: 智慧城市三大基座之一 — 融合物联网系统*
