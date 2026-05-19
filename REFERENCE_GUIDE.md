# CarpIOT — 开源物联网框架参考与借鉴指南

> **目的**: 为 CarpIOT 团队找到可借鉴起步的大型开源物联网框架，避免从零造轮子  
> **原则**: 优先 Rust → C++ → Java，关注百万级并发架构、协议网关、互联互通设计

---

## 一、第一梯队：Rust 生态（⭐⭐⭐⭐⭐ 最推荐）

### 1.1 rust-iot-platform (IoT Ecology)

| 项目 | 信息 |
|------|------|
| **仓库** | https://github.com/iot-ecology/rust-iot-platform |
| **语言** | Rust (2024 edition) |
| **授权** | MIT |
| **规模** | 高性能 10 万+ 级，社区活跃, 2025 年热门项目 |

**可借鉴内容**:

```
src/
├── api/              # RESTful API 路由设计 (Axum)
├── communication/    # 多协议通信层 (MQTT/WS/TCP/CoAP)
├── management/       # 设备管理模块
├── monitoring/       # 性能监测 (Prometheus 指标)
├── models/           # 数据模型
├── data/             # 数据处理管道
├── security/         # 认证授权 (JWT/API Key)
├── utils/            # 工具函数
└── main.rs           # 主入口
```

**与 CarpIOT 架构相似度**: ~70%  
**借鉴价值**: 高。模块划分、协议网关模式、数据模型设计与 CarpIOT 第一阶段非常契合，可直接 fork 改造或在模块结构上参考。

### 1.2 RisingWave (流计算引擎)

| 项目 | 信息 |
|------|------|
| **仓库** | https://github.com/risingwavelabs/risingwave |
| **语言** | Rust |
| **授权** | Apache 2.0 |
| **规模** | 生产级流数据库，CarpIOT 已规划使用 |

**可借鉴内容**:
- Rust 实现的流计算引擎，可作为 IoT 实时聚合的底层
- 物化视图（Materialized View）模式可直接用于设备健康评分、实时统计
- SQL 驱动的流处理范式，降低团队使用门槛
- PostgreSQL 线协议兼容，与 CarpIOT 的数据层天然对接

### 1.3 DataFusion / Arrow (数据处理基础库)

| 项目 | 信息 |
|------|------|
| **仓库** | https://github.com/apache/datafusion |
| **语言** | Rust |
| **用途** | 嵌入式查询引擎 + 列式数据格式 |

**可借鉴内容**:
- 时序数据的列式存储与查询优化
- SQL 解析器与执行计划优化器（可复用于 IoT 数据查询 API）
- 已作为 CarpIOT Cargo.toml 依赖引入

---

## 二、第二梯队：C++ 生态（⭐⭐⭐⭐ 参考借鉴）

### 2.1 EMQX (Erlang) — 百万级 MQTT Broker

| 项目 | 信息 |
|------|------|
| **仓库** | https://github.com/emqx/emqx |
| **语言** | Erlang/OTP (核心), C++ (插件/Native) |
| **授权** | Apache 2.0 (开源版) |
| **规模** | 单集群 1 亿 + MQTT 连接，全球最成熟的 IoT 消息中间件 |

**可借鉴内容**:

| 特性 | CarpIOT 对应章节 | 借鉴方式 |
|------|-----------------|---------|
| **连接管理器** — 百万级会话路由、一致性哈希 | 3.1.1 Connection Manager | 学习其 session 分片 + 路由表设计模式 |
| **MQTT 协议实现** — 完整 QOS 0/1/2、遗嘱、保留消息 | 3.1 gateway/mqtt | 可复用其协议解析逻辑或直接集成 |
| **规则引擎** — SQL 驱动的数据转发，消息桥接 | 3.2 数据处理层 | 借鉴其事件过滤 + 动作链架构 |
| **集群发现** — 基于 Ekka 的自动集群 | 部署架构 | 学习 Erlang/OTP 的分布式设计理念 |
| **认证链** — 多级认证 (JWT/HTTP/MySQL/LDAP) | 3.10 安全架构 | 参考其插件化的认证链模式 |
| **多协议网关** — MQTT/CoAP/HTTP/LwM2M 统一网关 | 2️⃣ 协议网关层 | 协议适配器架构可直接参考 |

**EMQX 连接管理器架构参考**（Erlang 伪码，可翻译为 Rust）：

```
%% EMQX 的 Channel 设计（等价于 CarpIOT 的 DeviceSession）
%% → 可翻译为 Rust 的 Actor + Channel 模式

-module(emqx_channel).
-record(channel, {
    conn           :: pid(),       %% 连接进程
    client_id      :: binary(),    %% 客户端 ID
    session        :: pid(),       %% 会话进程
    keepalive      :: timer(),     %% 心跳定时器
    will_msg       :: message(),   %% 遗嘱消息
    stats          :: #stats{},    %% 连接统计
}).

%% 连接路由表 (emqx_router)
%% → 等价于 DashMap<String, DeviceSession>
%% 使用一致性哈希分布到多个路由表分片
```

### 2.2 NanoMQ (C) — 边缘 MQTT Broker

| 项目 | 信息 |
|------|------|
| **仓库** | https://github.com/emqx/nanomq |
| **语言** | C (核心), C++ (扩展) |
| **授权** | Apache 2.0 (开源版) |
| **规模** | 物联网边缘场景，与 CarpIOT 的 C++ 高性能内核定位一致 |

**可借鉴内容**:
- C 语言实现的零拷贝 MQTT 协议解析器
- 嵌入式 Actor 架构（可复用到 Rust 的 Actor 模式）
- mmap 共享内存数据传递（CarpIOT cpp-kernel 的 DeviceRingBuffer 可直接参考 NanoMQ 的 DDS 桥实现）
- WebHook 插件机制（可借鉴其事件回调架构用于跨平台联动）

### 2.3 SRS (Simple Realtime Server) — 视频流媒体

| 项目 | 信息 |
|------|------|
| **仓库** | https://github.com/ossrs/srs |
| **语言** | C++ |
| **授权** | MIT |
| **规模** | 生产级 10 万+ 并发流媒体服务器 |

**可借鉴内容**:
- RTMP/HLS/WebRTC/SRT 多协议转换架构（CarpIOT 视频融合层的转码服务可参考）
- 回调事件系统（HTTP Callback → 可用于 IoT 触发视频联动）
- HTTP API 管理接口设计风格

---

## 三、第三梯队：Java 生态（⭐⭐⭐ 功能全面，架构参考）

### 3.1 ThingLinks（⭐⭐⭐⭐⭐ Java 中最推荐）

| 项目 | 信息 |
|------|------|
| **仓库** | https://github.com/mqttsnet/thinglinks |
| **语言** | Java (Spring Boot + Netty) |
| **授权** | Apache 2.0 |
| **规模** | 单机百万连接 (Netty 通信层)，功能最完整的开源 IoT 平台之一 |

**可借鉴内容**:

| 特性 | 说明 | 对 CarpIOT 的价值 |
|------|------|------------------|
| **多协议适配层** | MQTT/HTTP/CoAP/TCP/Modbus 统一网关 → 事件总线 → 规则引擎 | 三层架构（适配器层 → 消息管道层 → 业务处理层）可直接作为 CarpIOT Phase 2 微服务化参考 |
| **规则引擎** | 基于 Drools + 可视化编排，数据过滤/转换/动作链 | CarpIOT 的融合联动引擎可参考其 事件 → 条件 → 动作 链式处理模型 |
| **设备影子** | 期望状态 ↔ 上报状态分离 | CarpIOT 设备影子模块的完整参考实现 |
| **产品/设备/租户模型** | 三层设备管理模型 | 可借鉴其属性/服务/事件的物模型定义 |
| **OTA 升级** | 完整固件升级流程 | 可直接翻译为 Rust 实现 |
| **可视化大屏** | Grafana + 自研仪表盘 | 可对接 CarpIOT Prometheus 指标 |

**ThingLinks 架构与 CarpIOT 对比**:

```
ThingLinks 架构                          CarpIOT 架构
┌───────────────────┐                   ┌───────────────────┐
│ 协议接入层 (Netty) │                   │ 协议网关层 (Tokio) │
│ MQTT/CoAP/TCP    │                   │ MQTT/TCP/CoAP    │
└────────┬──────────┘                   └────────┬──────────┘
         ▼                                       ▼
┌───────────────────┐                   ┌───────────────────┐
│ 消息管道 (Kafka)   │                   │ 消息总线 (Kafka)  │
└────────┬──────────┘                   └────────┬──────────┘
         ▼                                       ▼
┌───────────────────┐                   ┌───────────────────┐
│ 规则引擎           │                   │ 流计算 + 联动引擎  │
│ 数据 → 条件 → 动作 │                   │ Kafka → RisingWave│
└────────┬──────────┘                   └────────┬──────────┘
         ▼                                       ▼
┌───────────────────┐                   ┌───────────────────┐
│ 业务服务           │                   │ 设备/告警/LLM     │
│ 设备/OAuth/告警    │                   │ 互联互通 API      │
└───────────────────┘                   └───────────────────┘
```

### 3.2 Eclipse Kapua

| 项目 | 信息 |
|------|------|
| **仓库** | https://github.com/eclipse-kapua/kapua |
| **语言** | Java (OSGi + JAX-RS) |
| **授权** | EPL 2.0 |
| **规模** | 企业级多租户 IoT 平台 |

**可借鉴内容**:
- **多租户架构**: 完整的账户/子账户/设备组隔离模型
- **设备注册表**: 设备属性/配置/证书的完整生命周期管理
- **规则引擎 + 告警**: 事件订阅/告警触发/通知链
- **REST API 设计**: 标准化的 IoT REST API 风格

### 3.3 Eclipse Ditto — 数字孪生

| 项目 | 信息 |
|------|------|
| **仓库** | https://github.com/eclipse-ditto/ditto |
| **语言** | Java (Akka + MongoDB) |
| **授权** | EPL 2.0 |
| **规模** | 数字孪生框架 |

**可借鉴价值**:
- **设备影子标准模型**: Ditto 的 Thing/Feature/Attributes 模型是 IoT 设备影子的工业标准参考
- **策略引擎**: 设备级细粒度ACL策略 → CarpIOT RBAC 参考
- **连接器模式**: 与第三方系统对接的规范化接口 → CarpIOT 互联互通 Video/Comm Adapter 可参考此模式
- **搜索/查询**: Thing 搜索 API 的设计

---

## 四、其他值得关注的组件级项目

| 项目 | 语言 | 功能 | 对 CarpIOT 的价值 |
|------|------|------|------------------|
| **MQTT-rs** | Rust | MQTT 客户端库 | 可替代或补充 MQTT 协议栈实现 |
| **rumqttc** | Rust | MQTT 客户端 | 已在 CarpIOT 第一阶段使用 |
| **tokio-tungstenite** | Rust | WebSocket | 实时推送通道 |
| **gstreamer-rs** | Rust | 视频处理绑定 | 已在架构设计中 |
| **ZLMediaKit** | C++ | 视频流媒体服务器 | 替代 SRS 的轻量选择 |
| **FreeSWITCH** | C | SIP 通话服务器 | 已在配置中规划为通讯后端 |
| **ejabberd** | Erlang | XMPP IM 服务器 | 已在配置中规划为 IM 后端 |

---

## 五、借鉴策略建议

### 5.1 分阶段借鉴路线

```
Phase 1 (M1-M2)      Phase 2 (M3-M6)           Phase 3 (M7-M12)
┌─────────────────┐  ┌──────────────────────┐  ┌────────────────────────┐
│ 直接继承:        │  │ 架构升级参考:         │  │ 分布式参考:             │
│ • rust-iot-     │  │ • ThingLinks 三层    │  │ • EMQX 集群发现机制   │
│   platform 模块  │  │   架构 (适配器层→     │  │ • Apache Kafka 分区   │
│   结构           │  │   管道层→业务层)     │  │   重平衡策略           │
│ • RisingWave     │  │ • EMQX 认证链       │  │ • RisingWave 弹性伸缩  │
│   流计算         │  │ • Eclipse Ditto     │  │ • SRS 多区域部署方案  │
│ • DataFusion     │  │   数字孪生模型      │  │                       │
│   查询引擎       │  │ • Kapua 多租户      │  │                       │
└─────────────────┘  │ • SRS 视频转码管道  │  └────────────────────────┘
                      └──────────────────────┘
```

### 5.2 具体借鉴动作

| 动作 | 时间 | 负责人 | 预期产出 |
|------|------|--------|---------|
| Fork rust-iot-platform 仓库分析源码 | M1W1 | IoT 后端全员 | 模块结构对比报告 |
| 部署 EMQX 单机 10 万连接压力测试 | M1W2 | IoT 通信组 | 连接管理器性能基准数据 |
| 部署 ThingLinks 体验功能完整性 | M1W2 | IoT 架构师 | 功能对比清单与借鉴建议 |
| 阅读 EMQX Channel/Route 源码 | M1W3 | IoT 通信组 | ConnectionManager 设计改进方案 |
| 分析 Eclipse Ditto Thing 模型 | M2W1 | IoT + Video | 统一设备标识模型优化 |
| 部署 SRS 视频流媒体 + 回调测试 | M2W2 | Video 团队 | 视频联动接口原型 |
| ThingLinks 规则引擎架构评审 | M3W1 | 三团队架构师 | 融合联动引擎设计参考 |
| Kapua 多租户模型分析 | M4W1 | IoT 团队 | Phase 2 多租户设计 |

### 5.3 不宜直接复用的部分

| 项目/模块 | 不宜复用的原因 | CarpIOT 替代方案 |
|----------|--------------|-----------------|
| ThingLinks 规则引擎 (Drools) | Java 栈，与 Rust 技术栈不兼容 | 自研 Rust 规则引擎 + RisingWave SQL |
| EMQX 集群发现 (Erlang OTP) | Erlang/OTP 分布式模型与 Rust 不同 | 用 etcd/Consul 做服务发现 |
| Kapua 整个平台 | Java OSGi 太重，架构理念过时 | 只借鉴多租户设计模式 |
| Ditto 消息层 (Akka) | Akka Actor 模型 | Rust 的 tokio Actor 模式 |

---

## 六、总结推荐

| 优先级 | 项目 | 语言 | 推荐理由 | 借鉴级别 |
|--------|------|------|---------|---------|
| **1** | rust-iot-platform | Rust | 与 CarpIOT 技术栈、模块划分高度一致，可直接 fork 起步 | ⭐⭐⭐⭐⭐ |
| **2** | ThingLinks | Java | 功能最完整的开源 IoT 平台（规则引擎/设备影子/OTA），架构设计可供 Rust 翻译实现 | ⭐⭐⭐⭐⭐ |
| **3** | EMQX | Erlang/C++ | 百万级连接管理器、认证链、集群发现的工业级参考 | ⭐⭐⭐⭐ |
| **4** | Eclipse Ditto | Java | 数字孪生的标准模型设计（Thing/Feature/Attributes） | ⭐⭐⭐⭐ |
| **5** | RisingWave | Rust | 流数据库，已在架构规划中，可直接集成 | ⭐⭐⭐⭐⭐ |

---

*文档版本: v2.2 | 最后更新: 2026-05-19*
