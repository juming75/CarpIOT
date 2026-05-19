// API 路由模块

use axum::{Router, routing::{get, post, put, delete}, Json, extract::Path, Extension};
use sqlx::PgPool;
use std::sync::Arc;
use tracing::info;
use uuid::Uuid;

use crate::{
    communication::mqtt::MqttClient,
    monitoring::{MonitoringSystem, DeviceMetrics, Alert},
    management::ManagementSystem,
    models::device::{Device, DeviceCreate},
};

pub fn create_router(
    db_pool: PgPool,
    mqtt_client: Arc<MqttClient>,
    monitoring_system: Arc<tokio::sync::Mutex<MonitoringSystem>>,
    management_system: ManagementSystem,
) -> Router {
    Router::new()
        // 健康检查
        .route("/health", get(health_check))
        
        // 设备管理
        .route("/devices", get(get_devices).post(create_device))
        .route("/devices/:id", get(get_device).put(update_device).delete(delete_device))
        
        // 设备状态
        .route("/devices/:id/status", get(get_device_status))
        
        // 设备指标
        .route("/devices/:id/metrics", get(get_device_metrics))
        .route("/metrics", post(update_metrics))
        
        // 告警管理
        .route("/alerts", get(get_alerts))
        .route("/alerts/:id/resolve", put(resolve_alert))
        
        // 系统统计
        .route("/stats", get(get_stats))
        
        // 注入依赖
        .layer(Extension(db_pool))
        .layer(Extension(mqtt_client))
        .layer(Extension(monitoring_system))
        .layer(Extension(management_system))
}

// 健康检查
async fn health_check() -> &'static str {
    "✅ 融合物联网平台健康运行"
}

// 获取所有设备
async fn get_devices(
    Extension(db_pool): Extension<PgPool>,
) -> Json<Vec<Device>> {
    let devices = sqlx::query_as!(Device, "SELECT * FROM devices")
        .fetch_all(&db_pool)
        .await
        .expect("Failed to fetch devices");
    Json(devices)
}

// 创建设备
async fn create_device(
    Extension(db_pool): Extension<PgPool>,
    Json(device_create): Json<DeviceCreate>,
) -> Json<Device> {
    let device = sqlx::query_as!(Device,
        r#"INSERT INTO devices (name, device_type, serial_number, ip_address, mac_address, firmware_version, description)
           VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING *"#,
        device_create.name,
        device_create.device_type,
        device_create.serial_number,
        device_create.ip_address,
        device_create.mac_address,
        device_create.firmware_version,
        device_create.description
    )
    .fetch_one(&db_pool)
    .await
    .expect("Failed to create device");
    Json(device)
}

// 获取单个设备
async fn get_device(
    Extension(db_pool): Extension<PgPool>,
    Path(id): Path<Uuid>,
) -> Json<Device> {
    let device = sqlx::query_as!(Device, "SELECT * FROM devices WHERE id = $1", id)
        .fetch_one(&db_pool)
        .await
        .expect("Failed to fetch device");
    Json(device)
}

// 更新设备
async fn update_device(
    Extension(db_pool): Extension<PgPool>,
    Path(id): Path<Uuid>,
    Json(device_update): Json<DeviceCreate>,
) -> Json<Device> {
    let device = sqlx::query_as!(Device,
        r#"UPDATE devices
           SET name = $1, device_type = $2, serial_number = $3, ip_address = $4, mac_address = $5, firmware_version = $6, description = $7
           WHERE id = $8
           RETURNING *"#,
        device_update.name,
        device_update.device_type,
        device_update.serial_number,
        device_update.ip_address,
        device_update.mac_address,
        device_update.firmware_version,
        device_update.description,
        id
    )
    .fetch_one(&db_pool)
    .await
    .expect("Failed to update device");
    Json(device)
}

// 删除设备
async fn delete_device(
    Extension(db_pool): Extension<PgPool>,
    Path(id): Path<Uuid>,
) -> &'static str {
    sqlx::query!("DELETE FROM devices WHERE id = $1", id)
        .execute(&db_pool)
        .await
        .expect("Failed to delete device");
    "✅ 设备删除成功"
}

// 获取设备状态
async fn get_device_status(
    Extension(monitoring_system): Extension<Arc<tokio::sync::Mutex<MonitoringSystem>>>,
    Path(id): Path<String>,
) -> Json<Option<crate::monitoring::DeviceStatus>> {
    let status = monitoring_system
        .lock()
        .await
        .get_device_status(&id)
        .await;
    Json(status)
}

// 获取设备指标
async fn get_device_metrics(
    Extension(monitoring_system): Extension<Arc<tokio::sync::Mutex<MonitoringSystem>>>,
    Path(id): Path<String>,
) -> Json<Vec<DeviceMetrics>> {
    let metrics = monitoring_system
        .lock()
        .await
        .get_device_metrics(&id, 100)
        .await;
    Json(metrics)
}

// 更新设备指标
async fn update_metrics(
    Extension(monitoring_system): Extension<Arc<tokio::sync::Mutex<MonitoringSystem>>>,
    Json(metrics): Json<DeviceMetrics>,
) -> &'static str {
    monitoring_system
        .lock()
        .await
        .update_device_metrics(metrics)
        .await;
    "✅ 指标更新成功"
}

// 获取告警
async fn get_alerts(
    Extension(monitoring_system): Extension<Arc<tokio::sync::Mutex<MonitoringSystem>>>,
    extract::Query(params): extract::Query<AlertQuery>,
) -> Json<Vec<Alert>> {
    let alerts = monitoring_system
        .lock()
        .await
        .get_alerts(params.resolved)
        .await;
    Json(alerts)
}

// 解决告警
async fn resolve_alert(
    Extension(monitoring_system): Extension<Arc<tokio::sync::Mutex<MonitoringSystem>>>,
    Path(id): Path<Uuid>,
) -> &'static str {
    let success = monitoring_system
        .lock()
        .await
        .resolve_alert(&id)
        .await;
    if success {
        "✅ 告警已解决"
    } else {
        "❌ 告警不存在"
    }
}

// 获取系统统计
async fn get_stats(
    Extension(monitoring_system): Extension<Arc<tokio::sync::Mutex<MonitoringSystem>>>,
) -> Json<SystemStats> {
    let devices = monitoring_system
        .lock()
        .await
        .get_all_devices()
        .await;
    let alerts = monitoring_system
        .lock()
        .await
        .get_alerts(None)
        .await;
    
    let online_devices = devices.iter().filter(|d| d.status == "online").count();
    let total_alerts = alerts.len();
    let unresolved_alerts = alerts.iter().filter(|a| !a.resolved).count();
    
    Json(SystemStats {
        total_devices: devices.len(),
        online_devices,
        total_alerts,
        unresolved_alerts,
        device_types: devices
            .iter()
            .fold(std::collections::HashMap::new(), |mut map, device| {
                *map.entry(device.device_type.clone()).or_insert(0) += 1;
                map
            }),
    })
}

// 查询参数
#[derive(Debug, serde::Deserialize)]
struct AlertQuery {
    resolved: Option<bool>,
}

// 系统统计
#[derive(Debug, serde::Serialize)]
struct SystemStats {
    total_devices: usize,
    online_devices: usize,
    total_alerts: usize,
    unresolved_alerts: usize,
    device_types: std::collections::HashMap<String, usize>,
}
