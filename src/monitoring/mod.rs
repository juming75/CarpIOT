// 监控系统模块

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{info, warn};
use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize)]
pub struct DeviceMetrics {
    pub device_id: String,
    pub device_type: String,
    pub timestamp: DateTime<Utc>,
    pub cpu_usage: f64,
    pub memory_usage: f64,
    pub battery_level: f64,
    pub temperature: f64,
    pub humidity: Option<f64>,
    pub signal_strength: i32,
    pub data_rate: f64,
    pub latency: f64,
    pub packet_loss: f64,
    pub custom_metrics: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DeviceStatus {
    pub device_id: String,
    pub status: String,
    pub last_heartbeat: DateTime<Utc>,
    pub uptime: u64,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Alert {
    pub id: Uuid,
    pub device_id: String,
    pub device_type: String,
    pub severity: String,
    pub message: String,
    pub timestamp: DateTime<Utc>,
    pub resolved: bool,
    pub resolved_at: Option<DateTime<Utc>>,
}

pub struct MonitoringSystem {
    devices: Mutex<HashMap<String, DeviceStatus>>,
    metrics_history: Mutex<HashMap<String, Vec<DeviceMetrics>>>,
    alerts: Mutex<Vec<Alert>>,
    max_metrics_history: usize,
}

impl MonitoringSystem {
    pub fn new() -> Self {
        Self {
            devices: Mutex::new(HashMap::new()),
            metrics_history: Mutex::new(HashMap::new()),
            alerts: Mutex::new(Vec::new()),
            max_metrics_history: 1000, // 每个设备最多保存1000条历史数据
        }
    }

    pub async fn update_device_metrics(&self, metrics: DeviceMetrics) {
        // 更新设备状态
        let mut devices = self.devices.lock().await;
        let device_status = devices.entry(metrics.device_id.clone()).or_insert(DeviceStatus {
            device_id: metrics.device_id.clone(),
            status: "online".to_string(),
            last_heartbeat: Utc::now(),
            uptime: 0,
            errors: Vec::new(),
            warnings: Vec::new(),
        });
        device_status.last_heartbeat = metrics.timestamp;

        // 检查是否需要触发告警
        self.check_alerts(&metrics).await;

        // 更新历史数据
        let mut metrics_history = self.metrics_history.lock().await;
        let device_history = metrics_history.entry(metrics.device_id.clone()).or_insert(Vec::new());
        device_history.push(metrics.clone());

        // 限制历史数据长度
        if device_history.len() > self.max_metrics_history {
            device_history.drain(0..device_history.len() - self.max_metrics_history);
        }

        info!("📊 更新设备指标: {} - CPU: {:.1}% 内存: {:.1}% 温度: {:.1}°C",
            metrics.device_id,
            metrics.cpu_usage,
            metrics.memory_usage,
            metrics.temperature
        );
    }

    async fn check_alerts(&self, metrics: &DeviceMetrics) {
        let mut alerts = self.alerts.lock().await;

        // 检查 CPU 使用率告警
        if metrics.cpu_usage > 90.0 {
            let alert = Alert {
                id: Uuid::new_v4(),
                device_id: metrics.device_id.clone(),
                device_type: metrics.device_type.clone(),
                severity: "critical".to_string(),
                message: format!("CPU 使用率过高: {:.1}%", metrics.cpu_usage),
                timestamp: metrics.timestamp,
                resolved: false,
                resolved_at: None,
            };
            alerts.push(alert);
            warn!("🚨 告警: {}", alert.message);
        }

        // 检查温度告警
        if metrics.temperature > 85.0 {
            let alert = Alert {
                id: Uuid::new_v4(),
                device_id: metrics.device_id.clone(),
                device_type: metrics.device_type.clone(),
                severity: "warning".to_string(),
                message: format!("设备温度过高: {:.1}°C", metrics.temperature),
                timestamp: metrics.timestamp,
                resolved: false,
                resolved_at: None,
            };
            alerts.push(alert);
            warn!("⚠️  告警: {}", alert.message);
        }

        // 检查电池电量告警
        if metrics.battery_level < 10.0 {
            let alert = Alert {
                id: Uuid::new_v4(),
                device_id: metrics.device_id.clone(),
                device_type: metrics.device_type.clone(),
                severity: "warning".to_string(),
                message: format!("电池电量低: {:.1}%", metrics.battery_level),
                timestamp: metrics.timestamp,
                resolved: false,
                resolved_at: None,
            };
            alerts.push(alert);
            warn!("⚠️  告警: {}", alert.message);
        }
    }

    pub async fn get_device_status(&self, device_id: &str) -> Option<DeviceStatus> {
        let devices = self.devices.lock().await;
        devices.get(device_id).cloned()
    }

    pub async fn get_all_devices(&self) -> Vec<DeviceStatus> {
        let devices = self.devices.lock().await;
        devices.values().cloned().collect()
    }

    pub async fn get_device_metrics(&self, device_id: &str, limit: usize) -> Vec<DeviceMetrics> {
        let metrics_history = self.metrics_history.lock().await;
        metrics_history
            .get(device_id)
            .map(|history| {
                let start = if history.len() > limit {
                    history.len() - limit
                } else {
                    0
                };
                history[start..].to_vec()
            })
            .unwrap_or_default()
    }

    pub async fn get_alerts(&self, resolved: Option<bool>) -> Vec<Alert> {
        let alerts = self.alerts.lock().await;
        match resolved {
            Some(resolved_flag) => {
                alerts
                    .iter()
                    .filter(|alert| alert.resolved == resolved_flag)
                    .cloned()
                    .collect()
            }
            None => alerts.clone(),
        }
    }

    pub async fn resolve_alert(&self, alert_id: &Uuid) -> bool {
        let mut alerts = self.alerts.lock().await;
        if let Some(alert) = alerts.iter_mut().find(|a| a.id == *alert_id) {
            alert.resolved = true;
            alert.resolved_at = Some(Utc::now());
            info!("✅ 告警已解决: {}", alert_id);
            true
        } else {
            false
        }
    }
}
