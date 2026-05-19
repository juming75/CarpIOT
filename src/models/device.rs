// 设备模型模块

use sqlx::FromRow;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use chrono::DateTime;
use sqlx::postgres::PgRow;

#[derive(Debug, Serialize, Deserialize, FromRow)]
pub struct Device {
    pub id: Uuid,
    pub name: String,
    pub device_type: String,
    pub serial_number: String,
    pub ip_address: Option<String>,
    pub mac_address: Option<String>,
    pub firmware_version: String,
    pub status: String,
    pub description: Option<String>,
    pub created_at: DateTime<chrono::Utc>,
    pub updated_at: DateTime<chrono::Utc>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DeviceCreate {
    pub name: String,
    pub device_type: String,
    pub serial_number: String,
    pub ip_address: Option<String>,
    pub mac_address: Option<String>,
    pub firmware_version: String,
    pub description: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DeviceUpdate {
    pub name: Option<String>,
    pub device_type: Option<String>,
    pub ip_address: Option<String>,
    pub mac_address: Option<String>,
    pub firmware_version: Option<String>,
    pub status: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DeviceStats {
    pub device_id: Uuid,
    pub device_type: String,
    pub online_time: u64,
    pub data_transferred: u64,
    pub alerts_count: u64,
    pub errors_count: u64,
    pub last_seen: DateTime<chrono::Utc>,
}
