// 管理系统模块

use sqlx::PgPool;
use std::sync::Arc;
use tracing::{info, warn};
use uuid::Uuid;

use crate::monitoring::MonitoringSystem;

pub struct ManagementSystem {
    db_pool: PgPool,
    monitoring_system: Arc<tokio::sync::Mutex<MonitoringSystem>>,
}

impl ManagementSystem {
    pub fn new(
        db_pool: PgPool,
        monitoring_system: Arc<tokio::sync::Mutex<MonitoringSystem>>,
    ) -> Self {
        Self {
            db_pool,
            monitoring_system,
        }
    }

    // 初始化数据库表
    pub async fn init_database(&self) -> Result<(), sqlx::Error> {
        info!("📊 初始化数据库表...");

        // 创建设备表
        sqlx::query!(r#"
            CREATE TABLE IF NOT EXISTS devices (
                id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                name VARCHAR(255) NOT NULL,
                device_type VARCHAR(100) NOT NULL,
                serial_number VARCHAR(100) UNIQUE NOT NULL,
                ip_address INET,
                mac_address VARCHAR(50),
                firmware_version VARCHAR(50) NOT NULL,
                status VARCHAR(20) DEFAULT 'offline',
                description TEXT,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
            )
        "#)
        .execute(&self.db_pool)
        .await?;

        // 创建设备指标表
        sqlx::query!(r#"
            CREATE TABLE IF NOT EXISTS device_metrics (
                id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                device_id UUID NOT NULL REFERENCES devices(id),
                timestamp TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
                cpu_usage FLOAT NOT NULL,
                memory_usage FLOAT NOT NULL,
                battery_level FLOAT NOT NULL,
                temperature FLOAT NOT NULL,
                humidity FLOAT,
                signal_strength INTEGER NOT NULL,
                data_rate FLOAT NOT NULL,
                latency FLOAT NOT NULL,
                packet_loss FLOAT NOT NULL,
                custom_metrics JSONB DEFAULT '{}',
                FOREIGN KEY (device_id) REFERENCES devices(id) ON DELETE CASCADE
            )
        "#)
        .execute(&self.db_pool)
        .await?;

        // 创建告警表
        sqlx::query!(r#"
            CREATE TABLE IF NOT EXISTS alerts (
                id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                device_id UUID NOT NULL REFERENCES devices(id),
                device_type VARCHAR(100) NOT NULL,
                severity VARCHAR(20) NOT NULL,
                message TEXT NOT NULL,
                timestamp TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
                resolved BOOLEAN DEFAULT FALSE,
                resolved_at TIMESTAMP WITH TIME ZONE,
                FOREIGN KEY (device_id) REFERENCES devices(id) ON DELETE CASCADE
            )
        "#)
        .execute(&self.db_pool)
        .await?;

        // 创建用户表
        sqlx::query!(r#"
            CREATE TABLE IF NOT EXISTS users (
                id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                username VARCHAR(50) UNIQUE NOT NULL,
                email VARCHAR(100) UNIQUE NOT NULL,
                password_hash VARCHAR(255) NOT NULL,
                role VARCHAR(20) DEFAULT 'user',
                created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
            )
        "#)
        .execute(&self.db_pool)
        .await?;

        info!("✅ 数据库表初始化完成");
        Ok(())
    }

    // 设备管理
    pub async fn register_device(&self, device_data: &crate::models::device::DeviceCreate) -> Result<uuid::Uuid, sqlx::Error> {
        // 创建设备记录
        let device = sqlx::query_scalar!(r#"
            INSERT INTO devices (
                name, device_type, serial_number, ip_address, mac_address, firmware_version, description
            ) VALUES ($1, $2, $3, $4, $5, $6, $7)
            RETURNING id
        "#, device_data.name, device_data.device_type, device_data.serial_number, device_data.ip_address, device_data.mac_address, device_data.firmware_version, device_data.description)
        .fetch_one(&self.db_pool)
        .await?;

        info!("✅ 设备注册成功: {}", device);
        Ok(device)
    }

    // 获取所有设备
    pub async fn get_all_devices(&self) -> Result<Vec<crate::models::device::Device>, sqlx::Error> {
        let devices = sqlx::query_as!(crate::models::device::Device, "SELECT * FROM devices")
            .fetch_all(&self.db_pool)
            .await?;
        Ok(devices)
    }

    // 获取单个设备
    pub async fn get_device(&self, device_id: uuid::Uuid) -> Result<crate::models::device::Device, sqlx::Error> {
        let device = sqlx::query_as!(crate::models::device::Device, "SELECT * FROM devices WHERE id = $1", device_id)
            .fetch_one(&self.db_pool)
            .await?;
        Ok(device)
    }

    // 更新设备信息
    pub async fn update_device(&self, device_id: uuid::Uuid, update: &crate::models::device::DeviceUpdate) -> Result<(), sqlx::Error> {
        sqlx::query!(r#"
            UPDATE devices
            SET 
                name = COALESCE($1, name),
                device_type = COALESCE($2, device_type),
                ip_address = COALESCE($3, ip_address),
                mac_address = COALESCE($4, mac_address),
                firmware_version = COALESCE($5, firmware_version),
                status = COALESCE($6, status),
                description = COALESCE($7, description),
                updated_at = CURRENT_TIMESTAMP
            WHERE id = $8
        "#, update.name, update.device_type, update.ip_address, update.mac_address, update.firmware_version, update.status, update.description, device_id)
        .execute(&self.db_pool)
        .await?;

        info!("🔄 设备信息更新成功: {}", device_id);
        Ok(())
    }

    // 删除设备
    pub async fn delete_device(&self, device_id: uuid::Uuid) -> Result<(), sqlx::Error> {
        sqlx::query!("DELETE FROM devices WHERE id = $1", device_id)
            .execute(&self.db_pool)
            .await?;

        info!("🗑️  设备删除成功: {}", device_id);
        Ok(())
    }
}