// 融合物联网平台主程序

use std::sync::Arc;

use axum::{Router, Server};
use config::Config;
use tokio::sync::Mutex;
use tracing::info;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

mod communication;
mod data;
mod monitoring;
mod management;
mod security;
mod api;
mod models;
mod utils;

#[tokio::main]
async fn main() {
    // 初始化日志
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "fusion_iot_platform=info,tower_http=debug".into()),
        ))
        .with(tracing_subscriber::fmt::layer())
        .init();

    info!("🚀 融合物联网平台启动中...");

    // 加载配置
    let config = config::Config::builder()
        .add_source(config::File::with_name("config.toml"))
        .build()
        .expect("Failed to load config");

    // 初始化数据库
    let db_pool = sqlx::postgres::PgPool::connect(
        config.get_string("database.url").unwrap().as_str(),
    )
    .await
    .expect("Failed to connect to database");

    // 初始化 MQTT 客户端
    let mqtt_client = communication::mqtt::MqttClient::new(config.clone())
        .await
        .expect("Failed to initialize MQTT client");

    // 初始化监控系统
    let monitoring_system = Arc::new(Mutex::new(monitoring::MonitoringSystem::new()));

    // 初始化管理系统
    let management_system = management::ManagementSystem::new(
        db_pool.clone(),
        monitoring_system.clone(),
    );

    // 初始化 API 路由
    let router = api::routes::create_router(
        db_pool,
        Arc::new(mqtt_client),
        monitoring_system,
        management_system,
    );

    // 启动服务器
    let addr = config.get_string("server.address").unwrap().parse().unwrap();
    info!("📡 服务器启动在 http://{}", addr);

    Server::bind(&addr)
        .serve(router.into_make_service())
        .await
        .expect("Failed to start server");
}
