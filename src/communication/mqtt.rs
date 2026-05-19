// MQTT 通信模块

use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{info, error};
use rumqttc::{Client, Connection, Event, MqttOptions, QoS};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Error, Debug)]
pub enum MqttError {
    #[error("MQTT client error: {0}")]
    ClientError(#[from] rumqttc::ClientError),
    #[error("MQTT connection error: {0}")]
    ConnectionError(#[from] rumqttc::ConnectionError),
    #[error("Configuration error: {0}")]
    ConfigError(String),
    #[error("Publish error: {0}")]
    PublishError(String),
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MqttConfig {
    pub broker: String,
    pub port: u16,
    pub client_id: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub topic_prefix: String,
}

pub struct MqttClient {
    client: Arc<Mutex<Client>>,
    config: MqttConfig,
}

impl MqttClient {
    pub async fn new(config: config::Config) -> Result<Self, MqttError> {
        let mqtt_config = MqttConfig {
            broker: config.get_string("mqtt.broker").map_err(|e| MqttError::ConfigError(e.to_string()))?,
            port: config.get_int("mqtt.port").map_err(|e| MqttError::ConfigError(e.to_string()))? as u16,
            client_id: config.get_string("mqtt.client_id").map_err(|e| MqttError::ConfigError(e.to_string()))?,
            username: config.get_string("mqtt.username").ok(),
            password: config.get_string("mqtt.password").ok(),
            topic_prefix: config.get_string("mqtt.topic_prefix").map_err(|e| MqttError::ConfigError(e.to_string()))?,
        };

        let mut mqtt_options = MqttOptions::new(
            &mqtt_config.client_id,
            &mqtt_config.broker,
            mqtt_config.port,
        );

        if let Some(username) = &mqtt_config.username {
            mqtt_options.set_credentials(username, mqtt_config.password.as_deref().unwrap_or(""));
        }

        mqtt_options.set_keep_alive(std::time::Duration::from_secs(10));

        let (client, connection) = Client::new(mqtt_options, 10);

        let client_arc = Arc::new(Mutex::new(client));
        let client_clone = client_arc.clone();
        let config_clone = mqtt_config.clone();

        // 启动 MQTT 事件循环
        tokio::spawn(async move {
            MqttClient::process_events(connection, client_clone, config_clone).await;
        });

        Ok(Self {
            client: client_arc,
            config: mqtt_config,
        })
    }

    async fn process_events(
        mut connection: Connection,
        client: Arc<Mutex<Client>>,
        config: MqttConfig,
    ) {
        info!("📡 MQTT 事件循环启动");

        // 订阅传感器主题
        let topics = vec![
            (format!("{}/sensors/#", config.topic_prefix), QoS::AtMostOnce),
            (format!("{}/vehicles/#", config.topic_prefix), QoS::AtMostOnce),
            (format!("{}/drones/#", config.topic_prefix), QoS::AtMostOnce),
        ];

        client.lock().await.subscribe_many(&topics).unwrap();

        for event in connection {
            match event {
                Ok(Event::Incoming(incoming)) => {
                    match incoming {
                        rumqttc::Incoming::Publish(publish) => {
                            let topic = publish.topic;
                            let payload = String::from_utf8_lossy(&publish.payload);
                            info!("📥 收到 MQTT 消息: {} -> {}", topic, payload);
                            // 处理传感器数据
                            // TODO: 将数据转发到监控系统
                        }
                        rumqttc::Incoming::ConnAck(conn_ack) => {
                            if conn_ack.code == rumqttc::ConnectReturnCode::Success {
                                info!("✅ MQTT 连接成功");
                            } else {
                                error!("❌ MQTT 连接失败: {:?}", conn_ack.code);
                            }
                        }
                        _ => {}
                    }
                }
                Err(err) => {
                    error!("❌ MQTT 错误: {:?}", err);
                }
            }
        }
    }

    pub async fn publish_message(
        &self,
        topic: &str,
        payload: &str,
        qos: QoS,
    ) -> Result<(), MqttError> {
        let full_topic = format!("{}/{}", self.config.topic_prefix, topic);
        self.client
            .lock()
            .await
            .publish(&full_topic, qos, false, payload.as_bytes())
            .map_err(|e| MqttError::PublishError(e.to_string()))?;
        info!("📤 发布 MQTT 消息: {} -> {}", full_topic, payload);
        Ok(())
    }
}
"}