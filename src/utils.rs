// 工具函数模块

use std::time::{SystemTime, UNIX_EPOCH};
use chrono::{DateTime, Utc, Local};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum UtilsError {
    #[error("时间转换错误")]
    TimeConversionError,
    #[error("JSON序列化错误: {0}")]
    JsonSerializationError(#[from] serde_json::Error),
    #[error("UUID解析错误: {0}")]
    UuidParseError(#[from] uuid::Error),
    #[error("数据验证错误: {0}")]
    ValidationError(String),
}

// 时间工具函数
pub fn now() -> DateTime<Utc> {
    Utc::now()
}

pub fn now_local() -> DateTime<Local> {
    Local::now()
}

pub fn timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("时间转换错误")
        .as_secs()
}

pub fn timestamp_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("时间转换错误")
        .as_millis()
}

// 转换时间戳为DateTime
pub fn from_timestamp(ts: u64) -> DateTime<Utc> {
    DateTime::<Utc>::from(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(ts))
}

// 转换毫秒时间戳为DateTime
pub fn from_timestamp_millis(ts: u128) -> DateTime<Utc> {
    DateTime::<Utc>::from(SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(ts as u64))
}

// UUID工具函数
pub fn generate_uuid() -> Uuid {
    Uuid::new_v4()
}

pub fn uuid_to_string(uuid: &Uuid) -> String {
    uuid.to_string()
}

pub fn string_to_uuid(s: &str) -> Result<Uuid, uuid::Error> {
    Uuid::parse_str(s)
}

// JSON工具函数
pub fn to_json<T: Serialize>(data: &T) -> Result<String, serde_json::Error> {
    serde_json::to_string(data)
}

pub fn to_json_pretty<T: Serialize>(data: &T) -> Result<String, serde_json::Error> {
    serde_json::to_string_pretty(data)
}

pub fn from_json<T: for<'de> Deserialize<'de>>(json: &str) -> Result<T, serde_json::Error> {
    serde_json::from_str(json)
}

// 数据验证工具函数
pub fn validate_required_field<T: std::fmt::Debug>(field: Option<&T>, field_name: &str) -> Result<(), UtilsError> {
    if field.is_none() {
        return Err(UtilsError::ValidationError(format!("字段 {} 是必填的", field_name)));
    }
    Ok(())
}

pub fn validate_min_length(s: &str, min_len: usize, field_name: &str) -> Result<(), UtilsError> {
    if s.len() < min_len {
        return Err(UtilsError::ValidationError(format!("字段 {} 长度不能小于 {} 个字符", field_name, min_len)));
    }
    Ok(())
}

pub fn validate_max_length(s: &str, max_len: usize, field_name: &str) -> Result<(), UtilsError> {
    if s.len() > max_len {
        return Err(UtilsError::ValidationError(format!("字段 {} 长度不能大于 {} 个字符", field_name, max_len)));
    }
    Ok(())
}

pub fn validate_range<T: PartialOrd>(value: T, min: T, max: T, field_name: &str) -> Result<(), UtilsError> {
    if value < min || value > max {
        return Err(UtilsError::ValidationError(format!("字段 {} 必须在 {} 到 {} 之间", field_name, min, max)));
    }
    Ok(())
}

// 字符串工具函数
pub fn trim_whitespace(s: &str) -> String {
    s.trim().to_string()
}

pub fn to_lowercase(s: &str) -> String {
    s.to_lowercase()
}

pub fn to_uppercase(s: &str) -> String {
    s.to_uppercase()
}

// 向量工具函数
pub fn chunk_vector<T>(vec: Vec<T>, chunk_size: usize) -> Vec<Vec<T>> {
    vec.chunks(chunk_size).map(|chunk| chunk.to_vec()).collect()
}

pub fn unique_vec<T: Eq + std::hash::Hash>(vec: Vec<T>) -> Vec<T> {
    let mut set = std::collections::HashSet::new();
    vec.into_iter().filter(|item| set.insert(item.clone())).collect()
}

// 错误处理工具函数
pub fn format_error<T: std::fmt::Debug>(err: T) -> String {
    format!("{:?}", err)
}

// 配置工具函数
pub fn read_file(path: &str) -> Result<String, std::io::Error> {
    std::fs::read_to_string(path)
}

pub fn write_file(path: &str, content: &str) -> Result<(), std::io::Error> {
    std::fs::write(path, content)
}

// 网络工具函数
pub fn validate_ip_address(ip: &str) -> bool {
    ip.parse::<std::net::IpAddr>().is_ok()
}

pub fn validate_mac_address(mac: &str) -> bool {
    let mac_pattern = regex::Regex::new(r"^([0-9A-Fa-f]{2}[:-]){5}([0-9A-Fa-f]{2})$").unwrap();
    mac_pattern.is_match(mac)
}

// 日志级别转换
pub fn str_to_log_level(level: &str) -> log::Level {
    match level.to_lowercase().as_str() {
        "error" => log::Level::Error,
        "warn" => log::Level::Warn,
        "info" => log::Level::Info,
        "debug" => log::Level::Debug,
        "trace" => log::Level::Trace,
        _ => log::Level::Info,
    }
}

// 字节大小转换
pub fn bytes_to_human_readable(bytes: u64) -> String {
    let units = ["B", "KB", "MB", "GB", "TB", "PB"];
    let mut size = bytes as f64;
    let mut unit_index = 0;
    
    while size >= 1024.0 && unit_index < units.len() - 1 {
        size /= 1024.0;
        unit_index += 1;
    }
    
    format!("{:.2} {}", size, units[unit_index])
}

// 速率转换
pub fn bytes_per_second_to_human_readable(bytes: u64) -> String {
    let units = ["B/s", "KB/s", "MB/s", "GB/s", "TB/s"];
    let mut size = bytes as f64;
    let mut unit_index = 0;
    
    while size >= 1024.0 && unit_index < units.len() - 1 {
        size /= 1024.0;
        unit_index += 1;
    }
    
    format!("{:.2} {}", size, units[unit_index])
}

// 温度转换
pub fn celsius_to_fahrenheit(celsius: f64) -> f64 {
    (celsius * 9.0 / 5.0) + 32.0
}

pub fn fahrenheit_to_celsius(fahrenheit: f64) -> f64 {
    (fahrenheit - 32.0) * 5.0 / 9.0
}

// 距离转换
pub fn meters_to_kilometers(meters: f64) -> f64 {
    meters / 1000.0
}

pub fn kilometers_to_meters(kilometers: f64) -> f64 {
    kilometers * 1000.0
}

// 角度转换
pub fn degrees_to_radians(degrees: f64) -> f64 {
    degrees * std::f64::consts::PI / 180.0
}

pub fn radians_to_degrees(radians: f64) -> f64 {
    radians * 180.0 / std::f64::consts::PI
}

// 数学工具函数
pub fn clamp<T: PartialOrd>(value: T, min: T, max: T) -> T {
    if value < min {
        min
    } else if value > max {
        max
    } else {
        value
    }
}

pub fn average<T: Into<f64> + Copy>(values: &[T]) -> f64 {
    if values.is_empty() {
        0.0
    } else {
        let sum: f64 = values.iter().map(|&v| v.into()).sum();
        sum / values.len() as f64
    }
}

pub fn median<T: Ord + Copy>(mut values: Vec<T>) -> Option<T> {
    if values.is_empty() {
        return None;
    }
    
    values.sort();
    let mid = values.len() / 2;
    Some(values[mid])
}

pub fn percentile<T: Ord + Copy>(mut values: Vec<T>, percentile: f64) -> Option<T> {
    if values.is_empty() || percentile < 0.0 || percentile > 100.0 {
        return None;
    }
    
    values.sort();
    let index = (values.len() - 1) as f64 * (percentile / 100.0);
    let index = index.round() as usize;
    Some(values[index])
}
