// 安全系统模块

use std::time::Duration;
use jsonwebtoken::{encode, decode, Header, Algorithm, Validation, EncodingKey, DecodingKey, errors::Error as JwtError};
use argon2::{Argon2, PasswordHasher, PasswordVerifier, password_hash::{SaltString, PasswordHash, PasswordHasherError}};
use rand::{rngs::OsRng, Rng};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize)]
pub struct Claims {
    pub sub: String,          // 主题 (用户ID)
    pub name: String,         // 用户名
    pub role: String,         // 角色
    pub device_id: Option<String>, // 设备ID（可选）
    pub exp: u64,             // 过期时间
    pub iat: u64,             // 签发时间
    pub jti: String,          // JWT ID
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AuthToken {
    pub access_token: String,
    pub token_type: String,
    pub expires_in: u64,
    pub refresh_token: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RefreshTokenClaims {
    pub sub: String,
    pub jti: String,
    pub exp: u64,
    pub iat: u64,
}

pub struct SecuritySystem {
    jwt_secret: String,
    refresh_secret: String,
    token_duration: Duration,
    refresh_duration: Duration,
}

impl SecuritySystem {
    pub fn new(jwt_secret: &str, refresh_secret: &str) -> Self {
        Self {
            jwt_secret: jwt_secret.to_string(),
            refresh_secret: refresh_secret.to_string(),
            token_duration: Duration::from_hours(24),
            refresh_duration: Duration::from_days(7),
        }
    }

    // 生成密码哈希
    pub fn hash_password(&self, password: &str) -> Result<String, PasswordHasherError> {
        let salt = SaltString::generate(&mut OsRng);
        let argon2 = Argon2::default();
        let password_hash = argon2.hash_password(password.as_bytes(), &salt)?;
        Ok(password_hash.to_string())
    }

    // 验证密码
    pub fn verify_password(&self, password: &str, hash: &str) -> bool {
        let parsed_hash = PasswordHash::new(hash).unwrap();
        let argon2 = Argon2::default();
        argon2.verify_password(password.as_bytes(), &parsed_hash).is_ok()
    }

    // 生成JWT令牌
    pub fn generate_token(&self, user_id: &str, username: &str, role: &str, device_id: Option<&str>) -> Result<AuthToken, JwtError> {
        let now = chrono::Utc::now().timestamp() as u64;
        let exp = now + self.token_duration.as_secs();
        let jti = Uuid::new_v4().to_string();

        let claims = Claims {
            sub: user_id.to_string(),
            name: username.to_string(),
            role: role.to_string(),
            device_id: device_id.map(|id| id.to_string()),
            exp,
            iat: now,
            jti,
        };

        let access_token = encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(self.jwt_secret.as_bytes()),
        )?;

        // 生成刷新令牌
        let refresh_jti = Uuid::new_v4().to_string();
        let refresh_exp = now + self.refresh_duration.as_secs();
        let refresh_claims = RefreshTokenClaims {
            sub: user_id.to_string(),
            jti: refresh_jti,
            exp: refresh_exp,
            iat: now,
        };

        let refresh_token = encode(
            &Header::new(Algorithm::HS256),
            &refresh_claims,
            &EncodingKey::from_secret(self.refresh_secret.as_bytes()),
        )?;

        Ok(AuthToken {
            access_token,
            token_type: "Bearer".to_string(),
            expires_in: self.token_duration.as_secs(),
            refresh_token,
        })
    }

    // 验证JWT令牌
    pub fn verify_token(&self, token: &str) -> Result<Claims, JwtError> {
        decode(
            token,
            &DecodingKey::from_secret(self.jwt_secret.as_bytes()),
            &Validation::new(Algorithm::HS256),
        ).map(|data| data.claims)
    }

    // 验证刷新令牌
    pub fn verify_refresh_token(&self, token: &str) -> Result<RefreshTokenClaims, JwtError> {
        decode(
            token,
            &DecodingKey::from_secret(self.refresh_secret.as_bytes()),
            &Validation::new(Algorithm::HS256),
        ).map(|data| data.claims)
    }

    // 生成随机密钥
    pub fn generate_secret(length: usize) -> String {
        let chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-.~";
        let mut rng = rand::thread_rng();
        (0..length)
            .map(|_| chars.chars().nth(rng.gen_range(0..chars.len())).unwrap())
            .collect()
    }

    // 检查权限
    pub fn check_permission(&self, role: &str, required_role: &str) -> bool {
        // 简单的角色权限检查，实际项目中可以更复杂
        match (role, required_role) {
            ("admin", _) => true,
            ("manager", "user") => true,
            ("manager", "manager") => true,
            ("user", "user") => true,
            _ => false,
        }
    }
}

// 设备认证结构体
#[derive(Debug, Serialize, Deserialize)]
pub struct DeviceAuth {
    pub device_id: String,
    pub api_key: String,
    pub device_type: String,
}

// API密钥生成器
pub fn generate_api_key() -> String {
    let mut rng = OsRng;
    let mut buffer = [0u8; 32];
    rng.fill(&mut buffer);
    base64::encode_config(&buffer, base64::URL_SAFE_NO_PAD)
}
