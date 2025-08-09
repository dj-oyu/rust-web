use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckEvent {
    pub monitor_id: i64,
    pub ok: bool,
    pub latency_ms: Option<i64>,
    pub status_code: Option<i32>,
    pub error: Option<String>,
}

