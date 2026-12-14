//! Organization activity. All instants are UTC Unix milliseconds. Day keys are UTC.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Executing,
    Preparing,
    Idle,
    Capacity,
    Blocked,
    Uncommissioned,
    Paused,
    NoDemand,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Agent {
    pub id: Uuid,
    pub name: String,
    pub status: String,
    pub succeeded: u32,
    pub failed: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Capacity {
    pub id: Uuid,
    pub total: u32,
    pub available: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Execution {
    pub run_id: Uuid,
    pub agent_id: Uuid,
    pub issue: Option<String>,
    pub start: i64,
    pub end: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Waiting {
    pub run_id: Uuid,
    pub agent_id: Uuid,
    pub issue: Option<String>,
    pub since: i64,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Day {
    pub date: String,
    pub succeeded: u32,
    pub failed: u32,
    pub recovered: u32,
    pub retries: u32,
    pub waits: u32,
    pub completed: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompanyActivity {
    pub id: Uuid,
    pub name: String,
    pub prefix: String,
    pub sampled_at: i64,
    pub state: State,
    pub partial: bool,
    pub capacity: Option<Capacity>,
    pub ready: u32,
    pub queued: u32,
    pub blocked: u32,
    pub review: u32,
    pub completed: u32,
    pub last_completed: Option<i64>,
    pub held: u32,
    pub agents: Vec<Agent>,
    pub reasons: BTreeMap<String, u32>,
    pub pending: Vec<Waiting>,
    pub executions: Vec<Execution>,
    pub days: Vec<Day>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Period {
    pub start: i64,
    pub end: i64,
    pub state: State,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Organization {
    pub current: CompanyActivity,
    pub stale: bool,
    pub timeline: Vec<Period>,
}

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Activity {
    pub organizations: Vec<Organization>,
    pub unavailable: Vec<String>,
    pub board_url: Option<String>,
    pub offline: bool,
}
