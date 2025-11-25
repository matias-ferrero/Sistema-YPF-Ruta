use std::collections::HashMap;

use actix::Addr;
use common::message::Expense;

use crate::pump::Pump;

// Message used to update a pump with the current map of pump addresses
pub struct UpdatePumps {
    pub addr_pumps: HashMap<u32, Addr<Pump>>,
}

impl actix::Message for UpdatePumps {
    type Result = ();
}

#[derive(Clone)]
pub struct Election {
    pub sender_port: u32,
}

#[derive(Debug, Clone)]
pub struct ExpenseConfirmed {
    pub pump_id: usize,
    pub state: bool,
}

impl actix::Message for ExpenseConfirmed {
    type Result = ();
}

pub struct Coordinator {
    pub sender_port: u32,
}

pub struct SetLeader {
    pub leader_port: u32,
}

pub struct GetLeaderInfo {
    pub requester_port: u32,
}

pub struct FindLeader {
    pub requester_port: u32,
}

// Message sent from the TCP listener task to the pump actor carrying a
// parsed fuel request received over TCP (from a card). The pump actor
// will process it (forward to leader) and return an ack boolean.
pub struct TcpFuelRequest {
    pub request: common::message::FuelRequestData,
    pub card_address: String,
}

impl actix::Message for FindLeader {
    type Result = Option<u32>;
}

impl actix::Message for SetLeader {
    type Result = ();
}
impl actix::Message for GetLeaderInfo {
    type Result = Option<u32>;
}

impl actix::Message for TcpFuelRequest {
    type Result = bool;
}

// Internal message used to inform the actor about its own Addr
pub struct SetSelfAddr {
    pub addr: Addr<crate::pump::Pump>,
}

impl actix::Message for SetSelfAddr {
    type Result = ();
}

impl actix::Message for Election {
    type Result = ();
}
impl actix::Message for Coordinator {
    type Result = ();
}

/// QUIC messages for pump-to-pump communication
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub enum PumpMessage {
    /// Election message sent via QUIC
    Election { sender_port: u32 },

    /// Coordinator message sent via QUIC
    Coordinator { sender_port: u32 },

    /// Expense forwarding via QUIC
    Expense(Expense),

    /// Leader failure notification
    LeaderFailure {
        failed_leader_port: u32,
        sender_port: u32,
    },

    /// Heartbeat request for leader monitoring
    HeartbeatRequest { sender_port: u32, timestamp: u64 },

    /// Heartbeat response
    HeartbeatResponse {
        sender_port: u32,
        timestamp: u64,
        leader_status: bool,
    },

    /// Request pump status
    StatusRequest { requester_port: u32 },

    /// Pump status response
    StatusResponse {
        sender_port: u32,
        is_leader: bool,
        leader_port: Option<u32>,
        active: bool,
    },

    /// Expense acknowledgment
    ExpenseAck {
        sender_port: u32,
        expense_id: u64,
        success: bool,
    },

    /// Leader resignation notification
    LeaderResignation {
        resigning_leader_port: u32,
        reason: String,
    },

    /// Network topology update
    TopologyUpdate {
        sender_port: u32,
        active_pumps: Vec<u32>,
    },

    /// Emergency shutdown notification
    EmergencyShutdown { sender_port: u32, reason: String },
}

/// Start heartbeat monitoring for QUIC connections
pub struct StartHeartbeatMonitoring {
    pub target_pumps: Vec<u32>,
    pub interval_ms: u64,
}

impl actix::Message for StartHeartbeatMonitoring {
    type Result = ();
}

/// Stop heartbeat monitoring
pub struct StopHeartbeatMonitoring;

impl actix::Message for StopHeartbeatMonitoring {
    type Result = ();
}

/// Send heartbeat request to specific pump
pub struct SendHeartbeatRequest {
    pub target_port: u32,
}

impl actix::Message for SendHeartbeatRequest {
    type Result = Result<bool, String>; // Returns true if heartbeat successful
}

/// Handle heartbeat response received
pub struct HeartbeatResponse {
    pub sender_port: u32,
    pub timestamp: u64,
    pub is_leader: bool,
}

impl actix::Message for HeartbeatResponse {
    type Result = ();
}

/// Heartbeat timeout notification
pub struct HeartbeatTimeout {
    pub target_port: u32,
    pub missed_beats: u32,
}

impl actix::Message for HeartbeatTimeout {
    type Result = ();
}

/// QUIC connection request message
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct QuicConnectionRequest {
    pub sender_port: u32,
    pub connection_type: QuicConnectionType,
    pub timestamp: u64,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub enum QuicConnectionType {
    Election,
    ExpenseForwarding,
    Heartbeat,
    StatusCheck,
    Emergency,
}

/// QUIC response wrapper
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct QuicResponse<T> {
    pub sender_port: u32,
    pub success: bool,
    pub data: Option<T>,
    pub error_message: Option<String>,
    pub timestamp: u64,
}

/// Send QUIC message to specific pump
pub struct SendQuicMessage {
    pub target_port: u32,
    pub message: PumpMessage,
}

impl actix::Message for SendQuicMessage {
    type Result = Result<(), String>;
}

/// Broadcast QUIC message to all pumps
pub struct BroadcastQuicMessage {
    pub message: PumpMessage,
    pub exclude_self: bool,
}

impl actix::Message for BroadcastQuicMessage {
    type Result = Result<Vec<u32>, String>; // Returns list of successful recipients
}

/// QUIC connection status
pub struct QuicConnectionStatus {
    pub connected_pumps: Vec<u32>,
    pub failed_connections: Vec<u32>,
}

impl actix::Message for QuicConnectionStatus {
    type Result = QuicConnectionStatus;
}

/// Force leader election via QUIC
pub struct ForceQuicElection {
    pub reason: String,
}

impl actix::Message for ForceQuicElection {
    type Result = ();
}

/// QUIC network health check
pub struct QuicHealthCheck;

impl actix::Message for QuicHealthCheck {
    type Result = Result<QuicNetworkHealth, String>;
}

#[derive(Debug, Clone)]
pub struct QuicNetworkHealth {
    pub total_pumps: u32,
    pub active_connections: u32,
    pub failed_connections: u32,
    pub leader_reachable: bool,
    pub last_check_timestamp: u64,
}

// ============================================================================
// Helper Functions and Implementations
// ============================================================================

impl PumpMessage {
    /// Get the sender port from any pump message
    pub fn sender_port(&self) -> u32 {
        match self {
            PumpMessage::Election { sender_port } => *sender_port,
            PumpMessage::Coordinator { sender_port } => *sender_port,
            PumpMessage::Expense(_) => 0, // Expenses don't have sender port in this context
            PumpMessage::LeaderFailure { sender_port, .. } => *sender_port,
            PumpMessage::HeartbeatRequest { sender_port, .. } => *sender_port,
            PumpMessage::HeartbeatResponse { sender_port, .. } => *sender_port,
            PumpMessage::StatusRequest { requester_port } => *requester_port,
            PumpMessage::StatusResponse { sender_port, .. } => *sender_port,
            PumpMessage::ExpenseAck { sender_port, .. } => *sender_port,
            PumpMessage::LeaderResignation {
                resigning_leader_port,
                ..
            } => *resigning_leader_port,
            PumpMessage::TopologyUpdate { sender_port, .. } => *sender_port,
            PumpMessage::EmergencyShutdown { sender_port, .. } => *sender_port,
        }
    }

    /// Check if message requires immediate processing
    pub fn is_urgent(&self) -> bool {
        matches!(
            self,
            PumpMessage::LeaderFailure { .. }
                | PumpMessage::EmergencyShutdown { .. }
                | PumpMessage::LeaderResignation { .. }
        )
    }

    /// Check if message is part of election process
    pub fn is_election_related(&self) -> bool {
        matches!(
            self,
            PumpMessage::Election { .. }
                | PumpMessage::Coordinator { .. }
                | PumpMessage::LeaderFailure { .. }
                | PumpMessage::LeaderResignation { .. }
        )
    }
}

impl QuicConnectionRequest {
    pub fn new(sender_port: u32, connection_type: QuicConnectionType) -> Self {
        Self {
            sender_port,
            connection_type,
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        }
    }
}

impl<T> QuicResponse<T> {
    pub fn success(sender_port: u32, data: T) -> Self {
        Self {
            sender_port,
            success: true,
            data: Some(data),
            error_message: None,
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        }
    }

    pub fn error(sender_port: u32, error: String) -> Self {
        Self {
            sender_port,
            success: false,
            data: None,
            error_message: Some(error),
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        }
    }
}
