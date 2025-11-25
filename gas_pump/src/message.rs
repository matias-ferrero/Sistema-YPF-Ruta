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
