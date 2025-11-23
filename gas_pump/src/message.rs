use std::collections::HashMap;

use actix::Addr;

use crate::pump::Pump;

// Message used to update a pump with the current map of pump addresses
pub struct UpdatePumps {
    pub addr_pumps: HashMap<u32, Addr<Pump>>,
}

impl actix::Message for UpdatePumps {
    type Result = ();
}

pub struct Election {
    pub sender_port: u32,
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

impl actix::Message for FindLeader {
    type Result = Option<u32>;
}

impl actix::Message for SetLeader {
    type Result = ();
}
impl actix::Message for GetLeaderInfo {
    type Result = Option<u32>;
}

impl actix::Message for Election {
    type Result = ();
}
impl actix::Message for Coordinator {
    type Result = ();
}
