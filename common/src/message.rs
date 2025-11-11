use actix::Message;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub enum TerminalYPFMessage {
    RefuelRequest {
        op_code: u32,
        company_id: u32,
        card_id: u32,
        liters: u32,
        limit: u32,
    },
}

impl Message for TerminalYPFMessage {
    type Result = ();
}

#[derive(Serialize, Deserialize)]
pub enum SendMessageToCompany {
    GetLimit { op_code: u32, card_id: u32 },
}

impl Message for SendMessageToCompany {
    type Result = Result<u32, String>;
}
