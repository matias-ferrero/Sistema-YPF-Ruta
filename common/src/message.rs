use actix::Message;
use serde::{Deserialize, Serialize};

/*
----------------------------------------------
                ACTOR MESSAGES
----------------------------------------------
*/

#[allow(dead_code)]
#[derive(Message, Clone, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct FuelRequest {
    pub company_id: u32,
    pub card_id: u32,
    pub liters: u32,
}

#[allow(dead_code)]
impl FuelRequest {
    pub fn new(company_id: u32, card_id: u32, liters: u32) -> Self {
        Self {
            company_id,
            card_id,
            liters,
        }
    }
}

#[allow(dead_code)]
#[derive(Message, Clone, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct FuelComplete {
    pub company_id: u32,
    pub card_id: u32,
    pub liters: u32,
    pub success: bool,
}

#[allow(dead_code)]
impl FuelComplete {
    pub fn new(company_id: u32, card_id: u32, liters: u32, success: bool) -> Self {
        Self {
            company_id,
            card_id,
            liters,
            success,
        }
    }
}

/*
----------------------------------------------
              PROTOCOL MESSAGES
----------------------------------------------
*/

#[derive(Serialize, Deserialize)]
pub enum MsgType {
    FuelRequest,
    FuelComplete,
}

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub enum GasPumpYPFMessage {
    FuelRequest {
        msg_type: MsgType,
        request: FuelRequest,
        card_address: String,
    },
    FuelComplete {
        msg_type: MsgType,
        company_id: u32,
        card_id: u32,
        liters: u32,
        success: bool,
    },
}
