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
    pub request: FuelRequest,
    pub success: bool,
}

#[allow(dead_code)]
impl FuelComplete {
    pub fn new(company_id: u32, card_id: u32, liters: u32, success: bool) -> Self {
        Self {
            request: FuelRequest::new(company_id, card_id, liters),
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

impl MsgType {
    #[allow(dead_code)]
    pub fn from_u8(value: u8) -> std::io::Result<Self> {
        match value {
            0 => Ok(MsgType::FuelRequest),
            1 => Ok(MsgType::FuelComplete),
            _ => Err(std::io::Error::other(format!("Invalid MsgType: {}", value))),
        }
    }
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
        request: FuelRequest,
        success: bool,
    },
}
