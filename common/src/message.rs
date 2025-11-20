use actix::Message;
use serde::{Deserialize, Serialize};

/*
----------------------------------------------
                ACTOR MESSAGES
----------------------------------------------
*/

#[allow(dead_code)]
#[derive(Message, Serialize, Deserialize)]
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

/*
----------------------------------------------
              PROTOCOL MESSAGES
----------------------------------------------
*/

#[derive(Serialize, Deserialize)]
pub enum MsgType {
    RefuelRequest,
}

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub enum GasPumpYPFMessage {
    RefuelRequest {
        msg_type: MsgType,
        request: FuelRequest,
        card_address: String,
    },
}
