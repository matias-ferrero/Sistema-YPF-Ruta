use actix::Message;
use common::message::FuelRequestData;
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
    pub data: FuelRequestData,
}

#[allow(dead_code)]
impl FuelRequest {
    pub fn new(company_id: u32, card_id: u32, liters: u32) -> Self {
        Self {
            data: FuelRequestData {
                company_id,
                card_id,
                liters,
            },
        }
    }
}

#[allow(dead_code)]
#[derive(Message, Clone, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct FuelComplete {
    pub request: FuelRequestData,
    pub success: bool,
}

#[allow(dead_code)]
impl FuelComplete {
    pub fn new(company_id: u32, card_id: u32, liters: u32, success: bool) -> Self {
        Self {
            request: FuelRequestData {
                company_id,
                card_id,
                liters,
            },
            success,
        }
    }
}
