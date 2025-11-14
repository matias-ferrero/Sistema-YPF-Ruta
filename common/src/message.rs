use actix::Message;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub enum ServiceStationYPFMessage {
    RefuelRequest {
        op_code: u32,
        request: FuelRequest,
        card_address: String,
    },
}

#[derive(Serialize, Deserialize)]
pub struct FuelRequest {
    pub company_id: u32,
    pub card_id: u32,
    pub liters: u32,
    pub limit: u32,
}

impl FuelRequest {
    pub fn new(company_id: u32, card_id: u32, liters: u32, limit: u32) -> Self {
        Self {
            company_id,
            card_id,
            liters,
            limit,
        }
    }
}

impl Message for ServiceStationYPFMessage {
    type Result = ();
}

#[derive(Serialize, Deserialize)]
pub enum SendMessageToCompany {
    GetLimit { op_code: u32, card_id: u32 },
}

impl Message for SendMessageToCompany {
    type Result = Result<u32, String>;
}
