use actix::Message;
use serde::{Deserialize, Serialize};

/*-------------------CARD MESSAGES------------------------------- */

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub enum ServiceStationYPFMessage {
    RefuelRequest {
        op_code: u32,
        request: FuelRequest,
        card_address: String,
    },
    NotifyAvailability,
    ProcessPayment,
}

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub struct FuelRequest {
    pub company_id: u32,
    pub card_id: u32,
    pub liters: u32,
    pub limit: u32,
}

#[allow(dead_code)]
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

impl ServiceStationYPFMessage {
    pub fn default() -> Self {
        ServiceStationYPFMessage::NotifyAvailability
    }
}

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub enum SendMessageToCompany {
    GetLimit { op_code: u32, card_id: u32 },
}

impl Message for SendMessageToCompany {
    type Result = Result<u32, String>;
}

/*-------------------PUMP MESSAGES------------------------------- */

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub struct SelectServiceStation;

impl Message for SelectServiceStation {
    type Result = Option<String>; // TODO Changed Addr<Pump>
}

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub struct NotifyAvailability;

impl Message for NotifyAvailability {
    type Result = bool;
}

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub struct Start;

impl Message for Start {
    type Result = ();
}

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub struct ProcessPayment {
    pub operation_code: u32,
    pub company_id: u32,
    pub card_id: u32,
    pub liters: u32,
    pub limit: u32,
    pub card_address: String,
}

impl Message for ProcessPayment {
    type Result = ();
}

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub struct Expense {
    pub company_id: u32,
    pub card_id: u32,
    pub total: f64,
    pub date: String,
}

#[allow(dead_code)]
impl Expense {
    pub fn new(company_id: u32, card_id: u32, total: f64, date: String) -> Self {
        Self {
            company_id,
            card_id,
            total,
            date,
        }
    }
}
impl Message for Expense {
    type Result = ();
}

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub struct SetAddress {
    pub address: String,
}

impl Message for SetAddress {
    type Result = ();
}
