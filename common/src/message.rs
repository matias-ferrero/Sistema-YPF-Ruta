use actix::Message;
use serde::{Deserialize, Serialize};

/*-------------------CARD MESSAGES------------------------------- */
/*
 * Msg types used in the TCP Protocol as operation codes.
 */
#[derive(Serialize, Deserialize, Debug)]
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

/*
 * Common request data structure for protocol messages.
 */
#[allow(dead_code)]
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct FuelRequestData {
    pub company_id: u32,
    pub card_id: u32,
    pub liters: u32,
}

/*
----------------------------------------------
              PROTOCOL MESSAGES
----------------------------------------------
*/

/*
 * Messages used in the TCP protocol between GasPump and Card.
 */
#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub enum GasPumpYPFMessage {
    FuelRequest {
        request: FuelRequestData,
        card_address: String,
    },
    FuelComplete {
        request: FuelRequestData,
        success: bool,
    },
}

/*-------------------PUMP MESSAGES------------------------------- */

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub enum MessagesPump {
    SelectServiceStation,
    NotifyAvailability,
    Start,
    RefuelRequest {
        op_code: u32,
        request: FuelRequest,
        card_address: String,
    },
    Expense {
        company_id: u32,
        card_id: u32,
        total: f64,
        date: String,
    },
    SetAddress {
        address: String,
    },
}

// Implement the Message trait for ServiceStationYPFMessage
impl Message for MessagesPump {
    type Result = ();
}
#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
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
pub struct RefuelRequest {
    pub op_code: u32,
    pub request: FuelRequest,
    pub card_address: String,
}

impl Message for RefuelRequest {
    type Result = ();
}

#[allow(dead_code)]
#[derive(Serialize, Deserialize, Clone)]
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
