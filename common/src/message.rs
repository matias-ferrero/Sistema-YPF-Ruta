use actix::Message;
use serde::{Deserialize, Serialize};

/*
 * Msg types used in the TCP Protocol as operation codes.
 */
#[derive(Serialize, Deserialize, Debug)]
pub enum MsgType {
    FuelRequest,
    FuelComplete,
    PumpExpense,
    PaymentProcessed,
}

impl MsgType {
    #[allow(dead_code)]
    pub fn from_u8(value: u8) -> std::io::Result<Self> {
        match value {
            0 => Ok(MsgType::FuelRequest),
            1 => Ok(MsgType::FuelComplete),
            2 => Ok(MsgType::PumpExpense),
            3 => Ok(MsgType::PaymentProcessed),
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

/*
 * Messages used in the TCP protocol between GasPump and RegionalAdmin.
 */
#[allow(dead_code)]
#[derive(Serialize, Deserialize, Debug)]
pub enum RegionalAdminMessage {
    PumpExpense {
        pump_address: String,
        expense: Expense,
    },
}

/*
 * Messages used in the TCP protocol between Company and RegionalAdmin.
 */
#[allow(dead_code)]
#[derive(Serialize, Deserialize, Debug)]
pub enum CompanyMessage {
    PaymentProcessed {
        pump_address: String,
        expense: Expense,
    },
}

/*-------------------PUMP MESSAGES------------------------------- */

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub enum MessagesPump {
    Start,
    RefuelRequest {
        op_code: u32,
        request: FuelRequest,
        card_address: String,
    },
    Expense(Expense),
    SetAddress(SetAddress),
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
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Expense {
    pub company_id: u32,
    pub card_id: u32,
    pub total: u32,
    pub date: String,
}

#[allow(dead_code)]
impl Expense {
    pub fn new(company_id: u32, card_id: u32, total: u32, date: String) -> Self {
        Self {
            company_id,
            card_id,
            total,
            date,
        }
    }
}
impl Message for Expense {
    type Result = bool;
}

#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub struct SetAddress {
    pub address: String,
}

impl Message for SetAddress {
    type Result = ();
}
/*
#[allow(dead_code)]
#[derive(Debug)]
pub struct RegisterPump<T> {
    pub pump_address: Addr<T>,
}

// Message for Pump to connect with Regional Admin
impl<T: 'static + Actor> Message for RegisterPump {
    type Result = ();
} */
