use actix::Message;
use common::message::Expense;
use serde::{Deserialize, Serialize};

/*
----------------------------------------------
                ACTOR MESSAGES
----------------------------------------------
*/

#[allow(dead_code)]
#[derive(Message, Clone, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub struct PumpExpense {
    pub pump_address: String,
    pub expense: Expense,
}

impl PumpExpense {
    pub fn new(pump_address: String, expense: Expense) -> Self {
        Self {
            pump_address,
            expense,
        }
    }
}

#[allow(dead_code)]
#[derive(Message, Clone, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub struct CompanyPaymentProcessed {
    pub gas_pump_address: String,
    pub expense: Expense,
}

impl CompanyPaymentProcessed {
    pub fn new(gas_pump_address: String, expense: Expense) -> Self {
        Self {
            gas_pump_address,
            expense,
        }
    }
}
