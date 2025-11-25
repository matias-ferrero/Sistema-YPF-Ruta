use actix::{Addr, Message};
use common::message::Expense;
use serde::{Deserialize, Serialize};

use crate::connection_actor::RegionalAdminConnectionActor;

/*
----------------------------------------------
                ACTOR MESSAGES
----------------------------------------------
*/

#[allow(dead_code)]
#[derive(Message, Debug, Clone)]
#[rtype(result = "()")]
pub struct PumpExpense {
    pub pump_address: String,
    pub expense: Expense,
    pub connection_actor: Option<Addr<RegionalAdminConnectionActor>>,
}

impl PumpExpense {
    pub fn new(pump_address: String, expense: Expense) -> Self {
        Self {
            pump_address,
            expense,
            connection_actor: None,
        }
    }

    pub fn with_connection(
        pump_address: String,
        expense: Expense,
        connection_actor: Addr<RegionalAdminConnectionActor>,
    ) -> Self {
        Self {
            pump_address,
            expense,
            connection_actor: Some(connection_actor),
        }
    }
}

#[allow(dead_code)]
#[derive(Message, Clone, Serialize, Deserialize, Debug)]
#[rtype(result = "()")]
pub struct CompanyPaymentProcessed {
    pub gas_pump_address: String,
    pub expense: Expense,
    pub accepted: bool,
}

impl CompanyPaymentProcessed {
    pub fn new(gas_pump_address: String, expense: Expense, accepted: bool) -> Self {
        Self {
            gas_pump_address,
            expense,
            accepted,
        }
    }
}

#[allow(dead_code)]
#[derive(Message, Debug)]
#[rtype(result = "()")]
pub struct StoreCompanyConnection {
    pub company_id: u32,
    pub connection: Addr<RegionalAdminConnectionActor>,
}

#[allow(dead_code)]
#[derive(Message, Debug)]
#[rtype(result = "()")]
pub struct PumpConnection {
    pub pump_address: String,
    pub connection: Addr<RegionalAdminConnectionActor>,
}
