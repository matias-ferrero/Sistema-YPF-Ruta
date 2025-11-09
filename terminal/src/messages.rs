use actix::Message;
use serde::{Deserialize, Serialize};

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

#[derive(Serialize, Deserialize)]
pub enum TerminalYPFMessage {
    CargarNafta {
        codigo_operacion: u32,
        id_empresa: u32,
        id_tarjeta: u32,
        litros: u32,
        limite: u32,
    },
}

impl Message for TerminalYPFMessage {
    type Result = ();
}
