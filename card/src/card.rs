use actix::{Actor, Context, Handler};
use common::message::{FuelRequest, GasPumpYPFMessage, MsgType};
use std::io::Result;

use crate::card_tcp_protocol::CardTCPProtocol;

#[allow(dead_code)]
pub struct Card {
    company_id: u32,
    card_id: u32,
    card_address: String,
    card_tcp_protocol: CardTCPProtocol,
}

impl Card {
    pub fn new(company_id: u32, card_id: u32, gas_pump_addr: &str) -> Result<Self> {
        println!("Connecting to gas pump at {}", gas_pump_addr);
        let card_tcp_protocol = CardTCPProtocol::new(gas_pump_addr)?;
        println!("CONNECTED!");

        Ok(Self {
            company_id,
            card_id,
            card_address: format!("{}:{}", "127.0.0.1", card_id + 20000),
            card_tcp_protocol,
        })
    }
}

impl Actor for Card {
    type Context = Context<Self>;
}

impl Handler<FuelRequest> for Card {
    type Result = ();

    fn handle(&mut self, request: FuelRequest, _ctx: &mut Self::Context) -> Self::Result {
        let msg = GasPumpYPFMessage::RefuelRequest {
            msg_type: MsgType::RefuelRequest,
            request,
            card_address: self.card_address.clone(),
        };

        match self.card_tcp_protocol.send(&msg) {
            Ok(response) => {
                println!("Received response from gas pump: {}", response);
            }
            Err(e) => {
                println!("Failed to send message to gas pump: {}", e);
            }
        }
    }
}
