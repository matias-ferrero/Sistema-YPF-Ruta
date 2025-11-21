use actix::{Actor, Context, Handler};
use common::message::{FuelComplete, FuelRequest, GasPumpYPFMessage, MsgType};
use common::tcp_protocol::TCPProtocol;
use std::io::Result;
use tokio::sync::mpsc;

#[allow(dead_code)]
pub struct Card {
    company_id: u32,
    card_id: u32,
    card_address: String,
    card_tcp_protocol: TCPProtocol,
    fuel_complete_sender: mpsc::UnboundedSender<FuelComplete>,
}

impl Card {
    pub fn new(
        company_id: u32,
        card_id: u32,
        gas_pump_addr: &str,
        fuel_complete_sender: mpsc::UnboundedSender<FuelComplete>,
    ) -> Result<Self> {
        let card_tcp_protocol = TCPProtocol::new(gas_pump_addr)?;

        Ok(Self {
            company_id,
            card_id,
            card_address: format!("{}:{}", "127.0.0.1", card_id + 20000),
            card_tcp_protocol,
            fuel_complete_sender,
        })
    }
}

impl Actor for Card {
    type Context = Context<Self>;
}

impl Handler<FuelRequest> for Card {
    type Result = ();

    fn handle(&mut self, request: FuelRequest, _ctx: &mut Self::Context) -> Self::Result {
        let msg = GasPumpYPFMessage::FuelRequest {
            msg_type: MsgType::FuelRequest,
            request,
            card_address: self.card_address.clone(),
        };

        match self.card_tcp_protocol.send(&msg) {
            Ok(response) => {
                println!("Gas pump acknowledged request: {}", response);
            }
            Err(e) => {
                eprintln!("Failed to send FuelRequest to gas pump: {}", e);
            }
        }
    }
}

impl Handler<FuelComplete> for Card {
    type Result = ();

    fn handle(&mut self, msg: FuelComplete, _ctx: &mut Self::Context) -> Self::Result {
        if let Err(e) = self.fuel_complete_sender.send(msg) {
            eprintln!("Failed to send FuelComplete to CardClient: {}", e);
        } else {
            println!("Sent FuelComplete to CardClient via mpsc channel");
        }
    }
}
