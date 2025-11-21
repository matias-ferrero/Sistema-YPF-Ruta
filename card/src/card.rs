use actix::{Actor, AsyncContext, Context, Handler};
use common::message::{FuelComplete, FuelRequest, GasPumpYPFMessage, MsgType};
use common::tcp_protocol::TCPProtocol;
use std::io::Result;
use std::thread;
use tokio::sync::mpsc;

#[allow(dead_code)]
pub struct Card {
    company_id: u32,
    card_id: u32,
    card_address: String,
    tcp_protocol: TCPProtocol,
    fuel_complete_sender: mpsc::UnboundedSender<FuelComplete>,
}

impl Card {
    pub fn new( 
        company_id: u32,
        card_id: u32,
        gas_pump_addr: &str,
        fuel_complete_sender: mpsc::UnboundedSender<FuelComplete>,
    ) -> Result<Self> {
        let tcp_protocol = TCPProtocol::new(gas_pump_addr)?;

        Ok(Self {
            company_id,
            card_id,
            card_address: format!("{}:{}", "127.0.0.1", card_id + 20000),
            tcp_protocol,
            fuel_complete_sender,
        })
    }

    pub fn start_listener(&mut self, ctx: &mut Context<Self>) -> Result<()> {
        let mut tcp_protocol_clone = self.tcp_protocol.try_clone()?;
        let card_addr_clone = ctx.address();

        thread::spawn(move || loop {
            match tcp_protocol_clone.receive_msg_type() {
                Ok(msg_type) => match msg_type {
                    MsgType::FuelComplete => match tcp_protocol_clone.receive_msg::<GasPumpYPFMessage>()
                    {
                        Ok(GasPumpYPFMessage::FuelComplete { request, success }) => {
                            let fuel_complete = FuelComplete { request, success };
                            card_addr_clone.do_send(fuel_complete);
                        }
                        _ => eprintln!("Unexpected message format for FuelComplete"),
                    },
                    _ => eprintln!("Unexpected MsgType received"),
                },
                Err(e) => {
                    eprintln!("Error receiving message: {}", e);
                    break;
                }
            }
        });

        Ok(())
    }
}

impl Actor for Card {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        if let Err(e) = self.start_listener(ctx) {
            eprintln!("Failed to start listener: {}", e);
        }
    }
}

impl Handler<FuelRequest> for Card {
    type Result = ();

    fn handle(&mut self, request: FuelRequest, _ctx: &mut Self::Context) -> Self::Result {
        let msg = GasPumpYPFMessage::FuelRequest {
            request,
            card_address: self.card_address.clone(),
        };

        match self.tcp_protocol.send(MsgType::FuelRequest, &msg) {
            Ok(()) => {
                println!("Gas pump acknowledged request");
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
