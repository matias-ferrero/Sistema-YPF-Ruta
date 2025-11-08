use crate::message::{CompanyHandlerMessage, TerminalYPFMessage};
use actix::{Actor, Context, Handler};
use std::net::TcpStream;

#[allow(dead_code)]
pub struct Card {
    card_id: u32,
    company_id: u32,
    company_address: String, // replace Addr<CompanyHandler> with a TCP address
    terminal_ypf_address: String, // replace Addr<TerminalYPF> with a TCP address
    tcp_connection: Option<TcpStream>, // Add an optional TCP connection
}

impl Card {
    pub fn new(
        card_id: u32,
        company_id: u32,
        company_address: String,
        terminal_ypf_address: String,
    ) -> Self {
        Self {
            card_id,
            company_id,
            company_address,
            terminal_ypf_address,
            tcp_connection: None, // Initialize the optional TCP connection as None
        }
    } // Close the impl Card block
}
// Implement the Actor trait for Card
impl Actor for Card {
    type Context = Context<Self>;
}

impl Handler<CompanyHandlerMessage> for Card {
    type Result = ();

    fn handle(&mut self, msg: CompanyHandlerMessage, _ctx: &mut Self::Context) {
        match msg {
            CompanyHandlerMessage::IniciarOperacion => {
                println!("Processing IniciarOperacion");
            }
        }
    }
}

impl Handler<TerminalYPFMessage> for Card {
    type Result = ();

    fn handle(&mut self, msg: TerminalYPFMessage, _ctx: &mut Self::Context) {
        match msg {
            TerminalYPFMessage::CargarNafta {
                litros,
                codigo_operacion,
                id_empresa,
                id_tarjeta,
                limite,
            } => {
                println!(
                    "Processing CargarNafta with {} litros, codigo_operacion: {}, id_empresa: {}, id_tarjeta: {}, limite: {}",
                    litros, codigo_operacion, id_empresa, id_tarjeta, limite
                );
                // TODO logic
            }
        }
    }
}
