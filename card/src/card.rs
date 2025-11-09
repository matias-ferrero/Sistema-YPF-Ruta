use crate::message::{SendMessageToCompany, TerminalYPFMessage};
use actix::{Actor, Context, Handler};
use std::{
    io::{Read, Write},
    net::TcpStream,
};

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
    }
}
// Implement the Actor trait for Card
impl Actor for Card {
    type Context = Context<Self>;
}

impl Handler<TerminalYPFMessage> for Card {
    type Result = ();

    fn handle(&mut self, msg: TerminalYPFMessage, _ctx: &mut Self::Context) {
        match TcpStream::connect(&self.terminal_ypf_address) {
            Ok(mut stream) => {
                println!("Connected to TerminalYPF at {}", self.terminal_ypf_address);

                match msg {
                    TerminalYPFMessage::CargarNafta {
                        litros,
                        codigo_operacion,
                        id_empresa,
                        id_tarjeta,
                        limite,
                    } => {
                        // Construct the message to send
                        let message = format!(
                            "CargarNafta:{}:{}:{}:{}:{}",
                            litros, codigo_operacion, id_empresa, id_tarjeta, limite
                        );
                        if let Err(e) = stream.write_all(message.as_bytes()) {
                            println!("Failed to send message: {}", e);
                            return;
                        }

                        // Read the response
                        let mut buffer = [0; 512];
                        match stream.read(&mut buffer) {
                            Ok(bytes_read) => {
                                let response = String::from_utf8_lossy(&buffer[..bytes_read]);
                                println!("Received response: {}", response);
                            }
                            Err(e) => {
                                println!("Failed to read response: {}", e);
                            }
                        }
                    }
                }
            }
            Err(e) => {
                println!("Failed to connect to TerminalYPF: {}", e);
            }
        }
    }
}

impl Handler<SendMessageToCompany> for Card {
    type Result = Result<u32, String>;

    fn handle(&mut self, _msg: SendMessageToCompany, _ctx: &mut Context<Self>) -> Self::Result {
        match TcpStream::connect(&self.company_address) {
            Ok(mut stream) => {
                println!("Connected to CompanyHandler at {}", self.company_address);

                // Send a message to the CompanyHandler
                let message = b"IniciarOperacion";
                stream.write_all(message).map_err(|e| e.to_string())?;

                // Read the response
                let mut buffer = [0; 512];
                let bytes_read = stream.read(&mut buffer).map_err(|e| e.to_string())?;
                let response = String::from_utf8_lossy(&buffer[..bytes_read]);

                // Parse the response as an integer
                response
                    .trim()
                    .parse::<u32>()
                    .map_err(|e| format!("Failed to parse response: {}", e))
            }
            Err(e) => Err(format!("Failed to connect to CompanyHandler: {}", e)),
        }
    }
}
