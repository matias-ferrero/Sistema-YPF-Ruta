use actix::Message;
use actix::{Actor, Context, Handler};
use common::message::{SendMessageToCompany, ServiceStationYPFMessage};
use std::{
    io::{Read, Write},
    net::TcpStream,
};
use tokio::net::UdpSocket;

#[allow(dead_code)]
pub struct Card {
    company_id: u32,
    card_id: u32,
    company_address: String, // replace Addr<CompanyHandler> with a TCP address
    terminal_ypf_address: String, // replace Addr<TerminalYPF> with a TCP address
    tcp_connection: Option<TcpStream>, // Add an optional TCP connection
}

impl Card {
    pub fn new(
        company_id: u32,
        card_id: u32,
        company_address: String,
        terminal_ypf_address: String,
    ) -> Self {
        Self {
            company_id,
            card_id,
            company_address,
            terminal_ypf_address,
            tcp_connection: None,
        }
    }

    pub async fn log_and_send_response(
        socket: &UdpSocket,
        msg: &[u8],
        address: &str,
    ) -> std::io::Result<()> {
        match socket.send_to(msg, address).await {
            Ok(_) => Ok(()),
            Err(e) => {
                println!("Failed to send response to {}: {}", address, e);
                Err(e)
            }
        }
    }
}

impl Actor for Card {
    type Context = Context<Self>;
}

impl Handler<ServiceStationYPFMessage> for Card {
    type Result = ();

    fn handle(&mut self, msg: ServiceStationYPFMessage, _ctx: &mut Self::Context) -> Self::Result {
        let terminal_ypf_address = self.terminal_ypf_address.clone();
        tokio::spawn(async move {
            let socket = match UdpSocket::bind("0.0.0.0:0").await {
                Ok(socket) => socket,
                Err(e) => {
                    println!("Failed to bind UDP socket: {}", e);
                    return;
                }
            };

            if let Ok(serialized) = serde_json::to_vec(&msg) {
                if let Err(e) =
                    Card::log_and_send_response(&socket, &serialized, &terminal_ypf_address).await
                {
                    println!("Failed to send message to {}: {}", terminal_ypf_address, e);
                } else {
                    println!("Message sent to TerminalYPF at {}", terminal_ypf_address);
                }
            } else {
                println!("Failed to serialize message to TerminalYPF");
            }
        });
    }
}

impl Handler<SendMessageToCompany> for Card {
    type Result = Result<u32, String>;

    fn handle(&mut self, msg: SendMessageToCompany, _ctx: &mut Context<Self>) -> Self::Result {
        let mut stream = TcpStream::connect(&self.company_address)
            .map_err(|e| format!("Failed to connect to CompanyHandler: {}", e))?;

        println!("Connected to CompanyHandler at {}", self.company_address);

        // Serialize and send the message
        let serialized = serde_json::to_string(&msg)
            .map_err(|e| format!("Failed to serialize message: {}", e))?;
        stream
            .write_all(serialized.as_bytes())
            .map_err(|e| format!("Failed to send serialized message: {}", e))?;

        // Read the response as plain text (company currently sends a numeric string)
        let mut buffer = [0; 512];
        let bytes_read = stream
            .read(&mut buffer)
            .map_err(|e| format!("Failed to read response: {}", e))?;
        let response_str = String::from_utf8_lossy(&buffer[..bytes_read]);

        let limit: u32 = response_str
            .trim()
            .parse()
            .map_err(|e| format!("Failed to parse response as u32: {}", e))?;

        Ok(limit)
    }
}
