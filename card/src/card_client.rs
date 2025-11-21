use actix::Actor;
use common::constants::ADDRESS_COMPANY;
use common::constants::OpCodes;
use common::message::FuelRequest;
use common::message::SendMessageToCompany;
use common::message::ServiceStationYPFMessage;
use std::io::{self, Result, Write};
use tokio::net::UdpSocket;

use crate::card::Card;

pub struct CardClient {
    company_id: u32,
    card_id: u32,
}

impl CardClient {
    pub fn new(company_id: u32, card_id: u32) -> Self {
        Self {
            company_id,
            card_id,
        }
    }

    pub async fn run(&self, address: &str) -> Result<()> {
        let card = Card::new(
            self.company_id,
            self.card_id,
            ADDRESS_COMPANY.to_string(),
            address.to_string(),
        );
        let card_addr = card.start();
        println!("Card actor started.");

        loop {
            let new_limit: u32 = self.get_limit_from_company(&card_addr).await;
            println!("Limite recibido: {:?}", new_limit);

            let litros: u32 = self.get_liters_to_load()?;
            println!("Litros a cargar: {:?}", litros);

            self.send_refuel_request(&card_addr, litros, address)
                .await?;

            //receive response from incognito address
        }
    }

    async fn get_limit_from_company(&self, card_addr: &actix::Addr<Card>) -> u32 {
        match card_addr
            .send(SendMessageToCompany::GetLimit {
                op_code: OpCodes::GetLimit as u32,
                card_id: self.card_id,
            })
            .await
        {
            Ok(Ok(limit)) => {
                println!("Limit received from CompanyHandler: {}", limit);
                limit
            }
            Ok(Err(error)) => {
                println!(
                    "Failed to get limit from CompanyHandler: {}. Using default limit of 5000.",
                    error
                );
                5000
            }
            Err(error) => {
                println!(
                    "Failed to send message to Card actor: {}. Using default limit of 5000.",
                    error
                );
                5000
            }
        }
    }

    fn get_liters_to_load(&self) -> Result<u32> {
        print!("Enter litros to load: ");
        io::stdout().flush()?;
        let mut litros = String::new();
        io::stdin().read_line(&mut litros)?;
        let litros: u32 = litros.trim().parse().map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "Invalid litros value entered")
        })?;
        Ok(litros)
    }

    async fn send_refuel_request(
        &self,
        _card_addr: &actix::Addr<Card>, // No longer used for UDP
        liters: u32,
        card_address: &str,
    ) -> Result<()> {
        println!(
            "Sending RefuelRequest to leader pump at {}: liters={}",
            card_address, liters
        );

        let socket = UdpSocket::bind("0.0.0.0:0").await?;
        let message = ServiceStationYPFMessage::RefuelRequest {
            op_code: OpCodes::RefuelRequest as u32,
            request: FuelRequest::new(self.company_id, self.card_id, liters),
            card_address: card_address.to_string(),
        };

        let serialized = serde_json::to_vec(&message)?;
        Self::log_and_send_response(&socket, &serialized, card_address).await?;

        Ok(())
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
