use actix::Actor;
use common::constants::ADRESS_COMPANY;
use common::constants::ADRESS_SERVICE_ESTATION;
use common::constants::OpCodes;
use common::message::FuelRequest;
use common::message::SendMessageToCompany;
use common::message::ServiceStationYPFMessage;
use std::io::{self, Result, Write};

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

    pub async fn run(&self) -> Result<()> {
        let card = Card::new(
            self.company_id,
            self.card_id,
            ADRESS_COMPANY.to_string(),
            ADRESS_SERVICE_ESTATION.to_string(),
        );
        let card_addr = card.start();
        println!("Card actor started.");

        loop {
            let new_limit: u32 = self.get_limit_from_company(&card_addr).await;
            println!("Limite recibido: {:?}", new_limit);

            let litros: u32 = self.get_liters_to_load()?;
            println!("Litros a cargar: {:?}", litros);

            self.send_refuel_request(&card_addr, new_limit, litros)?;
        }
    }

    async fn get_limit_from_company(&self, card_addr: &actix::Addr<Card>) -> u32 {
        let new_limit = match card_addr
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
        };
        new_limit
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

    fn send_refuel_request(
        &self,
        card_addr: &actix::Addr<Card>,
        limit: u32,
        liters: u32,
    ) -> Result<()> {
        card_addr.do_send(ServiceStationYPFMessage::RefuelRequest {
            op_code: OpCodes::RefuelRequest as u32,
            request: FuelRequest::new(self.company_id, self.card_id, liters, limit),
            card_address: ADRESS_SERVICE_ESTATION.to_string(),
        });
        Ok(())
    }
}
