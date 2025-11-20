use actix::Actor;
use common::constants::ADRESS_SERVICE_STATION;
use common::message::FuelRequest;
use std::io::{Error, ErrorKind, Result, Write, stdin, stdout};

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
        let gas_pump_addr = self.choose_gas_pump()?;
        println!("Gas pump chosen: {:?}", gas_pump_addr);

        let card = Card::new(self.company_id, self.card_id, &gas_pump_addr)?;
        let card_addr = card.start();
        println!("Card actor started.");

        loop {
            let liters: u32 = self.choose_liters_to_load()?;
            println!("Liters to load: {:?}", liters);
            self.send_refuel_request(&card_addr, liters);
            // TODO: esperar la carga.
        }
    }

    fn choose_gas_pump(&self) -> Result<String> {
        // TODO: elegir un surtidor desde una lista de surtidores disponibles.
        return Ok(ADRESS_SERVICE_STATION.to_string());
    }

    fn choose_liters_to_load(&self) -> Result<u32> {
        print!("Enter liters to load: ");
        stdout().flush()?;
        let mut liters = String::new();
        stdin().read_line(&mut liters)?;
        let liters: u32 = liters
            .trim()
            .parse()
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "Invalid liters value entered"))?;
        Ok(liters)
    }

    fn send_refuel_request(&self, card_addr: &actix::Addr<Card>, liters: u32) {
        card_addr.do_send(FuelRequest::new(self.company_id, self.card_id, liters));
    }
}
