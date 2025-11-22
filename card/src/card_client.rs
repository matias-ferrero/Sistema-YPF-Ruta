use actix::{Actor, Addr};
use common::constants::ADDRESS_SERVICE_STATION;
use std::io::{Error, ErrorKind, Result, Write, stdin, stdout};
use tokio::sync::mpsc;

use crate::card::Card;
use crate::message::{FuelComplete, FuelRequest};

/*
 * CardClient:
 *     - Interacts with the user to choose gas pump and liters to load.
 *     - Sends fuel requests to the Card actor.
 *     - Waits for charge completion notifications.
 */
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
        let gas_pump_address = self.choose_gas_pump()?;
        println!("⛽ Gas pump chosen: {:?}", gas_pump_address);

        let (tx, mut rx) = mpsc::unbounded_channel::<FuelComplete>();

        let card = Card::new(self.company_id, self.card_id, &gas_pump_address, tx)?;
        let card_addr = card.start();

        loop {
            let liters: u32 = self.choose_liters_to_load()?;

            self.send_fuel_request(&card_addr, liters);
            self.waiting_for_charge_completion(&mut rx).await;

            let continue_ = self.ask_user_continue()?;
            if !continue_ {
                println!("Exiting Card Client.");
                break;
            }
        }

        Ok(())
    }

    fn choose_gas_pump(&self) -> Result<String> {
        // TODO: Print list of available gas pumps
        print!(
            "Enter gas pump address (default: {}): ",
            ADDRESS_SERVICE_STATION
        );
        stdout().flush()?;
        let mut address = String::new();
        stdin().read_line(&mut address)?;
        let address = address.trim();
        if address.is_empty() {
            Ok(ADDRESS_SERVICE_STATION.to_string())
        } else {
            Ok(address.to_string())
        }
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

    fn send_fuel_request(&self, card_addr: &Addr<Card>, liters: u32) {
        card_addr.do_send(FuelRequest::new(self.company_id, self.card_id, liters));
    }

    async fn waiting_for_charge_completion(&self, rx: &mut mpsc::UnboundedReceiver<FuelComplete>) {
        match rx.recv().await {
            Some(fuel_complete) => {
                if fuel_complete.success {
                    println!(
                        "✅ Charge completed: card_id={}, liters={}",
                        fuel_complete.request.card_id, fuel_complete.request.liters
                    );
                } else {
                    eprintln!(
                        "❌ Charge failed: card_id={}, liters={}",
                        fuel_complete.request.card_id, fuel_complete.request.liters
                    );
                }
            }
            None => {
                eprintln!("Failed to receive charge completion notification");
            }
        }
    }

    fn ask_user_continue(&self) -> Result<bool> {
        print!("Do you want to make another fuel request? (y/n): ");
        stdout().flush()?;
        let mut response = String::new();
        stdin().read_line(&mut response)?;
        let response = response.trim().to_lowercase();
        Ok(response == "y")
    }
}
