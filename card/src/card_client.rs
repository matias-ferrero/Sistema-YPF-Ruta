use actix::{Actor, Addr};
use common::constants::ADDRESS_SERVICE_STATION;
use log::debug;
use std::io::{Error, ErrorKind, Result, Write, stdin, stdout};
use tokio::sync::mpsc;

use crate::card::Card;
use crate::message::{FuelComplete, FuelRequest};
use common::message::{CardReconnect, GasPumpYPFMessage, GetPendingCardResult, MsgType};
use common::tcp_protocol::TCPProtocol;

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
        if let Some((pump_addr, pending_msg)) = self.check_pending_result_broadcast().await? {
            println!(
                "✅ Resultado pendiente recibido de {}: {:?}",
                pump_addr, pending_msg
            );
            // Aquí podrías decidir si continuar o salir
            return Ok(());
        }

        let gas_pump_address = self.choose_gas_pump()?;
        println!("⛽ Gas pump chosen: {:?}", gas_pump_address);

        // Create card actor and process fuel request
        let (tx, mut rx) = mpsc::unbounded_channel::<FuelComplete>();
        let card = Card::new(self.company_id, self.card_id, &gas_pump_address, tx)?;
        let card_addr = card.start();

        // Reconnect card
        // Process new fuel request
        let liters: u32 = self.choose_liters_to_load()?;
        self.send_fuel_request(&card_addr, liters);
        self.waiting_for_charge_completion(&mut rx).await;

        drop(card_addr);

        Ok(())
    }

    // Remove the check_for_pending_result method since we're using automatic detection

    fn choose_gas_pump(&self) -> Result<String> {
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
                    println!("✅ Charge completed");
                } else {
                    eprintln!("❌ Charge failed");
                }
            }
            None => {
                debug!("Failed to receive charge completion notification");
            }
        }
    }
    async fn check_pending_result_broadcast(&self) -> Result<Option<(String, GasPumpYPFMessage)>> {
        print!("¿Tiene gastos pendientes? (yes/no): ");
        stdout().flush()?;
        let mut answer = String::new();
        stdin().read_line(&mut answer)?;
        let answer = answer.trim().to_lowercase();

        if answer != "yes" {
            return Ok(None);
        }

        print!(
            "Ingrese direcciones de pumps separadas por coma (ej: 127.0.0.1:9001,127.0.0.1:9002): "
        );
        stdout().flush()?;
        let mut pumps_input = String::new();
        stdin().read_line(&mut pumps_input)?;
        let pump_addresses: Vec<String> = pumps_input
            .trim()
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        for pump_addr in pump_addresses {
            println!("Consultando pump {}...", pump_addr);
            if let Ok(_) = TCPProtocol::new(&pump_addr).await {
                let stream = tokio::net::TcpStream::connect(&pump_addr).await?;
                let (mut _reader, mut writer) = stream.into_split();

                TCPProtocol::send_with_writer(
                    &mut writer,
                    MsgType::GetPendingResult,
                    &GetPendingCardResult {
                        card_id: self.card_id,
                    },
                )
                .await?;

                // Espera respuesta del pump
                if let Ok(pending_msg) =
                    TCPProtocol::receive_msg_from_reader::<GasPumpYPFMessage>(&mut _reader).await
                {
                    println!(
                        "📋 Pump {} tiene resultado pendiente para la tarjeta {}: {:?}",
                        pump_addr, self.card_id, pending_msg
                    );
                    return Ok(Some((pump_addr, pending_msg)));
                }
            }
        }
        println!(
            "❌ Ningún pump tiene resultado pendiente para la tarjeta {}",
            self.card_id
        );
        Ok(None)
    }
}
