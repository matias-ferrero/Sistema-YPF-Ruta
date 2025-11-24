use crate::admin_actor::CompanyAdminActor;
use actix::{Actor, System};
use common::constants::{COMPANY_LEADER_PORT, LOCALHOST};
use common::messages_company_admin::*;
use log::info;
use std::io::{Write, stdin, stdout};
use tokio::io::AsyncWriteExt;
use tokio::{net::TcpStream, sync::mpsc};

pub struct CompanyAdminClient {
    pub company_id: u32,
}

impl CompanyAdminClient {
    pub fn new(company_id: u32) -> Self {
        Self { company_id }
    }

    pub async fn run(&self) -> std::io::Result<()> {
        let (tx, mut rx) = mpsc::unbounded_channel::<String>();

        let server_address = format!("{}:{}", LOCALHOST, COMPANY_LEADER_PORT);
        let stream = match TcpStream::connect(&server_address).await {
            Ok(s) => {
                println!("[COMPANY ADMIN] Conectado!");
                s
            }
            Err(e) => {
                info!("Failed to connect to server at {}: {}", server_address, e);
                info!("Terminating program - cannot proceed without server connection");
                System::current().stop();
                std::process::exit(1);
            }
        };

        // split de stream en reader + writer
        let (reader, mut writer) = stream.into_split();
        let id_message = format!("COMPANY {}\n", self.company_id);

        let _ = writer.write_all(id_message.as_bytes()).await;
        let _ = writer.flush().await;

        let actor = CompanyAdminActor::new(writer, reader, self.company_id, tx);
        let actor_addr = actor.start();

        loop {
            let choice = self.menu()?;
            match choice.as_str() {
                "1" => actor_addr.do_send(PedirSaldoTotal),
                "2" => {
                    let monto = self.input_number("Monto a cargar: ")?;
                    actor_addr.do_send(CargarSaldo { monto });
                }
                "3" => {
                    let tarjeta = self.input_string("ID Tarjeta: ")?;
                    actor_addr.do_send(ChequearLimite {
                        tarjeta_id: tarjeta,
                    });
                }
                "4" => {
                    let tarjeta = self.input_string("ID Tarjeta: ")?;
                    let monto = self.input_number("Nuevo saldo: ")?;
                    actor_addr.do_send(EstablecerSaldoVehiculo {
                        tarjeta_id: tarjeta,
                        monto,
                    });
                }
                "5" => {
                    let fecha = self.input_string("Fecha: ")?;
                    actor_addr.do_send(VisualizarGastos { fecha });
                }
                "0" => {
                    println!("Saliendo...");
                    break;
                }
                _ => {
                    println!("Opción inválida");
                    continue;
                }
            }

            // Esperamos la respuesta del actor (desde TCP)
            self.waiting_for_server_response(&mut rx).await;
        }

        drop(actor_addr);
        Ok(())
    }

    async fn waiting_for_server_response(&self, rx: &mut mpsc::UnboundedReceiver<String>) {
        if let Some(resp) = rx.recv().await {
            println!("=> Respuesta del servidor: ");
            println!("{}", resp);
        } else {
            println!("Error recibiendo respuesta!");
        }
    }

    fn menu(&self) -> std::io::Result<String> {
        println!();
        println!("=== Company Admin ===");
        println!("1. Pedir saldo total");
        println!("2. Cargar saldo");
        println!("3. Chequear límite de tarjeta");
        println!("4. Establecer saldo tarjeta");
        println!("5. Visualizar gastos de determinada Fecha");
        println!("0. Salir");

        print!("Opción: ");
        stdout().flush()?;

        let mut s = String::new();
        stdin().read_line(&mut s)?;
        Ok(s.trim().to_string())
    }

    fn input_number(&self, txt: &str) -> std::io::Result<u32> {
        print!("{}", txt);
        stdout().flush()?;
        let mut s = String::new();
        stdin().read_line(&mut s)?;
        Ok(s.trim().parse().unwrap_or(0))
    }

    fn input_string(&self, txt: &str) -> std::io::Result<String> {
        print!("{}", txt);
        stdout().flush()?;
        let mut s = String::new();
        stdin().read_line(&mut s)?;
        Ok(s.trim().to_string())
    }
}
