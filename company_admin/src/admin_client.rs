use actix::Actor;
use std::io::{Write, stdin, stdout};
use tokio::sync::mpsc;

use crate::admin_actor::{AdminMessage, CompanyAdminActor};

pub struct CompanyAdminClient {
    pub company_id: u32,
}

impl CompanyAdminClient {
    pub fn new(company_id: u32) -> Self {
        Self { company_id }
    }

    pub async fn run(&self) -> std::io::Result<()> {
        let (tx, mut rx) = mpsc::unbounded_channel::<String>();

        let actor = CompanyAdminActor::new(self.company_id, tx);
        let actor_addr = actor.start();

        loop {
            let choice = self.menu()?;
            match choice.as_str() {
                "1" => actor_addr.do_send(AdminMessage::PedirSaldoTotal),
                "2" => {
                    let monto = self.input_number("Monto a cargar: ")?;
                    actor_addr.do_send(AdminMessage::CargarSaldo { monto });
                }
                "3" => {
                    let tarjeta = self.input_string("Tarjeta: ")?;
                    actor_addr.do_send(AdminMessage::ChequearLimite {
                        tarjeta_id: tarjeta,
                    });
                }
                "4" => {
                    let tarjeta = self.input_string("Tarjeta: ")?;
                    let monto = self.input_number("Nuevo saldo: ")?;
                    actor_addr.do_send(AdminMessage::EstablecerSaldoVehiculo {
                        tarjeta_id: tarjeta,
                        monto,
                    });
                }
                "5" => {
                    let fecha = self.input_string("Fecha: ")?;
                    actor_addr.do_send(AdminMessage::VisualizarGastos { fecha });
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
            if let Some(resp) = rx.recv().await {
                println!("=> Respuesta del servidor: ");
                println!("{}", resp);
            } else {
                println!("Error recibiendo respuesta!");
            }
        }

        drop(actor_addr);
        Ok(())
    }

    fn menu(&self) -> std::io::Result<String> {
        println!();
        println!("=== Company Admin ===");
        println!("1. Pedir saldo total");
        println!("2. Cargar saldo");
        println!("3. Chequear límite de tarjeta");
        println!("4. Establecer saldo tarjeta");
        println!("5. Visualizar gastos");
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
