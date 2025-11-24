use crate::company::CompanyHandler;
use crate::regional::RegionalAdminHandler;
use crate::registry::RegistryActor;
use actix::prelude::*;
use tokio::io::AsyncBufReadExt;
use tokio::net::TcpListener;

#[allow(dead_code)]
pub struct Server {
    address: String,
    registry: Addr<RegistryActor>,
}

impl Server {
    pub fn new(addr: &str) -> Self {
        let registry = RegistryActor::new().start();

        Server {
            address: addr.to_string(),
            registry,
        }
    }

    pub async fn start_listener(self) {
        println!("[SERVER] Escuchando en {}", self.address);

        let listener = TcpListener::bind(&self.address)
            .await
            .expect("[SERVER] ERROR al bindear");

        loop {
            match listener.accept().await {
                Ok((stream, addr)) => {
                    println!("[SERVER] Conexión entrante de {}", addr);

                    let registry = self.registry.clone();

                    actix_rt::spawn(async move {
                        // leo la primera línea para saber qué tipo de conexion es
                        let mut reader = tokio::io::BufReader::new(stream);
                        let mut first_line = String::new();

                        if reader.read_line(&mut first_line).await.is_err() {
                            println!("Error leyendo tipo de cliente");
                            return;
                        }

                        let parts: Vec<&str> = first_line.split_whitespace().collect();
                        if parts.len() < 2 {
                            println!("Conexión inválida, faltó ID");
                            return;
                        }
                        let connect_type = parts[0];
                        let id = parts[1].to_string();

                        let stream = reader.into_inner();

                        match connect_type {
                            "COMPANY" => {
                                CompanyHandler::create(|ctx| {
                                    CompanyHandler::new(stream, ctx, registry.clone(), id)
                                });
                            }

                            "REGIONAL" => {
                                RegionalAdminHandler::create(|ctx| {
                                    RegionalAdminHandler::new(stream, ctx, registry.clone(), id)
                                });
                            }

                            _ => {
                                println!("Tipo desconocido: {}", connect_type);
                            }
                        }
                    });
                }

                Err(e) => {
                    eprintln!("[SERVER] Error aceptando conexión: {}", e);
                }
            }
        }
    }
}
