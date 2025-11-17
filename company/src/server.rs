use actix::prelude::*;
use tokio::net::TcpListener;

use crate::company::CompanyHandler;

#[allow(dead_code)]
pub struct Server {
    address: String,
    // companies: HashMap<String, Addr<CompanyHandler>>, // posible mapa empresas
    // regs_admins: Hashmap<String, Addr<RegAdminHandler>>, // posible mapa admins
}

impl Server {
    pub fn new(addr: &str) -> Self {
        Server {
            address: addr.to_string(),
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

                    CompanyHandler::create(move |ctx| CompanyHandler::new(stream, ctx));

                    // let actor = CompanyHandler::new(stream);
                    // let addr = actor.start();

                    // TODO: pensar
                    // si hago un HashMap global guardando las addreses de
                    // cada actor para notificarle cosas ?? me sirve?
                }

                Err(e) => {
                    eprintln!("[SERVER] Error aceptando conexión: {}", e);
                }
            }
        }
    }
}
