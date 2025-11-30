use log::error;
use std::env;
pub mod connection_actor;
pub mod message;
pub mod regional_admin;
use actix::Actor;

use common::constants::{ADDRESS_REGIONAL_ADMIN, REGIONAL_ADMIN_PORT};
use common::{crash_info, election_info, leader_info};

use crate::regional_admin::RegionalAdmin;

#[actix_rt::main]
async fn main() {
    env_logger::init();

    let args: Vec<String> = env::args().collect();

    if args.len() != 2 {
        crash_info!("❌ Uso: regional_admin <regional_id>");
        return;
    }

    let regional_id: u32 = match args[1].parse() {
        Ok(id) => id,
        Err(_) => {
            crash_info!("❌ Error: Regional ID must be a valid number");
            return;
        }
    };

    let port = REGIONAL_ADMIN_PORT;
    let listen_addr = format!("{}{}", ADDRESS_REGIONAL_ADMIN, port);

    election_info!(
        "🚀 Iniciando RegionalAdmin {} en {}",
        regional_id,
        listen_addr
    );

    // 1. Instanciar el actor con la dirección que necesita
    let reg_admin = RegionalAdmin::new(regional_id, listen_addr.clone());

    // 2. Iniciar el actor. Esto llama a `started()` internamente,
    // que iniciará el listener de pumps y la conexión a Company Leader.
    let _ = reg_admin.start();

    leader_info!(
        "🎯 RegionalAdmin {} system running. Press Ctrl+C to stop.",
        regional_id
    );
    tokio::signal::ctrl_c().await.unwrap();
    crash_info!("🛑 Shutting down RegionalAdmin {} system.", regional_id);
}
