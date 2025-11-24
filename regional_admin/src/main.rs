use log::{debug};
pub mod regional_admin;
pub mod message;
use actix::Actor;

// Importaciones necesarias de tu proyecto (ajusta los paths si es necesario)
use crate::regional_admin::RegionalAdmin;

#[actix_rt::main]
async fn main() {
    env_logger::init();
    // 1. Crea el sistema de actores Actix.
    use common::constants::{ADDRESS_REGIONAL_ADMIN, REGIONAL_ADMIN_PORT};

    let listen_addr = format!("{}{}", ADDRESS_REGIONAL_ADMIN, REGIONAL_ADMIN_PORT);

    println!("Iniciando RegionalAdmin en {}", listen_addr);

    // 1. Instanciar el actor con la dirección que necesita
    let reg_admin = RegionalAdmin::new(listen_addr.clone());

    // 2. Iniciar el actor. Esto llama a `started()` internamente.
    let _ = reg_admin.start();

    debug!("Actix system running. Press Ctrl+C to stop.");
    tokio::signal::ctrl_c().await.unwrap();
    debug!("Shutting down Actix system.");
}
