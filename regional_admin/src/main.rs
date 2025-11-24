use log::{debug, error};
use std::env;
pub mod message;
pub mod regional_admin;
use actix::Actor;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use common::constants::{ADDRESS_REGIONAL_ADMIN, REGIONAL_ADMIN_PORT};
use common::constants::{COMPANY_LEADER_PORT, LOCALHOST};

use crate::regional_admin::RegionalAdmin;

#[actix_rt::main]
async fn main() {
    env_logger::init();

    let args: Vec<String> = env::args().collect();

    if args.len() != 2 {
        eprintln!("Uso: regional_admin <regional_id>");
        return;
    }

    let regional_id: u32 = match args[1].parse() {
        Ok(id) => id,
        Err(_) => {
            error!("Error: Company ID must be a valid number");
            return;
        }
    };
    let addr = format!("{}:{}", LOCALHOST, COMPANY_LEADER_PORT);

    println!("[REG ADMIN] Conectandose a {}", addr);

    let stream = match TcpStream::connect(addr).await {
        Ok(s) => {
            println!("[REG ADMIN] Conectado!");
            s
        }
        Err(e) => {
            eprintln!("[REG ADMIN] Error al conectar: {}", e);
            return;
        }
    };

    // split de stream en reader + writer
    let (reader, mut writer) = stream.into_split();
    //let mut reader = BufReader::new(reader);

    // primero se envia solo el msj "REGIONAL"
    // luego se envia el regional_id
    let msg = format!("REGIONAL {}\n", regional_id);
    writer.write_all(msg.as_bytes()).await.unwrap();
    writer.flush().await.unwrap();


    let port = REGIONAL_ADMIN_PORT + regional_id;
    let listen_addr = format!("{}{}", ADDRESS_REGIONAL_ADMIN, port);

    println!("Iniciando RegionalAdmin en {}", listen_addr);

    // 1. Instanciar el actor con la dirección que necesita
    let reg_admin = RegionalAdmin::new(listen_addr.clone(), regional_id, writer, reader);

    // 2. Iniciar el actor. Esto llama a `started()` internamente.
    let _ = reg_admin.start();

    debug!("Actix system running. Press Ctrl+C to stop.");
    tokio::signal::ctrl_c().await.unwrap();
    debug!("Shutting down Actix system.");

    println!("[REG ADMIN] Enviado regional_id inicial: {}", regional_id);
    println!("[REG ADMIN] Esperando mensajes del servidor...");
}
