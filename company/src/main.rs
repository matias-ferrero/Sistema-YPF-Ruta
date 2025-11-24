use common::constants::{COMPANY_LEADER_PORT, LOCALHOST};
use company::server::Server;

#[actix_rt::main]
async fn main() {
    println!("[SERVER] Iniciando sistema...");

    let server = Server::new(format!("{}:{}", LOCALHOST, COMPANY_LEADER_PORT).as_str());

    println!("[SERVER] Listener iniciado. Press Ctrl+C to stop.");

    actix_rt::spawn(async move {
        server.start_listener().await;
    });

    tokio::signal::ctrl_c().await.unwrap();
    println!("\n[SERVER] Cerrando servidor!");
}
