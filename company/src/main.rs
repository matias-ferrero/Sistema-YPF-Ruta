use common::constants::ADRESS_COMPANY;
use company::server::Server;

#[actix_rt::main]
async fn main() {
    println!("[SERVER] Iniciando sistema...");
    let server = Server::new(ADRESS_COMPANY);

    println!("[SERVER] Listener iniciado. Press Ctrl+C to stop.");
    actix_rt::spawn(async move {
        server.start_listener().await;
    });

    tokio::signal::ctrl_c().await.unwrap();
    println!("\n[SERVER] Cerrando servidor!");
}
