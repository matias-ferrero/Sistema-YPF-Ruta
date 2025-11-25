use common::constants::{COMPANY_LEADER_PORT, LOCALHOST};
use company::server::Server;
use log::info;

#[actix_rt::main]
async fn main() {
    env_logger::init();
    info!("[SERVER] Starting system...");
    let server = Server::new(format!("{}:{}", LOCALHOST, COMPANY_LEADER_PORT).as_str());
    info!("[SERVER] Listener initializated. Press Ctrl+C to stop.");

    actix_rt::spawn(async move {
        server.start_listener().await;
    });

    tokio::signal::ctrl_c().await.unwrap();
    info!("\n[SERVER] Closing server!");
}
