use std::env;
use log::{debug, error};

mod card;
mod card_client;
mod message;
use card_client::CardClient;

#[actix_rt::main]
async fn main() {
    env_logger::init();
    
    let args: Vec<String> = env::args().collect();
    if args.len() != 3 {
        error!("Usage: cargo run --package card --bin card <company_id> <card_id>");
        return;
    }

    let company_id: u32 = match args[1].parse() {
        Ok(id) => id,
        Err(_) => {
            error!("Error: Company ID must be a valid number");
            return;
        }
    };

    let card_id: u32 = match args[2].parse() {
        Ok(id) => id,
        Err(_) => {
            error!("Error: Card ID must be a valid number");
            return;
        }
    };

    let card_client = CardClient::new(company_id, card_id);
    match card_client.run().await {
        Ok(()) => (),
        Err(e) => debug!("ERROR: {}", e),
    }
}
