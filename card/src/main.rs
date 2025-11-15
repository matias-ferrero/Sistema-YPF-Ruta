use std::env;

mod card;
mod card_client;
use card_client::CardClient;

#[actix_rt::main]
async fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 4 {
        eprintln!("Usage: cargo run --package card --bin card <company_id> <card_id> <address>");
        return;
    }

    let company_id: u32 = args[1].parse().expect("ID Empresa must be a number");
    let card_id: u32 = args[2].parse().expect("ID Tarjeta must be a number");
    let address: String = args[3].clone();

    let card_client = CardClient::new(company_id, card_id);
    match card_client.run(&address).await {
        Ok(()) => (),
        Err(e) => eprintln!("ERROR: {}", e),
    }
}
