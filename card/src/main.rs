use crate::message::SendMessageToCompany;
use actix::Actor;
use common::constants::ADRESS_COMPANY;
use common::constants::ADRESS_TERMINAL;
use std::env;
use std::io::{self, Write};

// Import the Card actor and messages
mod card;
mod message;
use card::Card;
use message::TerminalYPFMessage;

#[actix_rt::main]
async fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 3 {
        eprintln!("Usage: cargo run tarjeta <id_empresa> <id_tarjeta>");
        return;
    }

    let id_empresa: u32 = args[1].parse().expect("ID Empresa must be a number");
    let id_tarjeta: u32 = args[2].parse().expect("ID Tarjeta must be a number");

    // Start the Card actor
    let additional_arg1 = ADRESS_COMPANY; // TODO replace with actual addres
    let additional_arg2 = ADRESS_TERMINAL; //TODO replace with actual addres
    let card = Card::new(
        id_tarjeta,
        id_empresa,
        additional_arg1.to_string(),
        additional_arg2.to_string(),
    )
    .start();
    println!("Card actor started.");

    loop {
        let new_limit: u32 = match card.send(SendMessageToCompany).await {
            Ok(Ok(limit)) => {
                println!("Limit received from CompanyHandler: {}", limit);
                limit
            }
            Ok(Err(error)) => {
                println!(
                    "Failed to get limit from CompanyHandler: {}. Using default limit of 5000.",
                    error
                );
                5000
            }
            Err(error) => {
                println!(
                    "Failed to send message to Card actor: {}. Using default limit of 5000.",
                    error
                );
                5000
            }
        };

        println!("Limite recibido: {:?}", new_limit);

        print!("Enter litros: ");
        io::stdout().flush().unwrap();
        let mut litros = String::new();
        if io::stdin().read_line(&mut litros).is_err() {
            println!("Failed to read litros. Exiting...");
            break;
        }
        let litros: u32 = match litros.trim().parse() {
            Ok(value) => value,
            Err(_) => {
                println!("Invalid litros value. Exiting...");
                break;
            }
        };

        // Send a message to the TerminalYPF actor
        card.do_send(TerminalYPFMessage::CargarNafta {
            id_empresa: id_empresa as u32,
            codigo_operacion: 123, // Replace with actual operation code
            id_tarjeta,
            limite: new_limit,
            litros,
        });
        //quisiera quedarme esperando a mj del surtidor con el gasto
    }
}
