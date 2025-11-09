use crate::message::{NotifyAvailability, Start};
use crate::pump::Pump;
use actix::{Actor, Addr};
use std::{env, process};

pub mod message;
pub mod pump;

fn parse_args() -> u32 {
    let args: Vec<String> = env::args().collect();

    if args.len() != 2 {
        eprintln!("Wrong program call. Usage is: {} <id>", args[0]);
        process::exit(1);
    }

    match args[1].parse::<u32>() {
        Ok(id) => id,
        Err(_) => {
            eprintln!("Error: <id> must be a positive integer.");
            process::exit(1);
        }
    }
}

async fn run(pump: Addr<Pump>) {
    // Start the Pump actor
    pump.send(Start).await.unwrap();

    // Notify availability
    //pump.send(NotifyAvailability).await.unwrap();
}

#[actix_rt::main]
async fn main() {
    let id = parse_args();

    println!("Starting Pump with ID: {}", id);

    let pump = Pump::new().start();

    run(pump).await;
}
