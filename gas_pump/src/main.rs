use crate::message::Start;
use crate::pump::Pump;
use actix::{Actor, Addr};
use std::{
    env, process,
    sync::{Arc, Mutex, RwLock},
};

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

//TODO Check better ways to do the vector of adress
#[actix_rt::main]
async fn main() {
    // Parse arguments
    let id = parse_args();
    println!("Starting pumps with ID: {}", id);

    // Create a shared list of pumps
    let shared_pumps = Arc::new(Mutex::new(Vec::new()));

    // Start 10 Pump actors
    const NUM_PUMPS: usize = 10;
    for i in 0..NUM_PUMPS {
        let pump = Pump::new(shared_pumps.clone()).start();
        if let Err(e) = pump.send(Start).await {
            eprintln!("Failed to send Start message to pump {}: {:?}", i + 1, e);
        }
    }

    // Print all pump addresses
    let pumps = shared_pumps.lock().unwrap();
    println!("All running pumps:");
    for (i, pump) in pumps.iter().enumerate() {
        println!("Pump {}: {:?}", i + 1, pump);
    }
}
