use crate::pump::Pump;
use actix::Actor;
use common::message::Start;
use log::{debug, error, info};
use std::{
    env, process,
    sync::{Arc, Mutex},
};

pub mod pump;

fn parse_args() -> u32 {
    let args: Vec<String> = env::args().collect();

    if args.len() != 2 {
        error!("Wrong program call. Usage is: {} <id>", args[0]);
        process::exit(1);
    }

    match args[1].parse::<u32>() {
        Ok(id) => id,
        Err(_) => {
            error!("Error: <id> must be a positive integer.");
            process::exit(1);
        }
    }
}

//TODO Check better ways to do the vector of address
#[actix_rt::main]
async fn main() {
    // Parse arguments
    let id = parse_args();
    env_logger::init();
    info!("Starting pumps with ID: {}", id);

    // Create a shared list of pumps
    let shared_pumps = Arc::new(Mutex::new(Vec::new()));
    let leader_assigned = Arc::new(Mutex::new(false)); // Shared flag for leader assignment

    // Start 10 Pump actors
    const NUM_PUMPS: usize = 10;
    for _ in 0..NUM_PUMPS {
        // Use the async spawn helper which can perform setup before creating the actor
        let pump = Pump::spawn_with_setup(shared_pumps.clone(), leader_assigned.clone()).await;
        debug!("Sending Start message to pump...");
        let _ = pump.send(Start {}).await;
    }

    debug!("Actix system running. Press Ctrl+C to stop.");
    tokio::signal::ctrl_c().await.unwrap();
    debug!("Shutting down Actix system.");
}
