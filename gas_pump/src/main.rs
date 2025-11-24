use crate::pump::Pump;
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
        error!("Wrong program call. Usage is: {} <amount>", args[0]);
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
    let amount = parse_args();
    env_logger::init();
    info!("Starting pumps with {} pumps", amount);

    // Create a shared list of pumps
    let shared_pumps = Arc::new(Mutex::new(Vec::new()));
    let leader_assigned = Arc::new(Mutex::new(false));

    use common::constants::{
        ADDRESS_PUMP_BASE, ADDRESS_REGIONAL_ADMIN, PUMP_BASE_PORT, REGIONAL_ADMIN_PORT,
    };

    let leader_handle: Arc<Mutex<Option<actix::Addr<Pump>>>> = Arc::new(Mutex::new(None));

    for i in 0..amount {
        let port = PUMP_BASE_PORT + i;
        let bind_addr = format!("{}{}", ADDRESS_PUMP_BASE, port);
        let regional_admin_addr = format!("{}{}", ADDRESS_REGIONAL_ADMIN, REGIONAL_ADMIN_PORT);

        let pump = Pump::spawn_with_setup(
            shared_pumps.clone(),
            leader_assigned.clone(),
            leader_handle.clone(),
            bind_addr,
            regional_admin_addr,
        )
        .await;
        debug!("Sending Start message to pump...");
        let _ = pump.send(Start {}).await;
    }

    debug!("Actix system running. Press Ctrl+C to stop.");
    tokio::signal::ctrl_c().await.unwrap();
    debug!("Shutting down Actix system.");
}
