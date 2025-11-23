use crate::message::{Election, UpdatePumps};
use crate::pump::Pump;
use common::constants::{ADDRESS_PUMP_BASE, PUMP_BASE_PORT};
use common::message::Start;
use log::{debug, error, info};
use std::{
    collections::HashMap,
    env, process,
    sync::{Arc, Mutex},
};

mod message;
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

// TODO: Consider moving pump address bookkeeping into a dedicated component.
#[actix_rt::main]
async fn main() {
    // Parse arguments
    let amount = parse_args();
    env_logger::init();
    info!("Starting pumps with {} pumps", amount);

    let mut addr_pumps: HashMap<u32, actix::Addr<Pump>> = HashMap::new();
    let leader_assigned = Arc::new(Mutex::new(false));

    let mut pump_ports: HashMap<u32, bool> = HashMap::new();

    let leader_handle: Arc<Mutex<Option<actix::Addr<Pump>>>> = Arc::new(Mutex::new(None));

    for i in 0..amount {
        let port = PUMP_BASE_PORT + i;
        let bind_addr = format!("{}{}", ADDRESS_PUMP_BASE, port);

        pump_ports.insert(port, true);

        let pump =
            Pump::spawn_with_setup(leader_assigned.clone(), leader_handle.clone(), bind_addr).await;
        debug!("Sending Start message to pump...");
        let _ = pump.send(Start {}).await;

        addr_pumps.insert(port, pump.clone());
    }

    for (_port, pump_addr) in addr_pumps.clone().into_iter() {
        let update = UpdatePumps {
            addr_pumps: addr_pumps.clone(),
        };
        let _ = pump_addr.send(update).await;
    }

    debug!("Actix system running. Press Ctrl+C to stop.");
    tokio::signal::ctrl_c().await.unwrap();
    debug!("Shutting down Actix system.");
}
