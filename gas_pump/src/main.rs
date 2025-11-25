//use crate::message::Election;
use crate::message::UpdatePumps;
use crate::pump::Pump;
use common::constants::{
    ADDRESS_PUMP_BASE, ADDRESS_REGIONAL_ADMIN, PUMP_BASE_PORT, REGIONAL_ADMIN_PORT,
};
use common::message::Start;
use log::{debug, error, info};
use std::time::Duration;
use std::{collections::HashMap, env, process};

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

#[actix_rt::main]
async fn main() {
    // Parse arguments
    let amount = parse_args();
    env_logger::init();
    info!("Starting pumps with {} pumps", amount);

    let mut addr_pumps: HashMap<u32, actix::Addr<Pump>> = HashMap::new();
    let leader_assigned = false;

    let mut pump_ports: HashMap<u32, bool> = HashMap::new();

    let leader_handle: Option<actix::Addr<Pump>> = None;

    for i in 0..amount {
        let port = PUMP_BASE_PORT + i;
        let bind_addr = format!("{}{}", ADDRESS_PUMP_BASE, port);
        let regional_admin_addr = format!("{}{}", ADDRESS_REGIONAL_ADMIN, REGIONAL_ADMIN_PORT);

        pump_ports.insert(port, true);

        let pump = Pump::spawn_with_setup(
            leader_assigned,
            leader_handle.clone(),
            bind_addr,
            regional_admin_addr,
        )
        .await;
        debug!("Sending Start message to pump...");
        let _ = pump.send(Start {}).await;

        addr_pumps.insert(port, pump.clone());
    }

    tokio::time::sleep(Duration::from_millis((100 * amount) as u64)).await;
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
