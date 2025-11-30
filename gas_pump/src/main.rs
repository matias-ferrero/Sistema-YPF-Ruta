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

struct LogConfig {
    amount: u32,
    regional_admin_only: bool,
}

fn parse_args() -> LogConfig {
    let args: Vec<String> = env::args().collect();

    if args.len() < 2 || args.len() > 3 {
        error!(
            "Wrong program call. Usage is: {} <amount> [--regional-admin-only]",
            args[0]
        );
        process::exit(1);
    }

    let amount = match args[1].parse::<u32>() {
        Ok(id) => id,
        Err(_) => {
            error!("Error: <amount> must be a positive integer.");
            process::exit(1);
        }
    };

    let regional_admin_only = args.len() == 3 && args[2] == "--regional-admin-only";

    LogConfig {
        amount,
        regional_admin_only,
    }
}

fn init_logger(regional_admin_only: bool) {
    use env_logger::Env;
    use log::LevelFilter;

    if regional_admin_only {
        env_logger::Builder::from_env(Env::default())
            .filter(None, LevelFilter::Off)
            .filter_module("gas_pump", LevelFilter::Off)
            .filter_level(LevelFilter::Info)
            .format(|buf, record| {
                use std::io::Write;
                let target = record.target();
                let message = record.args().to_string();

                // Only show Regional Admin related logs
                if target.contains("regional")
                    || message.to_lowercase().contains("regional")
                    || message.to_lowercase().contains("connection")
                    || message.to_lowercase().contains("payment")
                    || message.to_lowercase().contains("expense")
                        && message.to_lowercase().contains("response")
                {
                    writeln!(buf, "[REGIONAL_ADMIN] {} - {}", record.level(), message)
                } else {
                    Ok(())
                }
            })
            .init();

        info!("Regional Admin only logging enabled");
    } else {
        env_logger::init();
    }
}

#[actix_rt::main]
async fn main() {
    // Parse arguments
    let config = parse_args();
    init_logger(config.regional_admin_only);
    info!("Starting pumps with {} pumps", config.amount);

    let mut addr_pumps: HashMap<u32, actix::Addr<Pump>> = HashMap::new();
    let leader_assigned = false;

    let mut pump_ports: HashMap<u32, bool> = HashMap::new();

    let leader_handle: Option<actix::Addr<Pump>> = None;

    for i in 0..config.amount {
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

    tokio::time::sleep(Duration::from_millis((100 * config.amount) as u64)).await;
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
