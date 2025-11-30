use crate::message::UpdatePumps;
use crate::pump::Pump;
use common::constants::{
    ADDRESS_PUMP_BASE, ADDRESS_REGIONAL_ADMIN, PROVINCES, PUMP_BASE_PORT, REGIONAL_ADMIN_PORT,
    get_province_name, get_regional_admin_address,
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
    province_id: Option<u32>,
}

fn parse_args() -> LogConfig {
    let args: Vec<String> = env::args().collect();

    if args.len() < 2 || args.len() > 4 {
        error!(
            "Usage: {} <amount> [--regional-admin-only] [--province <province_id>]",
            args[0]
        );
        error!("Available provinces (0-15):");
        for i in 0..16 {
            if let Some(name) = get_province_name(i) {
                error!("  {}: {}", i, name);
            }
        }
        process::exit(1);
    }

    let amount = match args[1].parse::<u32>() {
        Ok(id) => id,
        Err(_) => {
            error!("Error: <amount> must be a positive integer.");
            process::exit(1);
        }
    };

    let mut regional_admin_only = false;
    let mut province_id = None;
    let mut i = 2;

    while i < args.len() {
        match args[i].as_str() {
            "--regional-admin-only" => {
                regional_admin_only = true;
                i += 1;
            }
            "--province" => {
                if i + 1 >= args.len() {
                    error!("Error: --province requires a province ID");
                    process::exit(1);
                }
                match args[i + 1].parse::<u32>() {
                    Ok(pid) => {
                        if pid > 15 {
                            error!("Error: Province ID must be between 0-15");
                            process::exit(1);
                        }
                        province_id = Some(pid);
                        i += 2;
                    }
                    Err(_) => {
                        error!("Error: Province ID must be a valid number (0-15)");
                        process::exit(1);
                    }
                }
            }
            _ => {
                error!("Error: Unknown argument '{}'", args[i]);
                process::exit(1);
            }
        }
    }

    LogConfig {
        amount,
        regional_admin_only,
        province_id,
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
    let config = parse_args();
    init_logger(config.regional_admin_only);

    let provincial_info = if let Some(province_id) = config.province_id {
        let province_name = get_province_name(province_id).unwrap_or("Unknown");
        info!(
            "Starting pumps with {} pumps for province {} ({})",
            config.amount, province_name, province_id
        );
        Some((province_id, province_name))
    } else {
        info!(
            "Starting pumps with {} pumps (default regional admin)",
            config.amount
        );
        None
    };

    let mut addr_pumps: HashMap<u32, actix::Addr<Pump>> = HashMap::new();
    let leader_assigned = false;
    let mut pump_ports: HashMap<u32, bool> = HashMap::new();
    let leader_handle: Option<actix::Addr<Pump>> = None;

    // Build sequential failover list of regional admin addresses
    let regional_admin_addrs = if let Some((province_id, _)) = provincial_info {
        let mut addrs = Vec::new();
        let total_provinces = PROVINCES.len();

        // Start with the selected province, then try next provinces sequentially
        for i in 0..total_provinces {
            let current_province_id = (province_id as usize + i) % total_provinces;
            if let Some(addr) = get_regional_admin_address(current_province_id as u32) {
                addrs.push(addr.to_string());
            }
        }

        addrs
    } else {
        // Default: sequential order starting from province 0
        PROVINCES
            .iter()
            .map(|province| province.address.to_string())
            .collect()
        //                              ^^^^^^^^^ Add this field access
    };

    if let Some((province_id, province_name)) = provincial_info {
        info!(
            "Pumps will connect to Regional Admin for {} (ID: {}) with sequential failover:",
            province_name, province_id
        );

        // Show failover sequence with province names
        for (i, addr) in regional_admin_addrs.iter().enumerate() {
            if let Some(province) = common::constants::PROVINCES
                .iter()
                .find(|p| p.address == addr)
            {
                let priority = if i == 0 {
                    "PRIMARY"
                } else {
                    &format!("BACKUP {}", i)
                };
                info!("  {}: {} ({})", priority, province.name, addr);
            }
        }
    } else {
        info!(
            "Pumps will connect to regional admins in default sequential order: {}",
            regional_admin_addrs.len()
        );
    }

    for i in 0..config.amount {
        let port = PUMP_BASE_PORT + i;
        let bind_addr = format!("{}{}", ADDRESS_PUMP_BASE, port);

        pump_ports.insert(port, true);

        let pump = Pump::spawn_with_setup(
            leader_assigned,
            leader_handle.clone(),
            bind_addr,
            regional_admin_addrs.clone(), // Pass the prioritized list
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
