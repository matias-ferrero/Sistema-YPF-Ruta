#[allow(unused_imports)]
use crate::*;
#[allow(unused_imports)]
use common::constants::{COMPANY_LEADER_PORT, LOCALHOST, PUMP_BASE_PORT, REGIONAL_ADMIN_PORT};
#[allow(unused_imports)]
use common::{performance_debug, performance_error, performance_info};
#[allow(unused_imports)]
use std::io::Write;
use std::net::TcpStream;
#[allow(unused_imports)]
use std::process::Stdio;
use std::time::Duration;

#[allow(dead_code)]
const CANT_REGIONAL_ADMINS: u32 = 16;
#[allow(dead_code)]
const CANT_COMPANYS: u32 = 10;

pub fn wait_for_server_ready(port: u32) -> Result<(), std::io::Error> {
    let addr = format!("{}:{}", LOCALHOST, port);
    performance_info!("Verificando conexión en {}...", addr);

    for _ in 0..50 {
        match TcpStream::connect(&addr) {
            Ok(_) => {
                return Ok(());
            }
            Err(_e) => {
                std::thread::sleep(Duration::from_millis(1000));
                continue;
            }
        }
    }

    Err(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        "Error de tiempo de espera al conectar.",
    ))
}

#[test]
fn test_system_load() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();

    performance_info!("Iniciando servidor");

    let mut server_process = std::process::Command::new("cargo")
        .arg("run")
        .arg("--package")
        .arg("company")
        .spawn()
        .expect("❌ Error al iniciar el Servidor.");

    match wait_for_server_ready(COMPANY_LEADER_PORT as u32) {
        Ok(()) => {
            performance_info!("✅ Servidor levantado.");
        }
        Err(e) => {
            // Sleep para probar casos de error.
            std::thread::sleep(Duration::from_secs(10));

            server_process
                .kill()
                .expect("❌ Error al cerrar el Servidor.");
            performance_error!("❌ Fallo de sincronización: {}", e);
            panic!("❌ No se pudo iniciar el servidor.");
        }
    };

    std::thread::sleep(Duration::from_secs(3));
    performance_info!("✅ Servidor levantado.");

    performance_info!("Iniciando Administradores Regionales...");

    let mut regional_admins: Vec<std::process::Child> =
        Vec::with_capacity(CANT_REGIONAL_ADMINS as usize);

    for id in 0..CANT_REGIONAL_ADMINS {
        let current_port = REGIONAL_ADMIN_PORT + id + 1;
        let id_str = id.to_string();

        performance_info!(
            "Iniciando Admin Regional {} en puerto {}.",
            id,
            current_port
        );

        let regional_admin_process = std::process::Command::new("cargo")
            .arg("run")
            .arg("--package")
            .arg("regional_admin")
            .arg("--")
            .arg(id_str)
            .spawn()
            .expect("❌ Error al iniciar el Admin Regional.");

        match wait_for_server_ready(current_port) {
            Ok(()) => {
                performance_info!("✅ Admin Regional {} levantado y conectado.", id);
                regional_admins.push(regional_admin_process);
            }
            Err(e) => {
                // Sleep para probar casos de error.
                std::thread::sleep(Duration::from_secs(10));

                for mut admin in regional_admins {
                    admin.kill().expect("❌ Error al cerrar un Admin Regional.");
                }

                server_process
                    .kill()
                    .expect("❌ Error al cerrar el Servidor.");

                performance_error!(
                    "❌ Fallo de sincronización del Admin Regional {}: {}",
                    id,
                    e
                );
                panic!(
                    "❌ Fallo en el setup. No se pudo iniciar el Admin Regional {}.",
                    id
                );
            }
        };
    }

    std::thread::sleep(Duration::from_secs(3));
    performance_info!(
        "✅ Los {} Administradores Regionales están levantados.",
        CANT_REGIONAL_ADMINS
    );

    performance_info!("Iniciando Surtidor...");

    let mut pump = std::process::Command::new("cargo")
        .arg("run")
        .arg("--package")
        .arg("gas_pump")
        .arg("--")
        .arg("10")
        .arg("--province")
        .arg("0")
        .spawn()
        .expect("❌ Error al iniciar un Surtidor.");

    match wait_for_server_ready(PUMP_BASE_PORT + 1) {
        Ok(()) => {
            performance_info!("✅ Surtidor levantado.");
        }
        Err(e) => {
            // Sleep para probar casos de error.
            std::thread::sleep(Duration::from_secs(10));

            pump.kill().expect("❌ Error al cerrar un Surtidor.");

            for mut admin in regional_admins {
                admin.kill().expect("❌ Error al cerrar un Admin Regional.");
            }

            server_process
                .kill()
                .expect("❌ Error al cerrar el Servidor.");

            performance_error!("❌ Fallo de sincronización: {}", e);
            panic!("❌ No se pudo iniciar el Surtidor.");
        }
    };

    std::thread::sleep(Duration::from_secs(3));
    performance_info!("✅ Los Surtidores están levantados.");

    performance_info!("Iniciando Tarjeta");

    let mut card = std::process::Command::new("cargo")
        .arg("run")
        .arg("--package")
        .arg("card")
        .arg("--")
        .arg("0")
        .arg("1")
        .stdin(Stdio::piped())
        .spawn()
        .expect("❌ Error al iniciar un Surtidor.");

    std::thread::sleep(Duration::from_secs(3));
    performance_info!("✅ Tarjeta levantada.");

    let mut stdin = card
        .stdin
        .take()
        .expect("Fallo al obtener stdin de la Tarjeta.");

    let mock_input = "no\n10\n";

    stdin
        .write_all(mock_input.as_bytes())
        .expect("Fallo al escribir la entrada mockeada.");

    drop(stdin);

    performance_info!("Simulando carga en el sistema...");
    std::thread::sleep(Duration::from_secs(30));

    performance_info!("Cerrando el Sistema YPF...");

    card.kill().expect("❌ Error al cerrar una Tarjeta.");

    pump.kill().expect("❌ Error al cerrar un Surtidor.");

    for mut admin in regional_admins {
        admin.kill().expect("❌ Error al cerrar un Admin Regional.");
    }

    server_process
        .kill()
        .expect("❌ Error al cerrar el Servidor.");

    performance_info!("Prueba de performance finalizada exitosamente!");
}
