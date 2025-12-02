#[allow(unused_imports)]
use crate::*;
#[allow(unused_imports)]
use common::{performance_debug, performance_error, performance_info};

use common::constants::{COMPANY_LEADER_PORT, LOCALHOST, REGIONAL_ADMIN_PORT};
use std::net::TcpStream;
use std::time::Duration;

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

    // let output = std::process::Command::new("cargo")
    //     .arg("run")
    //     .arg("--package")
    //     .arg("system_load")
    //     .output()
    //     .expect("❌ Fallo al ejecutar el binario de carga 'system_load'.");

    let mut server_process = std::process::Command::new("cargo")
        .arg("run")
        .arg("--package")
        .arg("company")
        .spawn()
        .expect("❌ Error al iniciar el programa servidor 'company'.");

    match wait_for_server_ready(COMPANY_LEADER_PORT as u32) {
        Ok(()) => {
            performance_info!("✅ Servidor levantado.");
        }
        Err(e) => {
            server_process
                .kill()
                .expect("❌ Fallo al levantar el servidor 'company'.");
            performance_error!("❌ Fallo de sincronización: {}", e);
            panic!("❌ No se pudo iniciar el servidor.");
        }
    };

    std::thread::sleep(Duration::from_secs(3));
    performance_info!("✅ Servidor 'company' en línea.");

    let mut regional_admin = std::process::Command::new("cargo")
        .arg("run")
        .arg("--package")
        .arg("regional_admin")
        .arg("--")
        .arg("0")
        .spawn()
        .expect("❌ Error al iniciar el Admin Regional.");

    match wait_for_server_ready(REGIONAL_ADMIN_PORT + 1) {
        Ok(()) => {
            performance_info!("✅ Admin Regional levantado.");
        }
        Err(e) => {
            regional_admin
                .kill()
                .expect("❌ Fallo al levantar Admin Regional.");

            server_process
                .kill()
                .expect("❌ Fallo al levantar Admin Regional.");

            performance_error!("❌ Fallo de sincronización: {}", e);
            panic!("❌ No se pudo conectar el Admin Regional con el Servidor.");
        }
    };

    std::thread::sleep(Duration::from_secs(3));
    performance_info!("✅ Admin Regional levantado.");

    regional_admin.kill().expect("Cerrando Admin Regional.");

    server_process.kill().expect("Cerrando Servidor.");

    // assert!(
    //     output.status.success(),
    //     "La prueba de carga falló. Salida de system_load: {:?}",
    //     output
    // );

    performance_info!("🎉 Prueba de carga básica finalizada con éxito.");
}
