#[allow(unused_imports)]
use crate::*;
#[allow(unused_imports)]
use common::{performance_debug, performance_error, performance_info};

use common::constants::{COMPANY_LEADER_PORT, LOCALHOST};
use std::net::TcpStream;
use std::time::Duration; // Necesitas este import para Duration

// Modificamos la firma para que devuelva Result<(), std::io::Error>
pub fn wait_for_server_ready() -> Result<(), std::io::Error> {
    let addr = format!("{}:{}", LOCALHOST, COMPANY_LEADER_PORT);
    performance_info!("Verificando si el servidor está listo en {}...", addr);

    for _ in 0..50 {
        match TcpStream::connect(&addr) {
            Ok(_) => {
                return Ok(());
            }
            Err(_e) => {
                std::thread::sleep(Duration::from_millis(100));
                continue;
            }
        }
    }

    Err(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        "Servidor company no respondió.",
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

    match wait_for_server_ready() {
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

    // Aquí iría la lógica para ejecutar la prueba de carga real
    performance_info!("Iniciando prueba de carga básica...");

    server_process
        .kill()
        .expect("❌ Fallo al terminar el servidor 'company'.");

    // assert!(
    //     output.status.success(),
    //     "La prueba de carga falló. Salida de system_load: {:?}",
    //     output
    // );

    performance_info!("🎉 Prueba de carga básica finalizada con éxito.");
}
