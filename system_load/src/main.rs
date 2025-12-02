#[allow(unused_imports)]
use common::{performance_debug, performance_error, performance_info};
use std::net::TcpStream;
use tokio::time::{sleep, Duration};

const COMPANY_SERVER_PORT: u16 = 7000; // Define el puerto del servidor

fn wait_for_server_ready() {
    let addr = format!("127.0.0.1:{}", COMPANY_SERVER_PORT);
    performance_info!(
        "🔍 Verificando si el servidor TCP está listo en {}...",
        addr
    );

    for _ in 0..50 {
        // Intenta 50 veces (5 segundos)
        if TcpStream::connect(&addr).is_ok() {
            performance_info!("✅ Servidor 'company' en línea.");
            return;
        }
        std::thread::sleep(Duration::from_millis(100)); // Usar sleep síncrono
    }
    performance_error!("❌ El servidor 'company' no se inició a tiempo. Fallo de sincronización.");
    panic!("Fallo de sincronización: Servidor company no respondió.");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();

    performance_info!("🚀 Iniciando el programa de prueba de carga (system_load)...");

    //--- 1. LEVANTAR EL SERVIDOR (company) ---
    let mut server_process = std::process::Command::new("cargo")
        .arg("run")
        .arg("--package")
        .arg("company")
        .spawn()
        .expect("❌ Fallo al iniciar el programa servidor 'company'.");

    wait_for_server_ready();

    // --- 2. ESPERAR INICIALIZACIÓN (IMPORTANTE) ---
    performance_info!("⏰ Esperando 10 segundos para que el servidor 'company' se inicialice...");
    let wait_duration = Duration::from_secs(10);
    sleep(wait_duration).await;
    performance_info!("✅ Servidor 'company' en línea.");

    // --- 4. TERMINAR Y LIMPIAR ---
    server_process
        .kill()
        .expect("❌ Fallo al terminar el servidor 'company'");

    performance_info!("🛑 Prueba de carga inicial finalizada.");

    Ok(())
}
