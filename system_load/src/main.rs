#[allow(unused_imports)]
use common::{performance_debug, performance_error, performance_info};
use tokio::time::{sleep, Duration};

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
