#[allow(unused_imports)]
use common::{performance_debug, performance_error, performance_info};
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();

    performance_info!("🚀 Iniciando el programa de prueba de carga (system_load)...");

    // Lanzar actores

    performance_info!("✅ Servidor listo para recibir conexiones. ");

    let wait_duration = Duration::from_secs(3);
    performance_info!("Esperando 10 segundos para la prueba inicial...");
    sleep(wait_duration).await;

    performance_info!("🛑 Prueba de carga inicial finalizada.");

    Ok(())
}
