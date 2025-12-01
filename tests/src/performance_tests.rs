#[allow(unused_imports)]
use crate::*;
#[allow(unused_imports)]
use common::{performance_debug, performance_error, performance_info};

// tests/src/performance_tests.rs (CÓDIGO CORREGIDO)

#[test]
fn test_system_load() {
    //--- 1. LEVANTAR EL SERVIDOR (company) ---
    let mut server_process = std::process::Command::new("cargo")
        .arg("run")
        .arg("--package")
        .arg("company")
        .spawn()
        .expect("❌ Fallo al iniciar el programa servidor 'company'.");

    // --- 2. ESPERAR INICIALIZACIÓN (IMPORTANTE) ---
    println!("⏰ Esperando 10 segundos para que el servidor 'company' se inicialice...");
    std::thread::sleep(std::time::Duration::from_secs(10));
    println!("✅ Servidor 'company' en línea.");

    // --- 3. EJECUTAR EL BINARIO DE PRUEBA DE CARGA (system_load) ---
    let output = std::process::Command::new("cargo")
        .arg("run")
        .arg("--package")
        .arg("system_load")
        .output()
        .expect("❌ Fallo al ejecutar el binario de carga 'system_load'.");

    // --- 4. TERMINAR Y LIMPIAR ---
    server_process
        .kill()
        .expect("❌ Fallo al terminar el servidor 'company'");

    // --- 5. VERIFICACIÓN ---
    // Verifica que el binario de carga terminó con éxito (Exit Code 0)
    assert!(
        output.status.success(),
        "La prueba de carga falló. Salida de system_load: {:?}",
        output
    );

    // (Añade aquí la lógica para verificar las métricas del output de system_load)

    println!("🎉 Prueba de carga básica finalizada con éxito.");
}
