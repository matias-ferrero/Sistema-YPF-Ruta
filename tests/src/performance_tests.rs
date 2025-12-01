#[allow(unused_imports)]
use crate::*;
#[allow(unused_imports)]
use common::{performance_debug, performance_error, performance_info};

// tests/src/performance_tests.rs (CÓDIGO CORREGIDO)

#[test]
fn test_system_load() {
    // --- 3. EJECUTAR EL BINARIO DE PRUEBA DE CARGA (system_load) ---
    let output = std::process::Command::new("cargo")
        .arg("run")
        .arg("--package")
        .arg("system_load")
        .output()
        .expect("❌ Fallo al ejecutar el binario de carga 'system_load'.");

    assert!(
        output.status.success(),
        "La prueba de carga falló. Salida de system_load: {:?}",
        output
    );

    performance_info!("🎉 Prueba de carga básica finalizada con éxito.");
}
