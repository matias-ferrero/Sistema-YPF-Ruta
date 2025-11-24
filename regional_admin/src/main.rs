use actix::{System, Addr};
use actix_rt::main;
use tokio::net::TcpListener;

pub mod regional_admin

// Importaciones necesarias de tu proyecto (ajusta los paths si es necesario)
use crate::regional_admin::RegionalAdmin;

// Nota: Necesitarás que RegionalAdmin implemente SystemService y tenga
// el método start_listening como se definió en las respuestas anteriores.
// También deben estar accesibles PumpConnectionHandler, RegisterPump, etc.


fn main_sync() -> std::io::Result<()> {
    // 1. Crea el sistema de actores Actix.
    let sys = System::new();

    // 2. Ejecuta el bloque asíncrono que contiene nuestra lógica de inicio.
    sys.block_on(async {
        
        // Define la dirección y el puerto donde el servidor escuchará.
        use common::constants::{ADDRESS_REGIONAL_ADMIN, REGIONAL_ADMIN_PORT};

        let listen_addr = format!("{}{}", ADDRESS_REGIONAL_ADMIN, REGIONAL_ADMIN_PORT);

        println!("Iniciando RegionalAdmin en {}", listen_addr);

        // Intentamos iniciar el RegionalAdmin y que comience a escuchar.
        // RegionalAdmin::start_listening es el método que delega la creación del
        // TcpListener y su integración como StreamHandler en el contexto del actor.
        let admin_addr: Addr<RegionalAdmin> = match RegionalAdmin::start_listening(listen_addr) {
            Ok(addr) => {
                println!("RegionalAdmin iniciado con éxito.");
                addr
            },
            Err(e) => {
                eprintln!("Error al iniciar RegionalAdmin o TcpListener: {}", e);
                // Si falla al enlazar el puerto (ej: puerto ya en uso), el sistema debe salir.
                System::current().stop();
                return;
            }
        };

        // Aquí podrías enviar un mensaje de prueba al admin_addr si fuera necesario,
        // pero por ahora, simplemente queremos que el sistema se mantenga activo
        // y el actor RegionalAdmin haga su trabajo.

        // Simplemente esperamos que el sistema se mantenga vivo
        // hasta que sea detenido explícitamente (ej: Ctrl+C) o por un error.
    });

    // 3. Inicia el bucle de eventos Actix.
    // El sistema se ejecutará hasta que todos los actores y futures terminen.
    sys.run()
}

// Este macro transforma la función `main_sync` en el punto de entrada principal
// que maneja el inicio del runtime de Tokio (Actix-rt).
#[main]
async fn main() -> std::io::Result<()> {
    main_sync()
}
