use actix::{Actor, Context, StreamHandler, Addr, Recipient};
use tokio::io::{split, AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio_stream::wrappers::LinesStream;

// Usamos el mensaje definido anteriormente
// use crate::RegionalAdmin::RegisterPump;
// use common::connection::{TcpMessage, TcpSender}; // Asumiendo que TcpSender es una estructura para escribir.


// =========================
// PumpConnectionHandler Actor Definition
// =========================
pub struct PumpConnectionHandler {
    // El 'escritor' de la conexión TCP para enviar mensajes al Pump.
    writer: common::connection::TcpSender, // Asumiendo que TcpSender maneja el envío.
    
    // Dirección del RegionalAdmin para registrarse y enviar mensajes de estado.
    admin_addr: Addr<RegionalAdmin>,
    
    // El ID único del Pump una vez que se identifica
    pump_id: Option<String>,
}

impl PumpConnectionHandler {
    pub fn new(stream: TcpStream, admin_addr: Addr<RegionalAdmin>, ctx: &mut Context<Self>) -> Self {
        let (reader, writer) = split(stream);
        let buffered_reader = BufReader::new(reader);
        
        // Creamos un stream de líneas, asumiendo que los mensajes son terminados por '\n'
        let line_stream = LinesStream::new(buffered_reader.lines());

        // Agregamos el stream de mensajes TCP al contexto del actor.
        // CADA línea (mensaje) recibida activará el StreamHandler.
        ctx.add_stream(line_stream);
        
        // Retornamos la instancia
        Self {
            writer: common::connection::TcpSender::new(writer), // Asume constructor.
            admin_addr,
            pump_id: None,
        }
    }
}

// Implementación del Actor
impl Actor for PumpConnectionHandler {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        // Al iniciar, el Handler se registra con el RegionalAdmin.
        // Usamos el Recipient para que el Admin no tenga que saber el tipo exacto.
        let recipient: Recipient<TcpMessage> = ctx.address().recipient();
        self.admin_addr.do_send(RegisterPump { addr: recipient });
        
        // En un sistema real, aquí enviarías un mensaje de 'HELLO' al Pump
        // para iniciar el proceso de identificación (negociación de ID).
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        println!("PumpConnectionHandler detenido. Conexión cerrada para Pump: {}", 
                 self.pump_id.as_deref().unwrap_or("Desconocido"));
        // Aquí podrías enviar un mensaje al RegionalAdmin para desregistrar este Pump.
    }
}

// ----------------------------------------------------
// Handler para los MENSAJES RECIBIDOS (StreamHandler)
// ----------------------------------------------------
// El tipo de item es el resultado de la línea leída (String).
impl StreamHandler<Result<String, std::io::Error>> for PumpConnectionHandler {
    fn handle(&mut self, item: Result<String, std::io::Error>, _ctx: &mut Context<Self>) {
        match item {
            Ok(line) => {
                // Aquí es donde procesas el mensaje JSON/texto recibido del Pump.
                println!("Recibido de Pump {}: {}", 
                         self.pump_id.as_deref().unwrap_or("Nuevo"), line);
                
                // *EJEMPLO: Si es el primer mensaje, podrías extraer el ID del Pump.*
                // if self.pump_id.is_none() {
                //     if let Some(id) = parse_id_from_message(&line) {
                //         self.pump_id = Some(id);
                //     }
                // }
                
                // Enviar el mensaje a otro actor (ej. al RegionalAdmin para procesar).
                // self.admin_addr.do_send(ProcessPumpMessage { ... });
            }
            Err(e) => {
                eprintln!("Error de lectura en Pump Connection: {}", e);
                // Un error de lectura suele indicar que la conexión se cerró o se perdió.
                _ctx.stop(); // Detener el actor, lo que llama a `stopped()`.
            }
        }
    }
}