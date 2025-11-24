use actix::{Actor, Addr, Context, StreamHandler};
use tokio::io::AsyncBufReadExt;
use tokio::io::{BufReader, split};
use tokio::net::TcpStream;
use tokio_stream::wrappers::LinesStream;

use common::connection::{TcpMessage, TcpSender};
use crate::pump::Pump;



// =========================
// RegionalAdmin Actor Definition
// =========================
pub struct RegionalAdmin {
    address: String,
    connected_pumps: std::collections::HashMap<String, Recipient<TcpMessage>>,
}

impl RegionalAdmin {
    pub fn new(stream: TcpStream, ctx: &mut Context<Self>)-> Self {
    }

    pub fn start_listening(addr: &str) -> Addr<Self> {
        let listen_addr = addr.to_string();
        
        // Iniciamos el actor de forma normal
        RegionalAdmin.start(|ctx| {
            // Este es el futuro que inicia el TcpListener
            let listen_future = async move {
                // En un caso real, deberías manejar este Result<TcpListener, io::Error>
                let listener = TcpListener::bind(&listen_addr).await.unwrap();
                println!("RegionalAdmin escuchando en: {}", listen_addr);

                // Mapeamos el TcpListener a un stream de conexiones entrantes
                tokio_stream::wrappers::TcpListenerStream::new(listener)
            };
            
            // Usamos el futuro para inicializar un StreamHandler en el contexto del actor.
            // Actix gestionará el bucle de aceptación por nosotros.
            ctx.add_stream(fut::wrap_future(listen_future).map_ok(|stream, _, _| stream));
            
            // Retornamos la instancia de RegionalAdmin
            Self {
                connected_pumps: std::collections::HashMap::new(),
            }
        })
    }
}

impl Actor for RegionalAdmin {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        // Nada específico que hacer al iniciar.
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
    }
}

impl Handler<RegisterPump<Pump>> for RegionalAdmin {
    type Result = ();

}

// ----------------------------------------------------
// Handler para las CONEXIONES ENTRANTES (StreamHandler)
// ----------------------------------------------------
// Implementamos StreamHandler para TcpStream.
// Este handler se activa CADA VEZ que el TcpListener acepta una nueva conexión.
impl StreamHandler<Result<TcpStream, std::io::Error>> for RegionalAdmin {
    // Método que se llama cuando una conexión (TcpStream) es aceptada
    fn handle(&mut self, item: Result<TcpStream, std::io::Error>, ctx: &mut Context<Self>) {
        match item {
            Ok(stream) => {
                let peer_addr = stream.peer_addr().map(|a| a.to_string()).unwrap_or_else(|_| "Unknown".to_string());
                println!("Nueva conexión aceptada desde: {}", peer_addr);
                
                // **CRUCIAL:** Creamos un nuevo actor para manejar la conexión.
                // Le pasamos el TcpStream y la dirección (Addr) del RegionalAdmin
                // para que el PumpConnectionHandler pueda registrarse.
                let admin_addr = ctx.address();
                let _handler_addr = PumpConnectionHandler::create(|handler_ctx| {
                    PumpConnectionHandler::new(stream, admin_addr, handler_ctx)
                });
                
                // Podrías guardar la dirección del handler aquí si quieres,
                // pero es mejor que el Handler se registre a sí mismo una vez
                // que haya negociado la identidad con el Pump.
            }
            Err(e) => {
                eprintln!("Error al aceptar conexión: {}", e);
                // Podrías detener el actor o intentar reanudar el listening
                ctx.stop();
            }
        }
    }
}

// --------------------------------------------------
// Handler para el REGISTRO de un Pump (Handler<RegisterPump>)
// --------------------------------------------------
// Este método se llama cuando un PumpConnectionHandler le envía un mensaje
// para registrarse a sí mismo.
impl actix::Handler<RegisterPump> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: RegisterPump, _ctx: &mut Self::Context) -> Self::Result {
        // En un escenario real, el RegisterPump debería incluir un ID único del Pump.
        // Aquí simulamos que el ID es "Pump-X".
        let pump_id = format!("Pump-{}", self.connected_pumps.len() + 1);
        
        println!("✅ Pump '{}' registrado exitosamente.", pump_id);
        self.connected_pumps.insert(pump_id, msg.addr);
    }
}
