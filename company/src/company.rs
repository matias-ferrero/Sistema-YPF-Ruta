use actix::{Actor, Addr, Context, Handler, Message, StreamHandler};
use actix_async_handler::async_handler;
use tokio::io::AsyncBufReadExt;
use tokio::io::{AsyncWriteExt, BufReader, WriteHalf, split};
use tokio::net::TcpStream;
use tokio_stream::wrappers::LinesStream;

use common::message::SendMessageToCompany;

/// ===============
/// TcpSender Actor Definition
/// ===============
/// Se encarga SOLO de escribir en el socket. Por ende,
/// mantiene el WriteHalf y lo va devolviendo después de cada write.
struct TcpSender {
    write: Option<WriteHalf<TcpStream>>,
}

#[derive(Message)]
#[rtype(result = "()")]
struct TcpMessage(pub String);

impl Actor for TcpSender {
    type Context = Context<Self>;
}

#[async_handler]
impl Handler<TcpMessage> for TcpSender {
    type Result = ();

    async fn handle(&mut self, msg: TcpMessage, _ctx: &mut Self::Context) -> Self::Result {
        let mut write = self.write.take().expect(
            "No debería poder llegar otro mensaje antes de que vuelva por usar AtomicResponse",
        );

        let ret_write = async move {
            write
                .write_all(msg.0.as_bytes())
                .await
                .expect("should have sent");
            write
        }
        .await;

        self.write = Some(ret_write);
    }
}

// =========================
// CompanyHandler Actor Definition
// =========================
pub struct CompanyHandler {
    company_id: Option<String>,
    tcp_sender: Addr<TcpSender>,
}

impl CompanyHandler {
    pub fn new(stream: TcpStream, ctx: &mut Context<Self>) -> Self {
        let (read, write) = split(stream);

        // se crea el actor que escribe por socket
        let tcp_sender = TcpSender { write: Some(write) }.start();

        // se crea y el stream de lectura (línea por línea)
        let reader = BufReader::new(read);
        let lines_stream = LinesStream::new(reader.lines());

        // esto registra el stream para que `handle()` se llame por cada línea
        CompanyHandler::add_stream(lines_stream, ctx);

        CompanyHandler {
            company_id: None,
            tcp_sender,
        }
    }
}

impl Actor for CompanyHandler {
    type Context = Context<Self>;

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        println!(
            "[COMPANY {}] Actor detenido.",
            self.company_id.as_deref().unwrap_or("UNKNOWN")
        );
    }
}

/// ===============
/// LECTURA del socket
/// ===============
/// Llega cada línea del stream TCP como un String.
impl StreamHandler<Result<String, std::io::Error>> for CompanyHandler {
    fn handle(&mut self, item: Result<String, std::io::Error>, _ctx: &mut Self::Context) {
        let Ok(line) = item else {
            println!("[CompanyHandler] Error leyendo: {:?}", item);
            return;
        };

        // primer mensaje: company_id
        if self.company_id.is_none() {
            self.company_id = Some(line.trim().to_string());
            println!("[CompanyHandler] Empresa conectada: {}", line.trim());
            return;
        }

        // resto de mensajes = JSON del protocolo (seguro cambie)
        match serde_json::from_str::<SendMessageToCompany>(&line) {
            Ok(SendMessageToCompany::GetLimit {
                op_code: _,
                card_id,
            }) => {
                println!("Received GetLimit for card_id {}", card_id);

                // TODO reemplazar por lógica real
                let limit = "5000\n".to_string();

                // este tcp sender deberia ser hacia la entidad de "abajo",
                // (tarjeta?) que esta pidiendo obtener su limite
                self.tcp_sender.do_send(TcpMessage(limit));
            }

            Err(e) => {
                println!("Failed to parse JSON {:?} | raw={}", e, line);
                self.tcp_sender.do_send(TcpMessage("ERROR_PARSE\n".into()));
            }
        }
    }
}
