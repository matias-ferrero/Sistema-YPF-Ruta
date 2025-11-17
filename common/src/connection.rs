use actix::{Actor, Context, Handler, Message};
use actix_async_handler::async_handler;
use tokio::io::{AsyncWriteExt, WriteHalf};
use tokio::net::TcpStream;

/// ===============
/// TcpSender Actor Definition
/// ===============
/// Se encarga SOLO de escribir en el socket. Por ende,
/// mantiene el WriteHalf y lo va devolviendo después de cada write.
pub struct TcpSender {
    write: Option<WriteHalf<TcpStream>>,
}

impl TcpSender {
    pub fn new(write: WriteHalf<TcpStream>) -> Self {
        TcpSender { write: Some(write) }
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct TcpMessage(pub String);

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
