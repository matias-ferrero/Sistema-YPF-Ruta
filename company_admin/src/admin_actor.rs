use actix::{Actor, ActorFutureExt, AsyncContext, Context, Handler, Message, System, WrapFuture};
use log::debug;
use serde_json::Value;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use common::messages_company_admin::*;
use common::tcp_protocol::TCPProtocol;

#[allow(dead_code)]
pub struct CompanyAdminActor {
    reader: Option<OwnedReadHalf>,
    writer: Option<OwnedWriteHalf>,
    company_id: u32,
    sender: mpsc::UnboundedSender<String>,
    reader_task_cancel_token: Option<CancellationToken>,
}

impl CompanyAdminActor {
    pub fn new(
        writer: OwnedWriteHalf,
        reader: OwnedReadHalf,
        company_id: u32,
        sender: mpsc::UnboundedSender<String>,
    ) -> Self {
        Self {
            reader: Some(reader),
            writer: Some(writer),
            company_id,
            sender,
            reader_task_cancel_token: None,
        }
    }

    fn spawn_reader_loop(
        &self,
        mut reader: tokio::net::tcp::OwnedReadHalf,
        addr: actix::Addr<CompanyAdminActor>,
        cancel_token: CancellationToken,
    ) {
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel_token.cancelled() => {
                        debug!("Card reader task cancelled gracefully");
                        break;
                    }

                    msg_type_result = TCPProtocol::receive_msg_type_from_reader(&mut reader) => {
                        match msg_type_result {
                            Ok(msg_type) => {
                                let payload: Value = match TCPProtocol::receive_msg_from_reader(&mut reader).await {
                                    Ok(p) => p,
                                    Err(_) => break,
                                };
                                addr.do_send(TcpIncoming { msg_type, payload });
                            },
                            Err(_) => {
                                debug!("Connection to server closed");
                                debug!("Terminating program - cannot proceed without server connection");
                                System::current().stop();
                                std::process::exit(1);
                            }
                        }
                    }
                }
            }
            debug!("CompanyAdmin TCP reader task terminated");
        });
    }

    fn send_json(&mut self, ctx: &mut Context<Self>, msg_type: MsgType, payload: Value) {
        let json_text = serde_json::to_string(&payload).unwrap();

        if let Some(mut writer) = self.writer.take() {
            let fut = async move {
                let r = TCPProtocol::send_with_writer(&mut writer, msg_type, &json_text).await;
                (writer, r)
            }
            .into_actor(self)
            .map(|(writer, r), actor, _| {
                actor.writer = Some(writer);
                if let Err(e) = r {
                    eprintln!("send error: {}", e);
                }
            });

            ctx.spawn(fut);
        }
    }
}

impl Actor for CompanyAdminActor {
    type Context = Context<Self>;

    fn stopping(&mut self, _ctx: &mut Self::Context) -> actix::Running {
        if let Some(token) = &self.reader_task_cancel_token {
            token.cancel();
            debug!("Cancelling CompanyAdmin reader task...");
        }
        actix::Running::Stop
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        debug!("CompanyAdmin actor stopped");
    }

    fn started(&mut self, ctx: &mut Context<Self>) {
        println!("[COMPANY ADMIN {}] Actor Iniciado!", self.company_id);
        let reader = self.reader.take().unwrap();

        let cancel_token = CancellationToken::new();
        self.reader_task_cancel_token = Some(cancel_token.clone());

        let addr = ctx.address();

        // arrancamos SOLO el loop lector
        self.spawn_reader_loop(reader, addr, cancel_token);
    }
}

#[allow(dead_code)]
pub struct TcpIncoming {
    pub msg_type: MsgType,
    pub payload: serde_json::Value,
}

impl Message for TcpIncoming {
    type Result = ();
}

impl Handler<TcpIncoming> for CompanyAdminActor {
    type Result = ();

    fn handle(&mut self, incoming: TcpIncoming, _: &mut Context<Self>) {
        let _ = self.sender.send(incoming.payload.to_string());
    }
}

impl Handler<PedirSaldoTotal> for CompanyAdminActor {
    type Result = ();

    fn handle(&mut self, _msg: PedirSaldoTotal, ctx: &mut Self::Context) {
        self.send_json(ctx, MsgType::PedirSaldoTotal, serde_json::json!({}));
    }
}

impl Handler<CargarSaldo> for CompanyAdminActor {
    type Result = ();

    fn handle(&mut self, msg: CargarSaldo, ctx: &mut Self::Context) {
        self.send_json(
            ctx,
            MsgType::CargarSaldo,
            serde_json::json!({ "monto": msg.monto }),
        );
    }
}

impl Handler<ChequearLimite> for CompanyAdminActor {
    type Result = ();

    fn handle(&mut self, msg: ChequearLimite, ctx: &mut Self::Context) {
        self.send_json(
            ctx,
            MsgType::ChequearLimite,
            serde_json::json!({ "tarjeta_id": msg.tarjeta_id }),
        );
    }
}

impl Handler<EstablecerSaldoVehiculo> for CompanyAdminActor {
    type Result = ();

    fn handle(&mut self, msg: EstablecerSaldoVehiculo, ctx: &mut Self::Context) {
        self.send_json(
            ctx,
            MsgType::EstablecerSaldoVehiculo,
            serde_json::json!({ "tarjeta_id": msg.tarjeta_id, "monto": msg.monto }),
        );
    }
}

impl Handler<VisualizarGastos> for CompanyAdminActor {
    type Result = ();

    fn handle(&mut self, msg: VisualizarGastos, ctx: &mut Self::Context) {
        self.send_json(
            ctx,
            MsgType::VisualizarGastos,
            serde_json::json!({ "fecha": msg.fecha }),
        );
    }
}
