use actix::{Actor, ActorFutureExt, AsyncContext, Context, Handler, Message, System, WrapFuture};
use log::info;
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;
use tokio::task;

use common::constants::{COMPANY_LEADER_PORT, LOCALHOST};
use common::messages_company_admin::*;
use common::tcp_protocol::TCPProtocol;

pub enum AdminMessage {
    PedirSaldoTotal,
    CargarSaldo { monto: u32 },
    ChequearLimite { tarjeta_id: String },
    EstablecerSaldoVehiculo { tarjeta_id: String, monto: u32 },
    VisualizarGastos { fecha: String },
}

#[allow(dead_code)]
pub struct CompanyAdminActor {
    company_id: u32,
    server_address: String,
    sender: mpsc::UnboundedSender<String>,
    writer: Option<OwnedWriteHalf>,
}

impl CompanyAdminActor {
    pub fn new(company_id: u32, sender: mpsc::UnboundedSender<String>) -> Self {
        Self {
            company_id,
            server_address: format!("{}:{}", LOCALHOST, COMPANY_LEADER_PORT),
            sender,
            writer: None,
        }
    }

    fn spawn_reader_loop(&self, mut reader: OwnedReadHalf, addr: actix::Addr<Self>) {
        task::spawn(async move {
            loop {
                let msg_type = match TCPProtocol::receive_msg_type_from_reader(&mut reader).await {
                    Ok(m) => m,
                    Err(_) => break,
                };

                let payload: Value = match TCPProtocol::receive_msg_from_reader(&mut reader).await {
                    Ok(p) => p,
                    Err(_) => break,
                };

                addr.do_send(TcpIncoming { msg_type, payload });
            }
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

    fn started(&mut self, ctx: &mut Context<Self>) {
        let company_id = self.company_id;
        let server_address = self.server_address.clone();

        let fut = async move { TCPProtocol::new(&server_address).await }
            .into_actor(self)
            .map(move |result, actor, ctx| match result {
                Ok(tcp_protocol) => {
                    let (reader, mut writer) = tcp_protocol.into_split();

                    // ---------------------------
                    // 1) IDENTIFICACIÓN AL SERVER
                    // ---------------------------
                    // enviamos:
                    //   COMPANY <company_id>\n
                    let id_message = format!("COMPANY {}\n", company_id);

                    ctx.spawn(
                        async move {
                            let _ = writer.write_all(id_message.as_bytes()).await;
                            writer
                        }
                        .into_actor(actor)
                        .map(|writer, actor, _ctx| {
                            actor.writer = Some(writer);
                        }),
                    );

                    // ---------------------------
                    // 2) LANZAR LECTOR TCP
                    // ---------------------------
                    let addr = ctx.address();
                    actor.spawn_reader_loop(reader, addr);
                }

                Err(e) => {
                    info!(
                        "Failed to connect to server at {}: {}",
                        actor.server_address, e
                    );
                    info!("Terminating program - cannot proceed without server connection");
                    System::current().stop();
                    std::process::exit(1);
                }
            });

        ctx.wait(fut);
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

impl Message for AdminMessage {
    type Result = ();
}

impl Handler<AdminMessage> for CompanyAdminActor {
    type Result = ();

    fn handle(&mut self, msg: AdminMessage, ctx: &mut Context<Self>) {
        match msg {
            AdminMessage::PedirSaldoTotal => {
                self.send_json(ctx, MsgType::PedirSaldoTotal, serde_json::json!({}));
            }
            AdminMessage::CargarSaldo { monto } => {
                self.send_json(
                    ctx,
                    MsgType::CargarSaldo,
                    serde_json::json!({ "monto": monto }),
                );
            }
            AdminMessage::ChequearLimite { tarjeta_id } => {
                self.send_json(
                    ctx,
                    MsgType::ChequearLimite,
                    serde_json::json!({ "tarjeta_id": tarjeta_id }),
                );
            }
            AdminMessage::EstablecerSaldoVehiculo { tarjeta_id, monto } => {
                self.send_json(
                    ctx,
                    MsgType::EstablecerSaldoVehiculo,
                    serde_json::json!({ "tarjeta_id": tarjeta_id, "monto": monto }),
                );
            }
            AdminMessage::VisualizarGastos { fecha } => {
                self.send_json(
                    ctx,
                    MsgType::VisualizarGastos,
                    serde_json::json!({ "fecha": fecha }),
                );
            }
        }
    }
}
