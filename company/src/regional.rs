/*
AdminRegionalHandler

Representa un admin regional. Cuando recibe un pedido de carga:

1) Lee el company_id del empleado.

2) Envía mensaje al RegistryActor:
“Dame el Addr<CompanyHandler> de la empresa X”.

3) Una vez recibido el Addr<CompanyHandler>, le puede enviar un mensaje del estilo:
ProcessFuelRequest { empleado_id, monto, estación_id }.
*/

use actix::dev::ContextFutureSpawner;
use actix::{
    Actor, ActorContext, ActorFutureExt, Addr, AsyncContext, Context, Handler, Message, WrapFuture,
};
use common::{regional_admin_debug, regional_admin_error, regional_admin_info};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
#[allow(unused_imports)]
use tokio::task;
use tokio_util::sync::CancellationToken;

use crate::company::ProcessPumpExpense;
use crate::persistence::*;
#[allow(unused_imports)]
use crate::registry::{GetCompanyAddr, RegistryActor};
use common::message::{CompanyMessage, Expense, MsgType, RegionalAdminMessage};
use common::tcp_protocol::TCPProtocol;

#[derive(Message)]
#[rtype(result = "()")]
pub struct ForwardPumpExpense {
    pub pump_address: String,
    pub expense: Expense,
}
#[allow(dead_code)]
pub struct RegionalAdminHandler {
    reg_admin_id: String,
    writer: Option<OwnedWriteHalf>,
    reader: Option<OwnedReadHalf>,
    registry: Addr<RegistryActor>,
    persistence: Addr<PersistenceActor>,
    reader_task_cancel_token: Option<CancellationToken>,
}

impl RegionalAdminHandler {
    pub fn new(
        stream: TcpStream,
        _ctx: &mut Context<Self>,
        reg_admin_id: String,
        registry: Addr<RegistryActor>,
        persistence: Addr<PersistenceActor>,
    ) -> Self {
        let (read, write) = stream.into_split();

        regional_admin_info!(
            "[RegionalAdminHandler {}] AdminRegional connected!",
            reg_admin_id
        );
        RegionalAdminHandler {
            reg_admin_id,
            writer: Some(write),
            reader: Some(read),
            registry,
            persistence,
            reader_task_cancel_token: None,
        }
    }

    fn spawn_read_loop(&mut self, ctx: &mut Context<Self>, cancel_token: CancellationToken) {
        let mut reader = self.reader.take().expect("reader missing");
        let addr = ctx.address();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel_token.cancelled() => {
                        regional_admin_debug!("RegionalAdminHandler reader task cancelled gracefully");
                        break;
                    }

                    msg_type_result = TCPProtocol::receive_msg_type_from_reader(&mut reader) => {
                        match msg_type_result {
                            Ok(msg_type) => match msg_type {
                                MsgType::PumpExpense => {
                                    match TCPProtocol::receive_msg_from_reader(&mut reader).await {
                                        Ok(RegionalAdminMessage::PumpExpense { pump_address, expense }) => {
                                            addr.do_send(ForwardPumpExpense { pump_address, expense });
                                            break;
                                        }
                                        Err(e) => {
                                            regional_admin_debug!("Error parsing PumpExpense: {}", e);
                                            break;
                                        }
                                    }
                                }
                                _ => {
                                    regional_admin_debug!("Unexpected MsgType received: {:?}", msg_type);
                                }
                            },
                            Err(_) => {
                                regional_admin_debug!("Connection to RegionalAdmin closed");
                                break;
                            }
                        }
                    }
                }
            }
            regional_admin_debug!("RegionalAdminHandler TCP reader task terminated");
        });
    }

    pub fn send_msg<T: serde::Serialize>(
        &mut self,
        ctx: &mut Context<Self>,
        msg_type: MsgType,
        payload: &T,
    ) {
        let serialized = match serde_json::to_string(payload) {
            Ok(s) => s,
            Err(e) => {
                regional_admin_error!("serialize error: {}", e);
                return;
            }
        };

        if let Some(mut writer) = self.writer.take() {
            let fut = async move {
                let res = TCPProtocol::send_with_writer(&mut writer, msg_type, &serialized).await;
                (writer, res)
            }
            .into_actor(self)
            .map(|(writer, res), actor, _ctx| {
                actor.writer = Some(writer);
                if let Err(e) = res {
                    regional_admin_error!("send error: {}", e);
                }
            });

            ctx.spawn(fut);
        }
    }
}

impl Actor for RegionalAdminHandler {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        regional_admin_info!(
            "[RegionalAdminHandler {}] Actor started.",
            self.reg_admin_id
        );

        let cancel_token = CancellationToken::new();
        self.reader_task_cancel_token = Some(cancel_token.clone());
        self.spawn_read_loop(ctx, cancel_token);
    }

    fn stopping(&mut self, _ctx: &mut Self::Context) -> actix::Running {
        if let Some(token) = &self.reader_task_cancel_token {
            token.cancel();
            regional_admin_debug!("Cancelling RegionalHandler reader task...");
        }
        actix::Running::Stop
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        regional_admin_info!(
            "[RegionalAdminHandler {}] Actor stopped!",
            self.reg_admin_id,
        );
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct Disconnect;

impl Handler<Disconnect> for RegionalAdminHandler {
    type Result = ();

    fn handle(&mut self, _msg: Disconnect, ctx: &mut Self::Context) {
        regional_admin_debug!(
            "[RegionalAdminHandler {}] RegionalAdmin disconnected! Cerrando actor...",
            self.reg_admin_id
        );
        ctx.stop();
    }
}

impl Handler<ForwardPumpExpense> for RegionalAdminHandler {
    type Result = ();

    fn handle(&mut self, msg: ForwardPumpExpense, ctx: &mut Self::Context) {
        let company_id = msg.expense.company_id;
        let registry = self.registry.clone();
        let expense_copy = msg.expense.clone();
        let expense = msg.expense;
        let pump_address = msg.pump_address;

        // 1) Pedir CompanyHandler al registry
        async move {
            let maybe_company_addr = registry
                .send(GetCompanyAddr { company_id })
                .await
                .unwrap_or(None);

            (maybe_company_addr, expense)
        }
        .into_actor(self)
        .then(|(maybe_company_addr, expense), actor, ctx| {
            if let Some(company_addr) = maybe_company_addr {
                // 2) Forwardear gasto al CompanyHandler
                async move {
                    company_addr
                        .send(ProcessPumpExpense {
                            expense: expense_copy,
                        })
                        .await
                        .unwrap_or(false)
                }
                .into_actor(actor)
                .map(|response, actor, ctx| {
                    // 3) Enviar respuesta al RegionalAdmin
                    actor.send_msg(
                        ctx,
                        MsgType::PaymentProcessed,
                        &CompanyMessage::PaymentProcessed {
                            pump_address,
                            expense,
                            accepted: response,
                        },
                    );
                })
                .spawn(ctx);
            } else {
                // Empresa no encontrada
                let fail = CompanyMessage::PaymentProcessed {
                    pump_address,
                    expense,
                    accepted: false,
                };
                actor.send_msg(ctx, MsgType::PaymentProcessed, &fail);
            }

            async {}.into_actor(actor)
        })
        .spawn(ctx);
    }
}
