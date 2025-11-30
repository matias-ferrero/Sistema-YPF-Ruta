use actix::prelude::*;
use common::message::{CompanyMessage, MsgType, RegionalAdminMessage};
use common::tcp_protocol::TCPProtocol;
use log::{debug, error};
use serde::Serialize;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::message::{CompanyPaymentProcessed, PumpExpense};
use crate::regional_admin::RegionalAdmin;

#[derive(Message)]
#[rtype(result = "()")]
pub struct SendToClient<T: Serialize + 'static> {
    pub msg_type: MsgType,
    pub msg: T,
}

impl<T: Serialize + 'static> SendToClient<T> {
    pub fn new(msg_type: MsgType, msg: T) -> Self {
        Self { msg_type, msg }
    }
}

pub struct RegionalAdminConnectionActor {
    writer: Option<OwnedWriteHalf>,
}

impl RegionalAdminConnectionActor {
    pub fn start(
        reader: OwnedReadHalf,
        writer: OwnedWriteHalf,
        admin_addr: Addr<RegionalAdmin>,
        peer_address: String,
    ) -> Addr<Self> {
        debug!("Starting ConnectionActor for peer: {}", peer_address);

        Self::create(|ctx| {
            let conn_addr = ctx.address();
            Self::spawn_reader_task(reader, admin_addr.clone(), peer_address.clone(), conn_addr);

            Self {
                writer: Some(writer),
            }
        })
    }

    fn spawn_reader_task(
        mut reader: OwnedReadHalf,
        admin_addr: Addr<RegionalAdmin>,
        peer_address: String,
        conn_addr: Addr<RegionalAdminConnectionActor>,
    ) {
        actix::spawn(async move {
            loop {
                tokio::select! {
                    msg_type_result = TCPProtocol::receive_msg_type_from_reader(&mut reader) => {
                        match msg_type_result {
                            Ok(msg_type) => {
                                let should_break = match msg_type {
                                    MsgType::PumpExpense => {
                                        Self::handle_pump_expense(&mut reader, &admin_addr, &conn_addr, &peer_address).await
                                    },
                                    MsgType::PaymentProcessed => {
                                        Self::handle_payment_processed(&mut reader, &admin_addr, &peer_address).await
                                    },
                                    _ => {
                                        debug!("Unexpected MsgType received: {:?}", msg_type);
                                        false
                                    }
                                };
                                if should_break {
                                    break;
                                }
                            },
                            Err(_) => {
                                debug!("Connection to gas pump closed");
                                break;
                            }
                        }
                    }
                }
            }
        });
    }

    async fn handle_pump_expense(
        reader: &mut OwnedReadHalf,
        admin_addr: &Addr<RegionalAdmin>,
        conn_addr: &Addr<RegionalAdminConnectionActor>,
        peer_address: &str,
    ) -> bool {
        match TCPProtocol::receive_msg_from_reader::<RegionalAdminMessage>(reader).await {
            Ok(RegionalAdminMessage::PumpExpense { pump_address, expense }) => {
                debug!("Received PumpExpense from {}: {:?}", pump_address, expense);
                let pump_expense = PumpExpense::with_connection(
                    pump_address.clone(),
                    expense,
                    conn_addr.clone(),
                );
                admin_addr.do_send(pump_expense);
                false
            }
            Err(e) => {
                error!("Error parsing PumpExpense from {}: {}", peer_address, e);
                true
            }
        }
    }

    async fn handle_payment_processed(
        reader: &mut OwnedReadHalf,
        admin_addr: &Addr<RegionalAdmin>,
        peer_address: &str,
    ) -> bool {
        match TCPProtocol::receive_msg_from_reader::<CompanyMessage>(reader).await {
            Ok(CompanyMessage::PaymentProcessed { pump_address, expense, accepted }) => {
                debug!("Received PaymentProcessed from {}: {:?}", pump_address, expense);
                let payment_processed = CompanyPaymentProcessed::new(pump_address.clone(), expense, accepted);
                admin_addr.do_send(payment_processed);
                false
            }
            Err(e) => {
                error!("Error parsing PaymentProcessed from {}: {}", peer_address, e);
                true
            }
        }
    }
}

impl Actor for RegionalAdminConnectionActor {
    type Context = Context<Self>;
}

impl<T: Serialize + 'static> Handler<SendToClient<T>> for RegionalAdminConnectionActor {
    type Result = ();

    fn handle(&mut self, msg: SendToClient<T>, ctx: &mut Self::Context) -> Self::Result {
        if let Some(mut writer) = self.writer.take() {
            let fut = async move {
                let result =
                    TCPProtocol::send_with_writer(&mut writer, msg.msg_type, &msg.msg).await;
                (writer, result)
            }
            .into_actor(self)
            .map(|(writer, result), actor, _ctx| {
                actor.writer = Some(writer);
                match result {
                    Ok(()) => {
                        debug!("Message sent to regional admin successfully");
                    }
                    Err(e) => {
                        debug!("Failed to send message to regional admin: {}", e);
                    }
                }
            });

            ctx.wait(fut);
        } else {
            error!("TCP writer not available - cannot send message");
        }
    }
}
