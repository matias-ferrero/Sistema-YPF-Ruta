use actix::prelude::*;
use common::message::{CompanyMessage, MsgType, RegionalAdminMessage};
use common::tcp_protocol::TCPProtocol;
use common::{crash_info, election_debug, fuel_debug, fuel_info, leader_debug};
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
        fuel_debug!("📡 Starting ConnectionActor for peer: {}", peer_address);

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
        fuel_debug!("🔄 Starting reader task for peer: {}", peer_address);

        actix::spawn(async move {
            loop {
                tokio::select! {
                    msg_type_result = TCPProtocol::receive_msg_type_from_reader(&mut reader) => {
                        match msg_type_result {
                            Ok(msg_type) => {
                                election_debug!("📨 ConnectionActor received {:?} from {}", msg_type, peer_address);

                                match msg_type {
                                    MsgType::PumpExpense => {
                                        match TCPProtocol::receive_msg_from_reader::<RegionalAdminMessage>(&mut reader).await {
                                            Ok(RegionalAdminMessage::PumpExpense { pump_address, expense }) => {
                                                fuel_info!("💰 Received PumpExpense from {}: company_id={}, total=${}",
                                                    pump_address, expense.company_id, expense.total);

                                                let pump_expense = PumpExpense::with_connection(
                                                    pump_address.clone(),
                                                    expense,
                                                    conn_addr.clone(),
                                                );
                                                admin_addr.do_send(pump_expense);
                                            }
                                            Err(e) => {
                                                crash_info!("❌ Error parsing PumpExpense from {}: {}", peer_address, e);
                                                break;
                                            }
                                        }
                                    },
                                    MsgType::PaymentProcessed => {
                                        match TCPProtocol::receive_msg_from_reader::<CompanyMessage>(&mut reader).await {
                                            Ok(CompanyMessage::PaymentProcessed { pump_address, expense, accepted}) => {
                                                if accepted {
                                                    fuel_info!("✅ Received PaymentProcessed ACCEPTED from {}: pump={}, total=${}",
                                                        peer_address, pump_address, expense.total);
                                                } else {
                                                    crash_info!("❌ Received PaymentProcessed REJECTED from {}: pump={}, total=${}",
                                                        peer_address, pump_address, expense.total);
                                                }

                                                let payment_processed = CompanyPaymentProcessed::new(pump_address.clone(), expense, accepted);
                                                admin_addr.do_send(payment_processed);
                                            }
                                            Err(e) => {
                                                crash_info!("❌ Error parsing PaymentProcessed from {}: {}", peer_address, e);
                                                break;
                                            }
                                        }
                                    },
                                    _ => {
                                        election_debug!("❓ ConnectionActor unexpected MsgType from {}: {:?}", peer_address, msg_type);
                                    }
                                }
                            },
                            Err(_) => {
                                fuel_debug!("🔌 Connection to {} closed", peer_address);
                                break;
                            }
                        }
                    }
                }
            }
            leader_debug!(
                "🛑 ConnectionActor TCP reader task terminated for {}",
                peer_address
            );
        });
    }
}

fn process_result<T, E: std::fmt::Debug>(result: Result<T, E>, msg_type: MsgType) {
    match result {
        Ok(_) => fuel_debug!("✅ Sent message of type {:?}", msg_type),
        Err(e) => error!("❌ Failed to send message {:?}: {:?}", msg_type, e),
    }
}

impl Actor for RegionalAdminConnectionActor {
    type Context = Context<Self>;
}

impl<T: Serialize + 'static> Handler<SendToClient<T>> for RegionalAdminConnectionActor {
    type Result = ();

    fn handle(&mut self, msg: SendToClient<T>, ctx: &mut Self::Context) -> Self::Result {
        fuel_debug!("📤 ConnectionActor sending {:?} message", msg.msg_type);

        if let Some(mut writer) = self.writer.take() {
            let msg_type = msg.msg_type;
            let fut = async move {
                let send_result =
                    TCPProtocol::send_with_writer(&mut writer, msg_type.clone(), &msg.msg).await;
                process_result(send_result, msg_type.clone());
                (writer, msg_type)
            }
            .into_actor(self)
            .map(|(writer, msg_type), actor, _ctx| {
                actor.writer = Some(writer);
                fuel_debug!(
                    "✅ ConnectionActor message {:?} sent successfully",
                    msg_type
                );
            });

            ctx.wait(fut);
        } else {
            crash_info!("❌ ConnectionActor TCP writer not available - cannot send message");
        }
    }
}
