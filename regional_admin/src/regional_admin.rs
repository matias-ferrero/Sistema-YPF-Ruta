use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::message::{CompanyMessage, MsgType, RegionalAdminMessage};
use common::tcp_protocol::TCPProtocol;
use log::{debug, error};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};

use crate::message::{CompanyPaymentProcessed, PumpExpense};

/*
 * RegionalAdmin Actor:
 *     - Listens for incoming TCP connections from gas pumps and companies.
 *     - Handles each connection.
 */

#[allow(dead_code)]
pub struct RegionalAdmin {
    address: String,
    id: u32,
    server_writer: OwnedWriteHalf,
    server_reader: OwnedReadHalf,
}

impl RegionalAdmin {
    pub fn new(
        address: String,
        id: u32,
        server_writer: OwnedWriteHalf,
        server_reader: OwnedReadHalf,
    ) -> Self {
        Self {
            address,
            id,
            server_writer,
            server_reader,
        }
    }

    pub fn start_listener(&self, ctx: &mut Context<Self>) {
        let listen_address = self.address.clone();
        let admin_addr = ctx.address();

        tokio::spawn(async move {
            let listener = match TcpListener::bind(&listen_address).await {
                Ok(l) => {
                    debug!("RegionalAdmin listening on: {}", listen_address);
                    l
                }
                Err(e) => {
                    error!("Failed to bind TcpListener on {}: {}", listen_address, e);
                    return;
                }
            };

            loop {
                match listener.accept().await {
                    Ok((stream, peer_address)) => {
                        debug!("New connection accepted from: {}", peer_address);
                        let admin_addr = admin_addr.clone();
                        tokio::spawn(async move {
                            Self::handle_tcp_stream(stream, admin_addr).await;
                        });
                    }
                    Err(e) => {
                        error!("Failed to accept connection: {}", e);
                        continue;
                    }
                }
            }
        });
    }

    async fn handle_tcp_stream(stream: TcpStream, admin_addr: Addr<RegionalAdmin>) {
        let peer_addr = stream
            .peer_addr()
            .map(|a| a.to_string())
            .unwrap_or_else(|_| "Unknown".to_string());

        debug!("Handling TCP stream from gas pump: {}", peer_addr);

        let (mut reader, _writer) = stream.into_split();

        loop {
            let msg_type = match TCPProtocol::receive_msg_type_from_reader(&mut reader).await {
                Ok(msg_type) => msg_type,
                Err(e) => {
                    debug!("Failed to receive message type from {}: {}", peer_addr, e);
                    break;
                }
            };

            match msg_type {
                MsgType::PumpExpense => {
                    match TCPProtocol::receive_msg_from_reader::<RegionalAdminMessage>(&mut reader)
                        .await
                    {
                        Ok(RegionalAdminMessage::PumpExpense {
                            pump_address,
                            expense,
                        }) => {
                            debug!("Received expense from pump {}: {:?}", peer_addr, expense);
                            let pump_expense = PumpExpense::new(pump_address, expense);
                            admin_addr.do_send(pump_expense);
                        }
                        Err(e) => {
                            error!("Failed to parse PumpExpense from {}: {}", peer_addr, e);
                            break;
                        }
                    }
                }
                MsgType::PaymentProcessed => {
                    match TCPProtocol::receive_msg_from_reader::<CompanyMessage>(&mut reader).await
                    {
                        Ok(CompanyMessage::PaymentProcessed {
                            pump_address,
                            expense,
                        }) => {
                            debug!(
                                "Received payment processed from company {}: {:?}",
                                peer_addr, expense
                            );
                            let payment_processed =
                                CompanyPaymentProcessed::new(pump_address, expense);
                            admin_addr.do_send(payment_processed);
                        }
                        Err(e) => {
                            error!("Failed to parse PaymentProcessed from {}: {}", peer_addr, e);
                            break;
                        }
                    }
                }
                _ => {
                    debug!(
                        "Unexpected message type received from {}: {:?}",
                        peer_addr, msg_type
                    );
                    break;
                }
            }
        }

        debug!("Connection handler for {} terminated", peer_addr);
    }
}

impl Actor for RegionalAdmin {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        debug!("RegionalAdmin actor started");
        self.start_listener(ctx);
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        debug!("RegionalAdmin actor stopped");
    }
}

impl Handler<PumpExpense> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: PumpExpense, _ctx: &mut Self::Context) -> Self::Result {
        debug!(
            "Processing expense from pump {}: company_id={}, card_id={}, total={}, date={}",
            msg.pump_address,
            msg.expense.company_id,
            msg.expense.card_id,
            msg.expense.total,
            msg.expense.date
        );

        // TODO: Forward expense to company with the gas pump address
    }
}

impl Handler<CompanyPaymentProcessed> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: CompanyPaymentProcessed, _ctx: &mut Self::Context) -> Self::Result {
        debug!(
            "Payment processed for expense: company_id={}, card_id={}, total={}",
            msg.expense.company_id, msg.expense.card_id, msg.expense.total
        );

        // TODO: send confirmation back to the gas pump
    }
}
