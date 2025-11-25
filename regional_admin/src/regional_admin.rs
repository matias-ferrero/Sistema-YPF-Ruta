use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::constants::{COMPANY_LEADER_PORT, LOCALHOST};
use common::message::{CompanyMessage, MsgType, RegionalAdminMessage};
use log::{debug, error};
use std::collections::HashMap;
use tokio::net::{TcpListener, TcpStream};

use crate::connection_actor::{RegionalAdminConnectionActor, SendToClient};
use crate::message::{
    CompanyPaymentProcessed, PumpConnection, PumpExpense, StoreCompanyConnection,
};

/*
 * RegionalAdmin Actor:
 *     - Listens for incoming TCP connections from gas pumps (SERVER role).
 *     - Connects to Company Leader(s) to forward expenses (CLIENT role).
 *     - Maintains mappings:
 *       - pump_address -> ConnectionActor (for responses to pumps)
 *       - company_id -> ConnectionActor (for forwarding to companies)
 */
#[allow(dead_code)]
pub struct RegionalAdmin {
    address: String,
    id: u32,
    pump_connections: HashMap<String, Addr<RegionalAdminConnectionActor>>,
    company_connections: HashMap<u32, Addr<RegionalAdminConnectionActor>>,
}

impl RegionalAdmin {
    pub fn new(id: u32, address: String) -> Self {
        Self {
            address,
            id,
            pump_connections: HashMap::new(),
            company_connections: HashMap::new(),
        }
    }

    pub fn start_pump_listener(&self, ctx: &mut Context<Self>) {
        let listen_address = self.address.clone();
        let admin_addr = ctx.address();

        actix::spawn(async move {
            let listener = match TcpListener::bind(&listen_address).await {
                Ok(l) => {
                    debug!(
                        "RegionalAdmin listening for gas pumps on: {}",
                        listen_address
                    );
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
                        debug!("New gas pump connection accepted from: {}", peer_address);
                        let (reader, writer) = stream.into_split();
                        let conn_actor = RegionalAdminConnectionActor::start(
                            reader,
                            writer,
                            admin_addr.clone(),
                            peer_address.to_string(),
                        );

                        admin_addr.do_send(PumpConnection {
                            pump_address: peer_address.to_string(),
                            connection: conn_actor,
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

    pub fn connect_to_company_leader(&self, ctx: &mut Context<Self>) {
        let admin_addr = ctx.address();
        let regional_id = self.id;
        let company_id = 0; // For now, connect to company 0 (main company leader)
        let company_addr = format!("{}:{}", LOCALHOST, COMPANY_LEADER_PORT);
        debug!(
            "RegionalAdmin {} connecting to Company Leader at {}",
            regional_id, company_addr
        );

        actix::spawn(async move {
            match TcpStream::connect(&company_addr).await {
                Ok(mut stream) => {
                    debug!(
                        "RegionalAdmin {} connected to Company Leader at {}",
                        regional_id, company_addr
                    );

                    // HANDSHAKE
                    use tokio::io::AsyncWriteExt;
                    let handshake = format!("REGIONAL {}\n", regional_id);
                    if let Err(e) = stream.write_all(handshake.as_bytes()).await {
                        error!("Failed to send handshake to Company Leader: {}", e);
                        return;
                    }
                    if let Err(e) = stream.flush().await {
                        error!("Failed to flush handshake to Company Leader: {}", e);
                        return;
                    }
                    debug!(
                        "RegionalAdmin {} sent handshake to Company Leader",
                        regional_id
                    );

                    let peer_address = match stream.peer_addr() {
                        Ok(addr) => addr.to_string(),
                        Err(_) => company_addr.clone(),
                    };

                    let (reader, writer) = stream.into_split();
                    let conn_actor = RegionalAdminConnectionActor::start(
                        reader,
                        writer,
                        admin_addr.clone(),
                        peer_address,
                    );

                    admin_addr.do_send(StoreCompanyConnection {
                        company_id,
                        connection: conn_actor,
                    });
                }
                Err(e) => {
                    error!(
                        "Failed to connect to Company Leader at {}: {}",
                        company_addr, e
                    );
                }
            }
        });
    }
}

impl Actor for RegionalAdmin {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        debug!("RegionalAdmin actor started (ID: {})", self.id);
        self.connect_to_company_leader(ctx);
        self.start_pump_listener(ctx);
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        debug!("RegionalAdmin actor stopped");
    }
}

impl Handler<PumpConnection> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: PumpConnection, _ctx: &mut Self::Context) -> Self::Result {
        debug!("Storing connection for new pump: {}", msg.pump_address);
        self.pump_connections
            .insert(msg.pump_address.clone(), msg.connection);
    }
}

impl Handler<StoreCompanyConnection> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: StoreCompanyConnection, _ctx: &mut Self::Context) -> Self::Result {
        debug!("Storing connection for company_id: {}", msg.company_id);
        self.company_connections
            .insert(msg.company_id, msg.connection);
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

        let company_id = msg.expense.company_id;
        if let Some(company_conn) = self.company_connections.get(&company_id) {
            let regional_msg = RegionalAdminMessage::PumpExpense {
                pump_address: msg.pump_address.clone(),
                expense: msg.expense.clone(),
            };

            company_conn.do_send(SendToClient::new(MsgType::PumpExpense, regional_msg));

            debug!(
                "Forwarded expense from pump '{}' to company {}",
                msg.pump_address, company_id
            );
        } else {
            error!(
                "No connection found for company_id {}, cannot forward expense",
                company_id
            );
        }
    }
}

impl Handler<CompanyPaymentProcessed> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: CompanyPaymentProcessed, _ctx: &mut Self::Context) -> Self::Result {
        debug!(
            "Payment processed for pump '{}': company_id={}, card_id={}, total={}",
            msg.gas_pump_address, msg.expense.company_id, msg.expense.card_id, msg.expense.total
        );

        if let Some(conn_addr) = self.pump_connections.get(&msg.gas_pump_address) {
            let response = CompanyMessage::PaymentProcessed {
                pump_address: msg.gas_pump_address.clone(),
                expense: msg.expense.clone(),
                accepted: msg.accepted,
            };

            conn_addr.do_send(SendToClient::new(MsgType::PaymentProcessed, response));

            debug!(
                "Sent payment confirmation to pump '{}'",
                msg.gas_pump_address
            );
        } else {
            error!(
                "No connection found for pump '{}' to send payment confirmation",
                msg.gas_pump_address
            );
        }
    }
}
