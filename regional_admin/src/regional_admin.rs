use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::constants::{COMPANY_LEADER_PORT, LOCALHOST, get_province_name};
use common::message::{CompanyMessage, MsgType, RegionalAdminMessage};
use common::{crash_info, election_debug, election_info, fuel_debug, fuel_info, leader_info};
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
    pub fn new(province_id: u32, address: String) -> Self {
        let province_name = get_province_name(province_id).unwrap_or("Unknown");
        election_info!(
            "Creating RegionalAdmin for {} (ID: {}) on {}",
            province_name,
            province_id,
            address
        );
        Self {
            address,
            id: province_id,
            pump_connections: HashMap::new(),
            company_connections: HashMap::new(),
        }
    }

    pub fn start_pump_listener(&self, ctx: &mut Context<Self>) {
        let listen_address = self.address.clone();
        let admin_addr = ctx.address();
        let province_id = self.id;
        let province_name = get_province_name(province_id).unwrap_or("Unknown");

        election_info!(
            "RegionalAdmin for {} (ID: {}) starting pump listener on {}",
            province_name,
            province_id,
            listen_address
        );

        actix::spawn(async move {
            let listener = match TcpListener::bind(&listen_address).await {
                Ok(l) => {
                    leader_info!(
                        "RegionalAdmin for {} (ID: {}) listening for gas pumps on: {}",
                        province_name,
                        province_id,
                        listen_address
                    );
                    l
                }
                Err(e) => {
                    crash_info!("Failed to bind TcpListener on {}: {}", listen_address, e);
                    return;
                }
            };

            loop {
                match listener.accept().await {
                    Ok((stream, peer_address)) => {
                        fuel_info!(
                            "RegionalAdmin for {} (ID: {}) accepted gas pump connection from: {}",
                            province_name,
                            province_id,
                            peer_address
                        );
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
                        crash_info!(
                            "RegionalAdmin for {} (ID: {}) failed to accept connection: {}",
                            province_name,
                            province_id,
                            e
                        );
                        continue;
                    }
                }
            }
        });
    }

    pub fn connect_to_company_leader(&self, ctx: &mut Context<Self>) {
        let admin_addr = ctx.address();
        let province_id = self.id;
        let province_name = get_province_name(province_id).unwrap_or("Unknown");
        let company_id = 0; // For now, connect to company 0 (main company leader)
        let company_addr = format!("{}:{}", LOCALHOST, COMPANY_LEADER_PORT);

        election_info!(
            "RegionalAdmin for {} (ID: {}) connecting to Company Leader at {}",
            province_name,
            province_id,
            company_addr
        );

        actix::spawn(async move {
            match TcpStream::connect(&company_addr).await {
                Ok(mut stream) => {
                    leader_info!(
                        "RegionalAdmin for {} (ID: {}) connected to Company Leader at {}",
                        province_name,
                        province_id,
                        company_addr
                    );

                    // HANDSHAKE
                    use tokio::io::AsyncWriteExt;
                    let handshake = format!("REGIONAL {}\n", province_id);
                    if let Err(e) = stream.write_all(handshake.as_bytes()).await {
                        crash_info!(
                            "RegionalAdmin for {} (ID: {}) failed to send handshake to Company Leader: {}",
                            province_name,
                            province_id,
                            e
                        );
                        return;
                    }
                    if let Err(e) = stream.flush().await {
                        crash_info!(
                            "RegionalAdmin for {} (ID: {}) failed to flush handshake to Company Leader: {}",
                            province_name,
                            province_id,
                            e
                        );
                        return;
                    }

                    election_debug!(
                        "RegionalAdmin for {} (ID: {}) sent handshake to Company Leader",
                        province_name,
                        province_id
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
                    crash_info!(
                        "RegionalAdmin for {} (ID: {}) failed to connect to Company Leader at {}: {}",
                        province_name,
                        province_id,
                        company_addr,
                        e
                    );
                }
            }
        });
    }
}

impl Actor for RegionalAdmin {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        let province_name = get_province_name(self.id).unwrap_or("Unknown");
        leader_info!(
            "RegionalAdmin for {} (ID: {}) actor started",
            province_name,
            self.id
        );
        self.connect_to_company_leader(ctx);
        self.start_pump_listener(ctx);
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        let province_name = get_province_name(self.id).unwrap_or("Unknown");
        crash_info!(
            "RegionalAdmin for {} (ID: {}) actor stopped",
            province_name,
            self.id
        );
    }
}

impl Handler<PumpConnection> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: PumpConnection, _ctx: &mut Self::Context) -> Self::Result {
        fuel_info!(
            "📡 RegionalAdmin {} storing connection for pump: {}",
            self.id,
            msg.pump_address
        );
        self.pump_connections
            .insert(msg.pump_address.clone(), msg.connection);

        election_debug!(
            "RegionalAdmin {} now has {} pump connections",
            self.id,
            self.pump_connections.len()
        );
    }
}

impl Handler<StoreCompanyConnection> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: StoreCompanyConnection, _ctx: &mut Self::Context) -> Self::Result {
        leader_info!(
            "🏢 RegionalAdmin {} storing connection for company_id: {}",
            self.id,
            msg.company_id
        );
        self.company_connections
            .insert(msg.company_id, msg.connection);

        election_debug!(
            "RegionalAdmin {} now has {} company connections",
            self.id,
            self.company_connections.len()
        );
    }
}

impl Handler<PumpExpense> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: PumpExpense, _ctx: &mut Self::Context) -> Self::Result {
        fuel_info!(
            "💰 RegionalAdmin {} processing expense from pump {}: company_id={}, card_id={}, total=${}, date={}",
            self.id,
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

            fuel_debug!(
                "✅ RegionalAdmin {} forwarded expense from pump '{}' to company {}",
                self.id,
                msg.pump_address,
                company_id
            );
        } else {
            crash_info!(
                "❌ RegionalAdmin {} no connection found for company_id {}, cannot forward expense from pump '{}'",
                self.id,
                company_id,
                msg.pump_address
            );

            // Log available connections for debugging
            election_debug!(
                "RegionalAdmin {} available company connections: {:?}",
                self.id,
                self.company_connections.keys().collect::<Vec<_>>()
            );
        }
    }
}

impl Handler<CompanyPaymentProcessed> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: CompanyPaymentProcessed, _ctx: &mut Self::Context) -> Self::Result {
        if msg.accepted {
            fuel_info!(
                "✅ RegionalAdmin {} payment ACCEPTED for pump '{}': company_id={}, card_id={}, total=${}",
                self.id,
                msg.gas_pump_address,
                msg.expense.company_id,
                msg.expense.card_id,
                msg.expense.total
            );
        } else {
            crash_info!(
                "❌ RegionalAdmin {} payment REJECTED for pump '{}': company_id={}, card_id={}, total=${}",
                self.id,
                msg.gas_pump_address,
                msg.expense.company_id,
                msg.expense.card_id,
                msg.expense.total
            );
        }

        if let Some(conn_addr) = self.pump_connections.get(&msg.gas_pump_address) {
            let response = CompanyMessage::PaymentProcessed {
                pump_address: msg.gas_pump_address.clone(),
                expense: msg.expense.clone(),
                accepted: msg.accepted,
            };

            conn_addr.do_send(SendToClient::new(MsgType::PaymentProcessed, response));

            fuel_debug!(
                "📤 RegionalAdmin {} sent payment confirmation to pump '{}'",
                self.id,
                msg.gas_pump_address
            );
        } else {
            crash_info!(
                "❌ RegionalAdmin {} no connection found for pump '{}' to send payment confirmation",
                self.id,
                msg.gas_pump_address
            );

            // Log available pump connections for debugging
            election_debug!(
                "RegionalAdmin {} available pump connections: {:?}",
                self.id,
                self.pump_connections.keys().collect::<Vec<_>>()
            );
        }
    }
}
