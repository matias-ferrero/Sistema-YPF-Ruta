use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::constants::{COMPANY_LEADER_PORT, LOCALHOST, get_province_name};
use common::message::{Expense, MsgType, RegionalAdminMessage};
use common::tcp_protocol::TCPProtocol;
use common::{crash_info, election_debug, election_info, fuel_debug, fuel_info, leader_info};
use log::debug;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::connection_actor::RegionalAdminConnectionActor;
use crate::message::*;

#[derive(Clone, Debug)]
pub enum PendingMessageType {
    PaymentProcessed { expense: Expense, accepted: bool },
    // TODO: Future message types
}

#[derive(Clone, Debug)]
pub struct PendingMessage {
    pub msg_type: MsgType,
    pub message: PendingMessageType,
    pub timestamp: u64,
}

/*
 * RegionalAdmin Actor:
 *     - Listens for incoming TCP connections from gas pumps (SERVER role).
 *     - Connects to Company Leader(s) to forward expenses (CLIENT role).
 *     - Maintains mappings:
 *       - pump_address -> ConnectionActor (for responses to pumps)
 *       - company_id -> ConnectionActor (for forwarding to companies)
 *     - Buffers messages in-memory for disconnected pumps (indexed by pump_address and msg_type)
 *     - NO DISK PERSISTENCE (WAL is Company's responsibility)
 */
#[allow(dead_code)]
pub struct RegionalAdmin {
    address: String,
    id: u32,
    pump_connections: HashMap<String, Addr<RegionalAdminConnectionActor>>, // TODO: Pump connections must be leaders
    company_connection: Option<Addr<RegionalAdminConnectionActor>>,
    pending_messages: HashMap<String, Vec<PendingMessage>>,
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
            company_connection: None,
            pending_messages: HashMap::new(),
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

                        let (read_half, write_half) = stream.into_split();
                        let mut buf_reader = tokio::io::BufReader::new(read_half);
                        let mut handshake = String::new();

                        match buf_reader.read_line(&mut handshake).await {
                            Ok(_) => {
                                let pump_address = if let Some(addr) =
                                    handshake.strip_prefix("PUMP ")
                                {
                                    addr.trim().to_string()
                                } else {
                                    crash_info!(
                                        "❌ RegionalAdmin for {} (ID: {}) received invalid handshake from {}: {}",
                                        province_name,
                                        province_id,
                                        peer_address,
                                        handshake.trim()
                                    );
                                    continue;
                                };

                                fuel_info!(
                                    "✅ RegionalAdmin for {} (ID: {}) received handshake from pump: {}",
                                    province_name,
                                    province_id,
                                    pump_address
                                );

                                let reader = buf_reader.into_inner();
                                let conn_actor = RegionalAdminConnectionActor::start(
                                    reader,
                                    write_half,
                                    admin_addr.clone(),
                                    pump_address.clone(),
                                );

                                admin_addr.do_send(PumpConnection {
                                    pump_address,
                                    connection: conn_actor,
                                });
                            }
                            Err(e) => {
                                crash_info!(
                                    "❌ RegionalAdmin for {} (ID: {}) failed to read handshake from {}: {}",
                                    province_name,
                                    province_id,
                                    peer_address,
                                    e
                                );
                                continue;
                            }
                        }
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

        let company_address = format!("{}:{}", LOCALHOST, COMPANY_LEADER_PORT);
        election_info!(
            "RegionalAdmin for {} (ID: {}) connecting to Company Leader at {}",
            province_name,
            province_id,
            company_address
        );

        actix::spawn(async move {
            match TCPProtocol::new(&company_address).await {
                Ok(company_leader_tcp_protocol) => {
                    leader_info!(
                        "RegionalAdmin for {} (ID: {}) connected to Company Leader at {}",
                        province_name,
                        province_id,
                        company_address,
                    );
                    let (reader, mut writer) = company_leader_tcp_protocol.into_split();

                    let handshake = format!("REGIONAL {}\n", province_id);
                    if let Err(e) = writer.write_all(handshake.as_bytes()).await {
                        crash_info!(
                            "RegionalAdmin for {} (ID: {}) failed to send handshake to Company Leader: {}",
                            province_name,
                            province_id,
                            e
                        );
                        return;
                    }
                    if let Err(e) = writer.flush().await {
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

                    let conn_actor = RegionalAdminConnectionActor::start(
                        reader,
                        writer,
                        admin_addr.clone(),
                        company_address.clone(),
                    );

                    admin_addr.do_send(StoreCompanyConnection {
                        connection: conn_actor,
                    });
                }
                Err(e) => {
                    crash_info!(
                        "RegionalAdmin for {} (ID: {}) failed to connect to Company Leader at {}: {}",
                        province_name,
                        province_id,
                        company_address,
                        e
                    );
                }
            }
        });
    }

    fn current_timestamp() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    }

    fn retry_pending_deliveries(&mut self, _ctx: &mut Context<Self>) {
        let pumps_with_pending: Vec<String> = self.pending_messages.keys().cloned().collect();

        for pump_address in pumps_with_pending {
            #[allow(clippy::collapsible_if)]
            if let Some(pump_conn_actor) = self.pump_connections.get(&pump_address) {
                if let Some(pending_msgs) = self.pending_messages.remove(&pump_address) {
                    fuel_info!(
                        "📤 RegionalAdmin {} delivering {} buffered messages to reconnected pump '{}'",
                        self.id,
                        pending_msgs.len(),
                        pump_address
                    );

                    for pending_msg in pending_msgs {
                        match pending_msg.message {
                            PendingMessageType::PaymentProcessed { expense, accepted } => {
                                pump_conn_actor.do_send(SendPaymentProcessedToPump {
                                    pump_address: pump_address.clone(),
                                    expense,
                                    accepted,
                                });
                            }
                        }
                    }
                }
            }
        }
    }

    fn buffer_msg(&mut self, address: &str, pending_msg: PendingMessage) {
        #[allow(clippy::unwrap_or_default)]
        self.pending_messages
            .entry(address.to_string())
            .or_insert_with(Vec::new)
            .push(pending_msg);

        fuel_debug!(
            "📦 RegionalAdmin {} buffered message for address '{}' (total buffered: {})",
            self.id,
            address,
            self.pending_messages.get(address).map_or(0, |v| v.len())
        );
    }

    fn send_ack_to_company(&self, pump_address: &str, expense: &Expense, msg_type: MsgType) {
        if let Some(company_conn_actor) = &self.company_connection {
            match msg_type {
                MsgType::PaymentProcessed => {
                    let ack_msg = RegionalAdminMessage::PaymentProcessedAck {
                        pump_address: pump_address.to_string(),
                        expense: expense.clone(),
                    };
                    company_conn_actor
                        .do_send(SendToClient::new(MsgType::PaymentProcessedAck, ack_msg));
                    fuel_debug!(
                        "✅ RegionalAdmin {} sent ACK to Company for pump '{}' expense ${}",
                        self.id,
                        pump_address,
                        expense.total
                    );
                }
                _ => {
                    fuel_debug!("No ACK needed for msg_type {:?}", msg_type);
                }
            }
        }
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
        ctx.run_interval(std::time::Duration::from_secs(5), |act, ctx| {
            act.retry_pending_deliveries(ctx);
        });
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
            .insert(msg.pump_address.clone(), msg.connection.clone());

        election_debug!(
            "RegionalAdmin {} now has {} pump connections",
            self.id,
            self.pump_connections.len()
        );

        if let Some(pending_msgs) = self.pending_messages.remove(&msg.pump_address) {
            fuel_info!(
                "📤 RegionalAdmin {} delivering {} buffered messages to reconnected pump '{}'",
                self.id,
                pending_msgs.len(),
                msg.pump_address
            );

            for pending_msg in pending_msgs {
                match pending_msg.message {
                    PendingMessageType::PaymentProcessed { expense, accepted } => {
                        msg.connection.do_send(SendPaymentProcessedToPump {
                            pump_address: msg.pump_address.clone(),
                            expense,
                            accepted,
                        });
                    }
                }
            }
        }
    }
}

impl Handler<StoreCompanyConnection> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: StoreCompanyConnection, _ctx: &mut Self::Context) -> Self::Result {
        leader_info!("🏢 Storing connection to Company Leader");
        self.company_connection = Some(msg.connection);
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

        if let Some(company_conn_actor) = &self.company_connection {
            let regional_msg = RegionalAdminMessage::PumpExpense {
                pump_address: msg.pump_address.clone(),
                expense: msg.expense.clone(),
            };

            company_conn_actor.do_send(SendToClient::new(MsgType::PumpExpense, regional_msg));

            fuel_debug!(
                "✅ RegionalAdmin {} forwarded expense from pump '{}' to Company Leader",
                self.id,
                msg.pump_address
            );
        } else {
            crash_info!(
                "❌ RegionalAdmin {} no connection found for Company Leader, cannot forward expense from pump '{}'",
                self.id,
                msg.pump_address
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
                msg.pump_address,
                msg.expense.company_id,
                msg.expense.card_id,
                msg.expense.total
            );
        } else {
            crash_info!(
                "❌ RegionalAdmin {} payment REJECTED for pump '{}': company_id={}, card_id={}, total=${}",
                self.id,
                msg.pump_address,
                msg.expense.company_id,
                msg.expense.card_id,
                msg.expense.total
            );
        }

        if let Some(pump_conn_actor) = self.pump_connections.get(&msg.pump_address) {
            fuel_debug!(
                "📤 RegionalAdmin {} sending PaymentProcessed to connected pump '{}'",
                self.id,
                msg.pump_address
            );
            pump_conn_actor.do_send(SendPaymentProcessedToPump {
                pump_address: msg.pump_address.clone(),
                expense: msg.expense.clone(),
                accepted: msg.accepted,
            });
        } else {
            fuel_info!(
                "⚠️ RegionalAdmin {} pump '{}' not in connections - buffering PaymentProcessed (waiting for pump to send next expense)",
                self.id,
                msg.pump_address
            );

            // Check if this message is already buffered to prevent duplicates
            let already_buffered = self.pending_messages
                .get(&msg.pump_address)
                .map(|msgs| {
                    msgs.iter().any(|pm| {
                        matches!(&pm.message, PendingMessageType::PaymentProcessed { expense, accepted }
                            if expense.card_id == msg.expense.card_id
                            && expense.total == msg.expense.total
                            && expense.date == msg.expense.date
                            && *accepted == msg.accepted)
                    })
                })
                .unwrap_or(false);

            if !already_buffered {
                let pending_msg = PendingMessage {
                    msg_type: MsgType::PaymentProcessed,
                    message: PendingMessageType::PaymentProcessed {
                        expense: msg.expense.clone(),
                        accepted: msg.accepted,
                    },
                    timestamp: Self::current_timestamp(),
                };

                self.buffer_msg(&msg.pump_address, pending_msg);
            }
        }
    }
}

impl Handler<SendToPumpSuccess> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: SendToPumpSuccess, _ctx: &mut Self::Context) -> Self::Result {
        fuel_debug!(
            "📤 RegionalAdmin {} confirmed successful delivery to pump '{}' for PaymentProcessed message",
            self.id,
            msg.pump_address
        );
        self.send_ack_to_company(&msg.pump_address, &msg.expense, MsgType::PaymentProcessed);
    }
}

impl Handler<SendToPumpFailed> for RegionalAdmin {
    type Result = ();

    fn handle(&mut self, msg: SendToPumpFailed, _ctx: &mut Self::Context) -> Self::Result {
        crash_info!(
            "❌ RegionalAdmin {} send FAILED for pump '{}', msg_type {:?} - connection broken",
            self.id,
            msg.pump_address,
            msg.msg_type
        );

        if self.pump_connections.remove(&msg.pump_address).is_some() {
            fuel_info!(
                "🔌 RegionalAdmin {} removed BROKEN connection for pump '{}'",
                self.id,
                msg.pump_address
            );
        }

        // Check if this message is already buffered to prevent duplicates
        let already_buffered = self
            .pending_messages
            .get(&msg.pump_address)
            .map(|msgs| {
                msgs.iter().any(|pm| {
                    matches!(&pm.message, PendingMessageType::PaymentProcessed { expense, accepted }
                        if expense.card_id == msg.expense.card_id
                        && expense.total == msg.expense.total
                        && expense.date == msg.expense.date
                        && *accepted == msg.accepted)
                })
            })
            .unwrap_or(false);

        if !already_buffered {
            fuel_info!(
                "📦 RegionalAdmin {} buffering failed message for pump '{}' (will retry when pump reconnects)",
                self.id,
                msg.pump_address
            );
            let pending_msg = PendingMessage {
                msg_type: msg.msg_type,
                message: PendingMessageType::PaymentProcessed {
                    expense: msg.expense.clone(),
                    accepted: msg.accepted,
                },
                timestamp: Self::current_timestamp(),
            };

            self.buffer_msg(&msg.pump_address, pending_msg);
        }
    }
}
