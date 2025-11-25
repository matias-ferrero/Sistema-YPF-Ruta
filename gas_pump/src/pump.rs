use crate::message::{
    Coordinator, Election, ExpenseConfirmed, FindLeader, GetLeaderInfo, PumpMessage, SetLeader,
    TcpFuelRequest, UpdatePumps,
};
use actix::{Actor, ActorContext, Addr, Context, Handler, ResponseFuture};
use common::constants::PRICEPERLITER;
use common::leader_election::{LeaderElection, LeaderEvent};
use common::message::Expense;
use common::message::FuelRequestData;
use common::message::{FuelRequest, MessagesPump};
use common::message::{GasPumpYPFMessage, MsgType};
use common::message::{RefuelRequest, SetAddress, Start};
use common::tcp_protocol::TCPProtocol;
use common::{
    crash_info, election_debug, election_info, fuel_debug, fuel_info, leader_debug, leader_info,
};

use quinn::{Endpoint, RecvStream, SendStream, ServerConfig};
use rustls::{Certificate, PrivateKey};
use std::sync::Arc;

use log::error;
use rand::Rng;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::mpsc as tokio_mpsc;

pub struct Pump {
    pub address: String,
    pub pumps: HashMap<String, bool>, // puerto, activo
    pub addr_pumps: HashMap<u32, Addr<Pump>>,
    pub request_mailbox: VecDeque<RefuelRequest>,
    pub mailbox_expenses_lider: VecDeque<Expense>,
    pub buffered_expenses_pump: VecDeque<Expense>,
    pub is_leader: bool,
    pub leader_assigned: bool,
    pub service_station_address: Option<Addr<Pump>>,
    pub leader_addr: Option<Addr<Pump>>,
    pub leader_port: Option<u32>,
    pub listener_started: bool,
    pub election: Option<LeaderElection>,
    pub last_election: Option<Instant>,
    pub self_addr: Option<Addr<Pump>>,
    //TODO admin regional
}

impl Actor for Pump {
    type Context = Context<Self>;
}
use actix::AsyncContext;

impl Pump {
    pub fn new(
        pumps: HashMap<String, bool>,
        _leader_assigned: bool,
        _leader_addr: Option<Addr<Pump>>,
    ) -> Self {
        Self {
            address: String::new(),
            pumps,
            request_mailbox: VecDeque::new(),
            mailbox_expenses_lider: VecDeque::new(),
            buffered_expenses_pump: VecDeque::new(),
            is_leader: false,
            leader_assigned: false,
            service_station_address: None,
            leader_addr: None,
            self_addr: None,
            addr_pumps: HashMap::new(),
            leader_port: None,
            listener_started: false,
            election: None,
            last_election: None,
        }
    }

    pub fn start_quic_listener(&self, pump_addr: Addr<Pump>) {
        let address = self.address.clone();

        tokio::spawn(async move {
            // ⬇️ configure_server() is cleanly used here
            let server_config = match Pump::configure_server() {
                Ok(cfg) => cfg,
                Err(e) => {
                    error!("QUIC server config failed: {e}");
                    return;
                }
            };

            if let Err(e) = Pump::run_quic_listener(address, pump_addr, server_config).await {
                error!("QUIC listener failed: {}", e);
            }
        });
    }

    pub fn configure_server() -> anyhow::Result<quinn::ServerConfig> {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
        let key = PrivateKey(cert.serialize_private_key_der());
        let cert = Certificate(cert.serialize_der()?);

        let mut server_config = ServerConfig::with_single_cert(vec![cert], key)?;
        server_config.transport = Arc::new(quinn::TransportConfig::default());

        Ok(server_config)
    }

    async fn run_quic_listener(
        address: String,
        pump_addr: Addr<Pump>,
        server_config: quinn::ServerConfig,
    ) -> anyhow::Result<()> {
        fuel_info!("🚀 Starting QUIC server on {}", address);

        // Create endpoint with the provided server config (don't call configure_server again!)
        let endpoint = Endpoint::server(server_config, address.parse()?)?;

        fuel_info!("✅ QUIC server successfully bound to {}", address);

        // Accept incoming connections
        while let Some(connecting) = endpoint.accept().await {
            let pump = pump_addr.clone();

            tokio::spawn(async move {
                match connecting.await {
                    Ok(connection) => {
                        fuel_debug!(
                            "✅ QUIC connection established from {}",
                            connection.remote_address()
                        );

                        while let Some(stream) = connection.accept_uni().await.ok() {
                            tokio::spawn(Pump::handle_quic_stream(stream, pump.clone()));
                        }
                    }
                    Err(e) => {
                        error!("❌ QUIC connection failed: {}", e);
                    }
                }
            });
        }

        Ok(())
    }

    async fn handle_quic_stream(mut stream: RecvStream, pump_addr: Addr<Pump>) {
        let mut buf = vec![0u8; 64 * 1024]; // Pre-allocate buffer

        match stream.read(&mut buf).await {
            Ok(Some(bytes_read)) => {
                buf.truncate(bytes_read);
            }
            Ok(None) => {
                error!("QUIC stream ended unexpectedly");
                return;
            }
            Err(e) => {
                error!("QUIC read error: {}", e);
                return;
            }
        }

        let req_str = match String::from_utf8(buf) {
            Ok(s) => s,
            Err(_) => {
                error!("Invalid UTF-8 from QUIC");
                return;
            }
        };

        // Reuse your existing parsing logic
        match serde_json::from_str::<MessagesPump>(&req_str) {
            Ok(MessagesPump::RefuelRequest {
                request,
                card_address,
                ..
            }) => {
                let _ = pump_addr
                    .send(crate::message::TcpFuelRequest {
                        request: FuelRequestData {
                            company_id: request.company_id,
                            card_id: request.card_id,
                            liters: request.liters,
                        },
                        card_address,
                    })
                    .await;
            }
            Ok(_) => fuel_debug!("Unknown QUIC message"),
            Err(e) => error!("Failed to parse QUIC message: {}", e),
        }
    }

    async fn send_quic_ack(mut stream: quinn::SendStream, ok: bool) -> anyhow::Result<()> {
        let msg = serde_json::to_vec(&GasPumpYPFMessage::FuelComplete { success: ok })?;
        stream.write_all(&msg).await?;
        stream.finish().await?;
        Ok(())
    }

    pub async fn spawn_with_setup(
        leader_assigned: bool,
        leader_handle: Option<Addr<Pump>>,
        bind_addr: String,
    ) -> Addr<Pump> {
        let actor_addr = Pump::create(move |_ctx| {
            let mut pump = Pump::new(
                HashMap::new(),
                leader_assigned.clone(),
                leader_handle.clone(),
            );

            pump.address = bind_addr.clone();
            fuel_debug!("Created pump instance with address {}", bind_addr);

            pump
        });

        actor_addr.do_send(crate::message::SetSelfAddr {
            addr: actor_addr.clone(),
        });

        actor_addr
    }

    pub fn listen_for_card_connection(&mut self, pump_addr: Addr<Pump>) {
        if self.listener_started {
            return;
        }
        self.listener_started = true;
        let addr = self.address.clone();

        // Use TCP for cards (keep existing implementation)
        self.start_tcp_listener(&addr, pump_addr.clone());

        // Add QUIC listener for pump-to-pump communication
        self.start_quic_listener_for_pumps(pump_addr);
    }

    // Keep this method exactly as it is - it handles card connections via TCP
    pub fn start_tcp_listener(&self, address: &str, pump_addr: Addr<Pump>) {
        let address = address.to_string();
        tokio::spawn(async move {
            Self::run_tcp_listener(address, pump_addr).await;
        });
    }

    // This stays the same - TCP for card communication
    async fn run_tcp_listener(address: String, pump_addr: Addr<Pump>) {
        let listener = match TcpListener::bind(&address).await {
            Ok(l) => {
                fuel_info!("🎧 TCP server (for cards) bound to {}", address);
                l
            }
            Err(e) => {
                error!("Failed to bind TCP listener to address {}: {}", address, e);
                return;
            }
        };

        loop {
            match listener.accept().await {
                Ok((stream, peer_addr)) => {
                    fuel_debug!("💳 Card TCP connection from {}", peer_addr);
                    let peer_addr = peer_addr.to_string();
                    let pump_addr = pump_addr.clone();
                    tokio::spawn(async move {
                        Self::handle_tcp_stream(stream, peer_addr, pump_addr).await;
                    });
                }
                Err(e) => {
                    error!("Failed to accept TCP connection: {}", e);
                    continue;
                }
            }
        }
    }

    async fn handle_tcp_stream(
        stream: tokio::net::TcpStream,
        peer_addr: String,
        pump_addr: Addr<Pump>,
    ) {
        let (mut reader, mut writer) = stream.into_split();

        let (req_data, card_addr) =
            match Self::parse_incoming_fuel_request_from_tcp(&mut reader).await {
                Ok(v) => v,
                Err(e) => {
                    error!("parse error from {}: {}", peer_addr, e);
                    return;
                }
            };
        // Forward parsed request to the pump actor and await ack. The pump
        // actor owns the current leader Addr so no Mutex is necessary.
        let ack = match pump_addr
            .send(crate::message::TcpFuelRequest {
                request: req_data.clone(),
                card_address: card_addr.clone(),
            })
            .await
        {
            Ok(ack) => ack,
            Err(e) => {
                error!("failed to send TcpFuelRequest to pump actor: {}", e);
                false
            }
        };

        if let Err(e) = Self::send_fuel_complete(&mut writer, ack).await {
            error!("failed to reply to card {}: {}", peer_addr, e);
        }
    }

    pub async fn process_fuel_request(
        request: FuelRequestData,
        _card_address: String,
        leader: Option<Addr<Pump>>,
        leader_port: Option<u32>,
        election: Option<&LeaderElection>, // Pass election reference if needed
    ) -> Result<bool, String> {
        fuel_info!("Processing fuel request: {} liters", request.liters);
        if request.liters == 0 {
            return Err("liters must be > 0".to_string());
        }

        let expense = common::message::Expense {
            company_id: request.company_id,
            card_id: request.card_id,
            total: (request.liters as f64) * PRICEPERLITER,
            date: "2025-11-21".to_string(),
        };

        if let Some(leader_addr) = leader {
            fuel_info!(" Sending expense to leader: {}", leader_port.unwrap_or(0));

            match leader_addr.send(expense).await {
                Ok(_) => {
                    fuel_info!(" Expense sent successfully to leader");
                    Ok(true)
                }
                Err(e) => {
                    error!(" Failed to send expense to leader: {}", e);
                    fuel_info!("Leader appears to be down - triggering election");

                    if let Some(election) = election {
                        election.trigger_election();
                    }
                    Err("leader communication failed".to_string())
                }
            }
        } else {
            Err("no leader address".to_string())
        }
    }

    pub async fn handle_connection(
        &self,
        _socket: &UdpSocket,
        buffer: &[u8],
        peer_addr: &str,
        service_station_address: Option<Addr<Pump>>,
    ) -> Result<(), String> {
        if let Ok(Some((req, card_addr_str))) = Self::receive_fuelrequest(buffer, peer_addr).await {
            let proto = FuelRequestData {
                company_id: req.company_id,
                card_id: req.card_id,
                liters: req.liters,
            };

            let leader_opt = service_station_address;
            match Self::process_fuel_request(
                proto,
                card_addr_str,
                leader_opt,
                self.leader_port.clone(),
                self.election.as_ref(),
            )
            .await
            {
                Ok(ack) => {
                    if ack {
                        fuel_info!("leader acknowledged UDP expense");
                    } else {
                        fuel_info!("leader rejected UDP expense");
                    }
                }
                Err(e) => error!("failed to process UDP request: {}", e),
            }
        }
        Ok(())
    }

    async fn send_message_to_lider(pump: Addr<Pump>, msg: Expense) -> Result<bool, String> {
        match pump.send(msg).await {
            Ok(ack) => Ok(ack),
            Err(e) => Err(format!("Failed to send message to pump: {}", e)),
        }
    }

    pub async fn receive_fuelrequest(
        buffer: &[u8],
        peer_addr: &str,
    ) -> Result<Option<(FuelRequest, String)>, String> {
        let req_str = String::from_utf8_lossy(buffer);
        fuel_debug!("Raw message received from {}: {}", peer_addr, req_str);

        match serde_json::from_str::<MessagesPump>(&req_str) {
            Ok(MessagesPump::RefuelRequest {
                op_code: _,
                request,
                card_address,
            }) => {
                let fuel_request = FuelRequest {
                    company_id: request.company_id,
                    card_id: request.card_id,
                    liters: request.liters,
                };
                fuel_info!(
                    "Refuel Request: company_id={}, card_id={}, liters={}, card_address={}",
                    fuel_request.company_id,
                    fuel_request.card_id,
                    fuel_request.liters,
                    card_address
                );
                Ok(Some((fuel_request, card_address)))
            }
            Ok(_) => Ok(None),
            Err(e) => Err(format!("Failed to parse request: {}", e)),
        }
    }

    pub async fn parse_incoming_fuel_request_from_tcp(
        reader: &mut tokio::net::tcp::OwnedReadHalf,
    ) -> Result<(FuelRequestData, String), String> {
        let msg_type = TCPProtocol::receive_msg_type_from_reader(reader)
            .await
            .map_err(|e| format!("failed to read msg type: {}", e))?;
        match msg_type {
            MsgType::FuelRequest => {
                let msg = TCPProtocol::receive_msg_from_reader::<GasPumpYPFMessage>(reader)
                    .await
                    .map_err(|e| format!("failed to read FuelRequest payload: {}", e))?;
                if let GasPumpYPFMessage::FuelRequest {
                    request,
                    card_address,
                } = msg
                {
                    Ok((request, card_address))
                } else {
                    Err("unexpected GasPumpYPFMessage variant".to_string())
                }
            }
            _ => Err(format!("unexpected MsgType: {:?}", msg_type)),
        }
    }

    pub async fn send_fuel_complete(writer: &mut OwnedWriteHalf, ack: bool) -> Result<(), String> {
        let complete = GasPumpYPFMessage::FuelComplete { success: ack };
        TCPProtocol::send_with_writer(writer, MsgType::FuelComplete, &complete)
            .await
            .map_err(|e| format!("tcp send error: {}", e))
    }

    pub fn initialize_election_channel(&mut self) {
        election_debug!("Initializing election channel for pump {}", self.address);

        // Only initialize if election doesn't exist
        if self.election.is_some() {
            return;
        }

        // Use only tokio channels
        let (tx, mut rx) = tokio_mpsc::channel::<LeaderEvent>(100);

        // Initialize LeaderElection with the tokio sender
        match LeaderElection::new(&self.address, self.pumps.clone(), Some(tx)) {
            Ok(election) => {
                self.election = Some(election);
            }
            Err(e) => {
                error!("Failed to initialize LeaderElection: {}", e);
                return;
            }
        }

        // Clone addrs for the background task
        let addrs = self.addr_pumps.clone();
        tokio::spawn(async move {
            while let Some(evt) = rx.recv().await {
                match evt {
                    LeaderEvent::Coordinator(id) => {
                        for (_port, addr) in addrs.iter() {
                            let _ = addr.do_send(SetLeader {
                                leader_port: id as u32,
                            });
                        }
                    }
                    LeaderEvent::Election(id) => {
                        for (_port, addr) in addrs.iter() {
                            let _ = addr.do_send(Election {
                                sender_port: id as u32,
                            });
                        }
                    }
                }
            }
        });
    }

    fn should_crash(&self) -> bool {
        let mut rng = rand::rng();
        rng.random_bool(0.3) // 30% chance to crash
    }

    /// Simulates a crash by resetting leader state
    fn simulate_crash(&mut self) {
        self.is_leader = false;
        self.leader_assigned = false;
        self.leader_port = None;
        self.leader_addr = None;

        // Stop election system
        if let Some(election) = &self.election {
            election.stop();
        }
        self.election = None;

        crash_info!("Pump {} simulated crash - resetting state", self.address);
    }

    fn should_ignore_election(&mut self, msg: &Election) -> bool {
        // Special case: sender_port = 0 indicates leader failure detection
        if msg.sender_port == 0 {
            election_info!("Leader failure detected! Resetting leader state");
            self.reset_leader_state();
            return false;
        }

        // If we already have a leader assigned, ignore regular election messages
        if self.leader_assigned {
            election_debug!(
                "Pump {} ignoring Election - leader already assigned",
                self.address
            );
            true;
        }

        false
    }

    /// Ensure election system is properly initialized
    fn ensure_election_initialized(&mut self) -> bool {
        if self.election.is_none() {
            election_debug!(
                "Pump {} initializing LeaderElection before processing Election",
                self.address
            );

            if self.addr_pumps.is_empty() {
                error!(
                    "Pump {} received Election but has no pump information",
                    self.address
                );
                return false;
            }

            self.initialize_election_channel();

            if self.election.is_none() {
                error!("Pump {} failed to initialize LeaderElection", self.address);
                return false;
            }
        }
        true
    }

    /// Check if election is too recent to prevent spam
    fn is_election_too_recent(&mut self) -> bool {
        let now = Instant::now();
        if let Some(last) = self.last_election {
            if now.duration_since(last).as_millis() < 500 {
                election_debug!(
                    "Ignoring rapid Election trigger ({} ms)",
                    now.duration_since(last).as_millis()
                );
                true;
            }
        }
        self.last_election = Some(now);
        false
    }

    /// Process election using Bully algorithm logic
    fn process_bully_election(&self, sender_port: u32) {
        election_info!("BULLY: Processing election from sender {}", sender_port);

        if let Some(election) = &self.election {
            let sender_id = sender_port as usize;
            let my_id = self.get_my_id();

            election_info!("BULLY: sender_id={}, my_id={}", sender_id, my_id);

            if sender_id < my_id {
                election_info!("BULLY: Taking over election (I have higher ID)");
                election.trigger_election();
            } else {
                election_info!("BULLY: Acknowledging higher/equal ID");
            }
        } else {
            error!("BULLY: No election object available!");
        }
    }

    /// Reset leader state when leader failure is detected
    fn reset_leader_state(&mut self) {
        self.leader_assigned = false;
        self.leader_addr = None;
        self.leader_port = None;
        self.is_leader = false;
        self.election = None;
    }

    /// Get this pump's ID for comparison in Bully algorithm
    fn get_my_id(&self) -> usize {
        self.address
            .rsplit(':')
            .next()
            .and_then(|p| p.parse::<u32>().ok())
            .unwrap_or(0) as usize
    }

    fn start_expense_timeout(&mut self, ctx: &mut Context<Self>) {
        if !self.buffered_expenses_pump.is_empty() {
            ctx.run_later(Duration::from_secs(5), |act, _ctx| {
                if !act.buffered_expenses_pump.is_empty() {
                    fuel_info!("Expense timeout - clearing pending expense");
                    act.buffered_expenses_pump.clear();
                }
            });
        }
    }

    fn recover_pending_expenses(&mut self) {
        if (!self.buffered_expenses_pump.is_empty()) {
            fuel_info!(" Recovering pending expense after leader change");

            // Clone the pending expense
            for expense in self.buffered_expenses_pump.clone() {
                // Clear the current pending expense
                self.buffered_expenses_pump.clear();

                // Retry sending to new leader
                if let Some(new_leader_addr) = &self.leader_addr {
                    fuel_info!(
                        "Resending expense to new leader: {}",
                        self.leader_port.unwrap_or(0)
                    );

                    let expense_clone = expense.clone();
                    let leader_addr_clone = new_leader_addr.clone();

                    tokio::spawn(async move {
                        if let Err(e) = leader_addr_clone.send(expense_clone).await {
                            error!("Failed to resend expense to new leader: {}", e);
                        } else {
                            fuel_info!("Expense successfully resent to new leader");
                        }
                    });
                } else {
                    error!("No new leader address available for expense recovery");
                }
            }
        }
    }

    fn broadcast_leader_failure(&self) {
        crash_info!(
            "Broadcasting leader failure to {} pumps",
            self.addr_pumps.len()
        );

        for (port, addr) in self.addr_pumps.iter() {
            // Skip sending to self since we're about to stop
            if *port != self.get_my_id() as u32 {
                let election_msg = Election {
                    sender_port: 0, // Special value indicating leader failure
                };

                match addr.try_send(election_msg) {
                    Ok(()) => {
                        crash_info!("Sent leader failure notification to pump {}", port);
                    }
                    Err(e) => {
                        error!(
                            "Failed to send leader failure notification to pump {}: {}",
                            port, e
                        );
                    }
                }
            }
        }

        crash_info!("Leader failure broadcast complete");
    }

    /// Start QUIC listener specifically for pump-to-pump communication
    pub fn start_quic_listener_for_pumps(&self, pump_addr: Addr<Pump>) {
        let pump_quic_address = self.get_pump_quic_address();

        tokio::spawn(async move {
            let server_config = match Pump::configure_server() {
                Ok(cfg) => cfg,
                Err(e) => {
                    error!("QUIC server config failed: {e}");
                    return;
                }
            };

            if let Err(e) =
                Pump::run_pump_quic_listener(pump_quic_address, pump_addr, server_config).await
            {
                error!("Pump QUIC listener failed: {}", e);
            }
        });
    }

    /// Get QUIC address for pump-to-pump communication (different port)
    fn get_pump_quic_address(&self) -> String {
        let base_port = self
            .address
            .rsplit(':')
            .next()
            .and_then(|p| p.parse::<u32>().ok())
            .unwrap_or(9000);

        // Use different port for QUIC pump communication (e.g., +1000)
        format!("127.0.0.1:{}", base_port + 1000)
    }

    /// QUIC listener specifically for pump-to-pump messages
    async fn run_pump_quic_listener(
        address: String,
        pump_addr: Addr<Pump>,
        server_config: quinn::ServerConfig,
    ) -> anyhow::Result<()> {
        election_info!("🔗 Starting PUMP QUIC server on {}", address);

        let endpoint = Endpoint::server(server_config, address.parse()?)?;
        election_info!("✅ PUMP QUIC server bound to {}", address);

        while let Some(connecting) = endpoint.accept().await {
            let pump = pump_addr.clone();

            tokio::spawn(async move {
                match connecting.await {
                    Ok(connection) => {
                        election_debug!(
                            "🔗 QUIC pump connection from {}",
                            connection.remote_address()
                        );

                        // Handle pump-to-pump streams
                        while let Some(stream) = connection.accept_uni().await.ok() {
                            tokio::spawn(Pump::handle_pump_quic_stream(stream, pump.clone()));
                        }
                    }
                    Err(e) => {
                        error!("❌ PUMP QUIC connection failed: {}", e);
                    }
                }
            });
        }

        Ok(())
    }

    /// Handle QUIC streams for pump-to-pump communication
    async fn handle_pump_quic_stream(mut stream: RecvStream, pump_addr: Addr<Pump>) {
        let mut buf = Vec::with_capacity(4096); // Smaller buffer for pump messages

        if let Err(e) = stream.read_to_end(4096).await {
            error!("❌ PUMP QUIC read error: {}", e);
            return;
        }

        let msg_str = match String::from_utf8(buf) {
            Ok(s) => s,
            Err(_) => {
                error!("❌ Invalid UTF-8 in pump QUIC message");
                return;
            }
        };

        election_debug!("📨 PUMP QUIC message: {}", msg_str);

        // Parse pump-to-pump messages
        match Self::parse_pump_message(&msg_str) {
            Ok(pump_msg) => {
                Self::handle_pump_message(pump_msg, pump_addr).await;
            }
            Err(e) => {
                error!("❌ Failed to parse pump QUIC message: {}", e);
            }
        }
    }

    /// Parse pump-to-pump messages from QUIC
    fn parse_pump_message(msg_str: &str) -> Result<PumpMessage, String> {
        serde_json::from_str::<PumpMessage>(msg_str).map_err(|e| format!("Parse error: {}", e))
    }

    /// Handle parsed pump-to-pump messages
    async fn handle_pump_message(msg: PumpMessage, pump_addr: Addr<Pump>) {
        match msg {
            PumpMessage::Election { sender_port } => {
                election_info!("🗳️ QUIC Election from pump {}", sender_port);
                let _ = pump_addr.send(Election { sender_port }).await;
            }
            PumpMessage::Coordinator { sender_port } => {
                leader_info!("👑 QUIC Coordinator from pump {}", sender_port);
                let _ = pump_addr.send(Coordinator { sender_port }).await;
            }
            PumpMessage::Expense(expense) => {
                fuel_info!("💰 QUIC Expense: ${}", expense.total);
                let _ = pump_addr.send(expense).await;
            }
            PumpMessage::LeaderFailure {
                failed_leader_port,
                sender_port: 0,
            } => {
                crash_info!(
                    "💥 QUIC Leader failure notification: {}",
                    failed_leader_port
                );
                let _ = pump_addr.send(Election { sender_port: 0 }).await;
            }
            PumpMessage::LeaderFailure { sender_port, .. } if sender_port >= 1 => {
                crash_info!(
                    "💥 QUIC Leader failure notification from pump {}",
                    sender_port
                );
            }
            PumpMessage::LeaderFailure { sender_port, .. } => {
                crash_info!(
                    "💥 QUIC Leader failure notification with unexpected sender_port: {}",
                    sender_port
                );
            }
            PumpMessage::HeartbeatRequest { .. } => {
                election_debug!("💓 QUIC Heartbeat request");
            }
            PumpMessage::HeartbeatResponse { .. } => {
                election_debug!("💓 QUIC Heartbeat response");
            }
            PumpMessage::StatusRequest { requester_port: _ } => todo!(),
            PumpMessage::StatusResponse {
                sender_port: _,
                is_leader: _,
                leader_port: _,
                active: _,
            } => todo!(),
            PumpMessage::ExpenseAck {
                sender_port: _,
                expense_id: _,
                success: _,
            } => todo!(),
            PumpMessage::LeaderResignation {
                resigning_leader_port: _,
                reason: _,
            } => todo!(),
            PumpMessage::TopologyUpdate {
                sender_port: _,
                active_pumps: _,
            } => todo!(),
            PumpMessage::EmergencyShutdown {
                sender_port: _,
                reason: _,
            } => todo!(),
        }
    }

    /// Send message to another pump via QUIC
    pub async fn send_quic_message_to_pump(
        target_address: &str,
        message: PumpMessage,
    ) -> Result<(), String> {
        let target_quic_port =
            Self::extract_port_from_address(target_address).ok_or("Invalid target address")? + 1000;

        let target_quic_addr = format!("127.0.0.1:{}", target_quic_port);

        election_debug!("📤 Sending QUIC message to pump {}", target_quic_addr);

        // Create client endpoint
        let mut endpoint = Endpoint::client("0.0.0.0:0".parse().unwrap())
            .map_err(|e| format!("Failed to create client endpoint: {}", e))?;

        // Configure client to accept self-signed certificates
        let mut client_config = rustls::ClientConfig::builder()
            .with_safe_defaults()
            .with_custom_certificate_verifier(std::sync::Arc::new(SkipServerVerification))
            .with_no_client_auth();

        endpoint.set_default_client_config(quinn::ClientConfig::new(std::sync::Arc::new(
            client_config,
        )));

        // Connect and send
        let connection = endpoint
            .connect(target_quic_addr.parse().unwrap(), "localhost")
            .map_err(|e| format!("Failed to connect: {}", e))?
            .await
            .map_err(|e| format!("Connection failed: {}", e))?;

        let mut stream = connection
            .open_uni()
            .await
            .map_err(|e| format!("Failed to open stream: {}", e))?;

        let msg_bytes =
            serde_json::to_vec(&message).map_err(|e| format!("Serialization failed: {}", e))?;

        stream
            .write_all(&msg_bytes)
            .await
            .map_err(|e| format!("Write failed: {}", e))?;

        stream
            .finish()
            .await
            .map_err(|e| format!("Stream finish failed: {}", e))?;

        election_debug!("✅ QUIC message sent to pump {}", target_quic_addr);
        Ok(())
    }

    fn extract_port_from_address(address: &str) -> Option<u32> {
        address
            .rsplit(':')
            .next()
            .and_then(|p| p.parse::<u32>().ok())
    }
}

// Skip certificate verification for self-signed certs
struct SkipServerVerification;

impl rustls::client::ServerCertVerifier for SkipServerVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::Certificate,
        _intermediates: &[rustls::Certificate],
        _server_name: &rustls::ServerName,
        _scts: &mut dyn Iterator<Item = &[u8]>,
        _ocsp_response: &[u8],
        _now: std::time::SystemTime,
    ) -> Result<rustls::client::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::ServerCertVerified::assertion())
    }
}

impl Handler<UpdatePumps> for Pump {
    type Result = ();

    fn handle(&mut self, msg: UpdatePumps, _ctx: &mut Self::Context) -> Self::Result {
        fuel_debug!(
            "Pump {} received UpdatePumps with {} entries",
            self.address,
            msg.addr_pumps.len()
        );

        self.addr_pumps = msg.addr_pumps;

        self.pumps.clear();
        for (port, _addr) in self.addr_pumps.iter() {
            self.pumps.insert(format!("{}", port), true);
        }

        self.initialize_election_channel();

        if let Some(election) = &self.election {
            election.update_members_sync(self.address.clone(), self.pumps.clone());

            // Only trigger election from the Max ID pump to avoid race conditions
            let my_port = self
                .address
                .rsplit(':')
                .next()
                .and_then(|p| p.parse::<u32>().ok())
                .unwrap_or(0);
            let max_port = self.addr_pumps.keys().max().copied().unwrap_or(0);

            // add some time
            tokio::spawn(async {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            });
            if !self.leader_assigned && my_port == max_port {
                election_info!("Pump {} triggering initial election", self.address);
                election.trigger_election();
            }
        }
    }
}

impl Handler<TcpFuelRequest> for Pump {
    type Result = ResponseFuture<bool>;

    fn handle(&mut self, msg: TcpFuelRequest, _ctx: &mut Self::Context) -> Self::Result {
        // capture current leader Addr (actor-local) and forward the
        // request using the existing async helper; return ack boolean.
        let req = msg.request;
        let card_addr = msg.card_address.clone();
        let leader_addr = self.leader_addr.clone();
        let leader_port = self.leader_port;
        let addr_pumps = self.addr_pumps.clone();
        let my_port = self
            .address
            .rsplit(':')
            .next()
            .and_then(|p| p.parse::<u32>().ok())
            .unwrap_or(0);
        let election = self.election.clone();

        Box::pin(async move {
            match Pump::process_fuel_request(
                req,
                card_addr,
                leader_addr,
                leader_port,
                election.as_ref(),
            )
            .await
            {
                Ok(ack) => ack,
                Err(e) => {
                    error!("process_fuel_request error: {}", e);

                    //TODO CHANGE TO MY ERROR
                    if e.contains("Failed to send message to pump")
                        || e.contains("Mailbox has closed")
                        || e.contains("no leader available")
                    {
                        election_info!("Leader unavailable! Pump {} triggering election", my_port);
                        for (_port, addr) in addr_pumps.iter() {
                            let _ = addr.do_send(Election {
                                sender_port: 0, // Special value indicating leader failure
                            });
                        }
                    }
                    false
                }
            }
        })
    }
}

impl Handler<Election> for Pump {
    type Result = ();

    fn handle(&mut self, msg: Election, _ctx: &mut Self::Context) -> Self::Result {
        //new
        if self.addr_pumps.is_empty() {
            election_info!(
                "❌ Pump {} not ready for election - deferring",
                self.address
            );

            // Defer the message until ready
            let msg_copy = msg.clone(); // Ensure Election derives Clone
            use actix::AsyncContext; // Import AsyncContext to use run_later
            _ctx.run_later(std::time::Duration::from_millis(100), move |act, ctx| {
                if !act.addr_pumps.is_empty() {
                    election_info!("🔄 Retrying deferred Election for pump {}", act.address);
                    let _ = ctx.address().try_send(msg_copy);
                } else {
                    error!("Pump {} still not ready after defer", act.address);
                }
            });
            return;
        }

        let should_ignore = self.should_ignore_election(&msg);
        election_info!(
            "Pump {} received Election from {} (should_ignore={})",
            self.address,
            msg.sender_port,
            should_ignore
        );

        if should_ignore {
            election_info!(" Election ignored by pump {}", self.address);
            return;
        }

        if self.leader_assigned && msg.sender_port != 0 {
            election_info!(" Ignoring election - leader already stable");
            return;
        }

        // Ensure election system is initialized
        if (!self.ensure_election_initialized()) {
            election_info!(" Failed to initialize election for pump {}", self.address);
            return;
        }

        // Apply debouncing to prevent spam
        if self.is_election_too_recent() {
            election_info!("Election too recent for pump {}", self.address);
            return;
        }

        election_info!("Processing election message for pump {}", self.address);

        // Process the election based on Bully algorithm
        self.process_bully_election(msg.sender_port);
    }
}

impl Handler<SetLeader> for Pump {
    type Result = ();

    fn handle(&mut self, msg: SetLeader, _ctx: &mut Self::Context) -> Self::Result {
        if self.leader_port == Some(msg.leader_port) && self.leader_assigned {
            election_debug!("Duplicate SetLeader for {} ignored", msg.leader_port);
            return;
        }

        if let Some(current_port) = self.leader_port {
            if current_port == msg.leader_port {
                election_debug!("Same leader {} being set again, ignoring", msg.leader_port);
                return;
            }
        }

        leader_info!(
            "NEW LEADER ELECTED: {} (from pump {})",
            msg.leader_port,
            self.address
        );

        // Stop the election system FIRST to prevent more coordinator messages
        if let Some(election) = &self.election {
            election.receive_coordinator(msg.leader_port as usize);
            election.stop();
        }
        let old_leader = self.leader_port;
        // Update state
        self.leader_port = Some(msg.leader_port);
        self.is_leader = self.address.ends_with(&msg.leader_port.to_string());
        self.leader_assigned = true;
        self.leader_addr = self.addr_pumps.get(&msg.leader_port).cloned();

        if self.is_leader {
            leader_info!("I AM THE LEADER: {}", self.address);
        } else {
            leader_info!("Leader is: {}", msg.leader_port);
        }
        self.election = None; // TODO TAL VEZ SACAR
        //recovery
        //let old_leader = self.leader_port;
        if old_leader.is_some() && old_leader != Some(msg.leader_port) {
            leader_info!("Leader changed - recovering pending expenses");
            self.recover_pending_expenses();
        }
    }
}

impl Handler<Coordinator> for Pump {
    type Result = ();

    fn handle(&mut self, _msg: Coordinator, _ctx: &mut Self::Context) -> Self::Result {
        leader_info!("Pump {} received Coordinator message", self.address);
        // Coordinator carries the port of the new leader; set local state accordingly
        let sender_port = _msg.sender_port;
        self.leader_port = Some(sender_port);
        self.is_leader = match self
            .address
            .rsplit(':')
            .next()
            .and_then(|p| p.parse::<u32>().ok())
        {
            Some(_) => {
                self.leader_assigned = true;
                let leader_addr_opt = self.addr_pumps.get(&sender_port).cloned();
                self.leader_addr = leader_addr_opt;
                true
            }
            None => false,
        };
    }
}

impl Handler<GetLeaderInfo> for Pump {
    type Result = Option<u32>;

    fn handle(&mut self, _msg: GetLeaderInfo, _ctx: &mut Self::Context) -> Self::Result {
        self.leader_port
    }
}

impl Handler<FindLeader> for Pump {
    type Result = Option<u32>;

    fn handle(&mut self, _msg: FindLeader, _ctx: &mut Self::Context) -> Self::Result {
        // same as GetLeaderInfo for now
        //TODO
        self.leader_port
    }
}

impl Handler<SetAddress> for Pump {
    type Result = ();

    fn handle(&mut self, msg: SetAddress, _ctx: &mut Self::Context) -> Self::Result {
        self.address = msg.address.clone();
        fuel_debug!("Pump saved its address: {}", self.address);

        if self.is_leader {
            leader_debug!("Leader pump is now listening on {}", self.address);
        }
    }
}

impl Handler<Start> for Pump {
    type Result = ();

    fn handle(&mut self, _msg: Start, _ctx: &mut Self::Context) {
        if let Some(pump_addr) = self.self_addr.clone() {
            self.listen_for_card_connection(pump_addr);
        } else {
            error!(
                "Start received before self_addr was set for {}",
                self.address
            );
        }
    }
}

impl Handler<crate::message::SetSelfAddr> for Pump {
    type Result = ();

    fn handle(
        &mut self,
        msg: crate::message::SetSelfAddr,
        _ctx: &mut Self::Context,
    ) -> Self::Result {
        self.self_addr = Some(msg.addr);
    }
}

impl Handler<ExpenseConfirmed> for Pump {
    type Result = ();

    fn handle(&mut self, msg: ExpenseConfirmed, _ctx: &mut Self::Context) -> Self::Result {
        if msg.pump_id == self.get_my_id() {
            fuel_info!(" Expense confirmed by leader - clearing pending");
            self.buffered_expenses_pump.clear();
        }
    }
}

//Leader
impl Handler<Expense> for Pump {
    type Result = bool;

    fn handle(&mut self, msg: Expense, _ctx: &mut Self::Context) -> Self::Result {
        if self.is_leader {
            // Handle as leader
            fuel_info!(
                "💰 Leader {} processing expense: ${}",
                self.address,
                msg.total
            );
            self.mailbox_expenses_lider.push_back(msg.clone());
            return true;
        } else {
            // Forward to leader via QUIC
            if let Some(leader_port) = self.leader_port {
                let leader_address = format!("127.0.0.1:{}", leader_port);

                tokio::spawn(async move {
                    let pump_msg = PumpMessage::Expense(msg);
                    if let Err(e) = Self::send_quic_message_to_pump(&leader_address, pump_msg).await
                    {
                        error!("❌ Failed to send expense via QUIC: {}", e);
                    } else {
                        fuel_info!("✅ Expense forwarded to leader via QUIC");
                    }
                });
                return true;
            } else {
                error!("❌ No leader to forward expense to");
                return false;
            }
        }
    }
}
