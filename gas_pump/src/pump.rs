use crate::message::SendToRegionalAdmin;
use crate::message::{
    ConnectToRegionalAdmin, Coordinator, Election, ExpenseConfirmed, GetLeaderInfo, SetLeader,
    StoreRegionalAdminConnection, TcpFuelRequest, UpdatePumps,
};
use actix::fut::ActorFutureExt;
use actix::{Actor, ActorContext, Addr, Context, Handler, ResponseFuture, WrapFuture};
use common::constants::PRICEPERLITER;
use common::leader_election::{LeaderElection, LeaderEvent};
use common::message::Expense;
use common::message::FuelRequestData;
use common::message::RegionalAdminMessage;
use common::message::{FuelRequest, MessagesPump};
use common::message::{GasPumpYPFMessage, MsgType};
use common::message::{RefuelRequest, SetAddress, Start};
use common::tcp_protocol::TCPProtocol;
use common::{
    crash_info, election_debug, election_info, fuel_debug, fuel_info, leader_debug, leader_info,
};
use log::{error, info};
use rand::Rng;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::mpsc as tokio_mpsc;

pub struct PumpRegionalAdminConnection {
    writer: Option<OwnedWriteHalf>,
}

impl Actor for PumpRegionalAdminConnection {
    type Context = Context<Self>;
}

impl Handler<crate::message::SendToRegionalAdmin> for PumpRegionalAdminConnection {
    type Result = ();

    fn handle(
        &mut self,
        msg: crate::message::SendToRegionalAdmin,
        ctx: &mut Self::Context,
    ) -> Self::Result {
        if let Some(mut writer) = self.writer.take() {
            let fut = async move {
                let result =
                    TCPProtocol::send_with_writer(&mut writer, msg.msg_type, &msg.content).await;
                (writer, result)
            }
            .into_actor(self)
            .map(|(writer, result), actor, _ctx| {
                actor.writer = Some(writer);
                match result {
                    Ok(()) => {
                        info!("Message sent to Regional Admin successfully");
                    }
                    Err(e) => {
                        error!("Failed to send message to Regional Admin: {}", e);
                    }
                }
            });

            ctx.wait(fut);
        } else {
            error!("TCP writer not available - cannot send message");
        }
    }
}

#[allow(dead_code)]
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
    pub regional_admin_addr: String,
    pub regional_admin_connection: Option<Addr<PumpRegionalAdminConnection>>,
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
        regional_admin_addr: String,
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
            regional_admin_addr,
            regional_admin_connection: None,
        }
    }

    pub async fn spawn_with_setup(
        leader_assigned: bool,
        leader_handle: Option<Addr<Pump>>,
        bind_addr: String,
        regional_admin_addr: String,
    ) -> Addr<Pump> {
        let actor_addr = Pump::create(move |_ctx| {
            let mut pump = Pump::new(
                HashMap::new(),
                leader_assigned,
                leader_handle,
                regional_admin_addr.clone(),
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
        self.start_listener(&addr, pump_addr);
    }

    pub fn start_listener(&self, address: &str, pump_addr: Addr<Pump>) {
        let address = address.to_string();
        tokio::spawn(async move {
            Self::run_tcp_listener(address, pump_addr).await;
        });
    }

    async fn run_tcp_listener(address: String, pump_addr: Addr<Pump>) {
        let listener = match TcpListener::bind(&address).await {
            Ok(l) => {
                fuel_debug!("pump successfully bound to {}", address);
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
            total: request.liters * PRICEPERLITER,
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
                self.leader_port,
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

    #[allow(dead_code)]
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
                            addr.do_send(SetLeader {
                                leader_port: id as u32,
                            });
                        }
                    }
                    LeaderEvent::Election(id) => {
                        for (_port, addr) in addrs.iter() {
                            addr.do_send(Election {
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

    #[allow(clippy::no_effect)]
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
    #[allow(clippy::no_effect)]
    fn is_election_too_recent(&mut self) -> bool {
        let now = Instant::now();

        if let Some(last) = self.last_election
            && now.duration_since(last).as_millis() < 500
        {
            election_debug!(
                "Ignoring rapid Election trigger ({} ms)",
                now.duration_since(last).as_millis()
            );
            true;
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

    pub fn connect_to_regional_admin(&self) {
        if self.regional_admin_connection.is_some() {
            return; // Already connected
        }

        let regional_addr = self.regional_admin_addr.clone();
        let pump_addr = match &self.self_addr {
            Some(addr) => addr.clone(),
            None => {
                error!("❌ Cannot connect to Regional Admin: self_addr not set");
                return;
            }
        };
        let my_address = self.address.clone();

        info!(
            "🔌 Pump {} connecting to Regional Admin at {}",
            my_address, regional_addr
        );

        actix::spawn(async move {
            match tokio::net::TcpStream::connect(&regional_addr).await {
                Ok(stream) => {
                    info!(
                        "✅ Pump {} connected to Regional Admin at {}",
                        my_address, regional_addr
                    );

                    let (reader, writer) = stream.into_split();

                    let conn_actor =
                        PumpRegionalAdminConnection::create(|_ctx| PumpRegionalAdminConnection {
                            writer: Some(writer),
                        });

                    // Store the connection
                    pump_addr.do_send(StoreRegionalAdminConnection {
                        connection: conn_actor,
                    });
                }
                Err(e) => {
                    error!(
                        "❌ Failed to connect to Regional Admin at {}: {}",
                        regional_addr, e
                    );

                    // Retry after delay
                    tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
                    pump_addr.do_send(ConnectToRegionalAdmin);
                }
            }
        });
    }

    /// Get this pump's ID for comparison in Bully algorithm
    fn get_my_id(&self) -> usize {
        self.address
            .rsplit(':')
            .next()
            .and_then(|p| p.parse::<u32>().ok())
            .unwrap_or(0) as usize
    }

    #[allow(dead_code)]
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
        if !self.buffered_expenses_pump.is_empty() {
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
                            addr.do_send(Election {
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
            election_info!(" Pump {} not ready for election - deferring", self.address);

            // Defer the message until ready
            let msg_copy = msg.clone(); // Ensure Election derives Clone
            use actix::AsyncContext; // Import AsyncContext to use run_later
            _ctx.run_later(std::time::Duration::from_millis(100), move |act, ctx| {
                if (!act.addr_pumps.is_empty()) {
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
        if !self.ensure_election_initialized() {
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

        if let Some(current_port) = self.leader_port
            && current_port == msg.leader_port
        {
            election_debug!("Same leader {} being set again, ignoring", msg.leader_port);
            return;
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
            Some(p) => p == sender_port,
            None => false,
        };
        self.leader_assigned = true;
        let leader_addr_opt = self.addr_pumps.get(&sender_port).cloned();
        self.leader_addr = leader_addr_opt;
    }
}

impl Handler<GetLeaderInfo> for Pump {
    type Result = Option<u32>;

    fn handle(&mut self, _msg: GetLeaderInfo, _ctx: &mut Self::Context) -> Self::Result {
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
        if self.is_leader && self.should_crash() {
            crash_info!(" LEADER {} CRASHED while processing expense!", self.address);

            self.broadcast_leader_failure();
            self.simulate_crash();

            _ctx.stop();

            return false;
        }

        fuel_info!(
            "Station Leader with address {} received Expense: Company {}, Card {}, Total {}, Date {}",
            self.address,
            msg.company_id,
            msg.card_id,
            msg.total,
            msg.date
        );

        self.mailbox_expenses_lider.push_back(msg.clone());
        self.connect_to_regional_admin();

        // Use proper message passing instead of direct connection usage
        if self.regional_admin_connection.is_some() {
            let regional_msg = RegionalAdminMessage::PumpExpense {
                pump_address: self.address.clone(),
                expense: msg.clone(),
            };

            let send_msg = SendToRegionalAdmin {
                msg_type: common::message::MsgType::PumpExpense,
                content: regional_msg,
            };

            if let Some(self_addr) = &self.self_addr {
                self_addr.do_send(send_msg);
            }

            fuel_info!(
                "📤 Expense sent to Regional Admin: Company {}, Total ${}",
                msg.company_id,
                msg.total
            );
        } else {
            error!("❌ No Regional Admin connection available");
            self.connect_to_regional_admin();
        }

        if let Some(pump_addr) = self.addr_pumps.get(&msg.company_id) {
            let confirmation = ExpenseConfirmed {
                pump_id: self.get_my_id(),
                state: self.mailbox_expenses_lider.len().is_multiple_of(2),
            };
            pump_addr.do_send(confirmation);
        }

        true
    }
}

impl Handler<StoreRegionalAdminConnection> for Pump {
    type Result = ();

    fn handle(
        &mut self,
        msg: StoreRegionalAdminConnection,
        _ctx: &mut Self::Context,
    ) -> Self::Result {
        info!(
            "💾 Storing Regional Admin connection for pump {}",
            self.address
        );
        self.regional_admin_connection = Some(msg.connection);
    }
}

impl Handler<ConnectToRegionalAdmin> for Pump {
    type Result = ();

    fn handle(&mut self, _msg: ConnectToRegionalAdmin, _ctx: &mut Self::Context) -> Self::Result {
        info!(
            "🔄 Retrying connection to Regional Admin for pump {}",
            self.address
        );
        self.connect_to_regional_admin();
    }
}

impl Handler<SendToRegionalAdmin> for Pump {
    type Result = ();

    fn handle(&mut self, msg: SendToRegionalAdmin, _ctx: &mut Self::Context) -> Self::Result {
        if let Some(regional_connection) = &self.regional_admin_connection {
            regional_connection.do_send(crate::message::SendToRegionalAdmin {
                msg_type: msg.msg_type,
                content: msg.content,
            });
            fuel_info!("📤 Message forwarded to Regional Admin connection");
        } else {
            error!("❌ No Regional Admin connection available");
            self.connect_to_regional_admin();
        }
    }
}
