use crate::message::{
    Coordinator, Election, FindLeader, GetLeaderInfo, SetLeader, TcpFuelRequest, UpdatePumps,
};
use actix::{Actor, Addr, Context, Handler, ResponseFuture};
use common::constants::PRICEPERLITER;
use common::leader_election::{LeaderElection, LeaderEvent};
use common::message::Expense;
use common::message::FuelRequestData;
use common::message::{FuelRequest, MessagesPump};
use common::message::{GasPumpYPFMessage, MsgType};
use common::message::{RefuelRequest, SetAddress, Start};
use common::tcp_protocol::TCPProtocol;
use common::{election_debug, election_info, fuel_debug, fuel_info, leader_debug, leader_info};
use log::error;
use std::collections::{HashMap, VecDeque};
use std::time::Instant;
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

        if let Err(e) = Self::send_fuel_complete(&mut writer, &req_data, ack).await {
            error!("failed to reply to card {}: {}", peer_addr, e);
        }
    }

    pub async fn process_fuel_request(
        request: FuelRequestData,
        _card_address: String,
        leader: Option<Addr<Pump>>,
    ) -> Result<bool, String> {
        fuel_info!("Processing fuel request: {} liters", request.liters);
        if request.liters == 0 {
            return Err("liters must be > 0".to_string());
        }

        let expense = common::message::Expense {
            company_id: request.company_id,
            card_id: request.card_id,
            total: (request.liters as f64) * PRICEPERLITER,
            date: "2025-11-21".to_string(), //TODO
        };

        if let Some(leader_addr) = leader {
            match Self::send_message_to_lider(leader_addr, expense).await {
                Ok(ack) => Ok(ack),
                Err(e) => Err(format!("failed to forward to leader: {}", e)),
            }
        } else {
            Err("no leader available".to_string())
        }
    }

    pub async fn handle_connection(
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
            match Self::process_fuel_request(proto, card_addr_str, leader_opt).await {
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

    pub async fn send_fuel_complete(
        writer: &mut OwnedWriteHalf,
        request: &FuelRequestData,
        ack: bool,
    ) -> Result<(), String> {
        let complete = GasPumpYPFMessage::FuelComplete {
            request: request.clone(),
            success: ack,
        };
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

            // Only trigger election from the LOWEST ID pump to avoid race conditions
            let my_port = self
                .address
                .rsplit(':')
                .next()
                .and_then(|p| p.parse::<u32>().ok())
                .unwrap_or(0);
            let min_port = self.addr_pumps.keys().min().copied().unwrap_or(0);

            if !self.leader_assigned && my_port == min_port {
                election_info!(
                    "Pump {} (lowest ID) triggering initial election",
                    self.address
                );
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
        let leader = self.leader_addr.clone();
        let req = msg.request;
        let card_addr = msg.card_address.clone();

        let fut = async move {
            match Pump::process_fuel_request(req, card_addr, leader).await {
                Ok(ack) => ack,
                Err(e) => {
                    error!("process_fuel_request error in actor handler: {}", e);
                    false
                }
            }
        };

        Box::pin(fut)
    }
}

impl Handler<Election> for Pump {
    type Result = ();

    fn handle(&mut self, msg: Election, _ctx: &mut Self::Context) -> Self::Result {
        election_debug!(
            "Pump {} received Election from {}",
            self.address,
            msg.sender_port
        );

        // If we already have a leader assigned, ignore election messages
        if self.leader_assigned {
            election_debug!(
                "Pump {} ignoring Election - leader already assigned",
                self.address
            );
            return;
        }

        // If no LeaderElection instance, we need to initialize it
        if self.election.is_none() {
            election_debug!(
                "Pump {} initializing LeaderElection before processing Election",
                self.address
            );

            // We need to initialize our election system first
            // For this, we need to know about other pumps, but we might not have UpdatePumps yet
            // In this case, we'll create a minimal setup and let UpdatePumps fix it later
            if self.addr_pumps.is_empty() {
                error!(
                    "Pump {} received Election but has no pump information",
                    self.address
                );
                return;
            }

            self.initialize_election_channel();

            if self.election.is_none() {
                error!("Pump {} failed to initialize LeaderElection", self.address);
                return;
            }
        }

        // Debounce frequent election triggers
        let now = Instant::now();
        if let Some(last) = self.last_election {
            if now.duration_since(last).as_millis() < 500 {
                election_debug!(
                    "Ignoring rapid Election trigger ({} ms)",
                    now.duration_since(last).as_millis()
                );
                return;
            }
        }
        self.last_election = Some(now);

        // Process the election with CORRECT Bully algorithm logic
        if let Some(election) = &self.election {
            let sender_id = msg.sender_port as usize;
            let my_id = self
                .address
                .rsplit(':')
                .next()
                .and_then(|p| p.parse::<u32>().ok())
                .unwrap_or(0) as usize;

            if sender_id < my_id {
                // Sender has lower ID - we should take over the election
                election_info!(
                    "Received election from lower ID {}, starting my own election",
                    sender_id
                );
                election.trigger_election();
            } else {
                election_info!(
                    "Received election from higher/equal ID {}, acknowledging",
                    sender_id
                );
            }
        }
    }
}

impl Handler<SetLeader> for Pump {
    type Result = ();

    fn handle(&mut self, msg: SetLeader, _ctx: &mut Self::Context) -> Self::Result {
        // If we already know this leader, ignore duplicate messages
        if self.leader_port == Some(msg.leader_port) {
            leader_debug!("Duplicate SetLeader for leader {} ignored", msg.leader_port);
            return;
        }

        leader_debug!("Pump {} is LEADER", msg.leader_port);

        // FIRST: Stop the election system
        if let Some(election) = &self.election {
            election.receive_coordinator(msg.leader_port as usize);
            election.stop();
        }

        // Update leader state
        self.leader_port = Some(msg.leader_port);
        self.is_leader = self.address.ends_with(&msg.leader_port.to_string());
        self.leader_assigned = true;
        self.leader_addr = self.addr_pumps.get(&msg.leader_port).cloned();

        if self.is_leader {
            leader_debug!("Pump {} is now the leader", self.address);
        } else {
            leader_debug!(
                "Pump {} recognizes leader as {}",
                self.address,
                msg.leader_port
            );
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

//Leader
impl Handler<Expense> for Pump {
    type Result = bool;

    fn handle(&mut self, msg: Expense, _ctx: &mut Self::Context) -> Self::Result {
        fuel_info!(
            "Station Leader with address {} received Expense: Company {}, Card {}, Total {}, Date {}",
            self.address,
            msg.company_id,
            msg.card_id,
            msg.total,
            msg.date
        );
        self.mailbox_expenses_lider.push_back(msg);

        // TODO: send to admin regional and wait for their ack
        // For now, immediately send responde to sender:
        let ack = self.mailbox_expenses_lider.len() % 2 == 0;
        ack
    }
}

impl Drop for Pump {
    fn drop(&mut self) {
        if let Some(election) = &self.election {
            election.stop();
        }
    }
}
