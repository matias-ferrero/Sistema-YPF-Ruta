use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::constants::PRICEPERLITER;
use common::message::Expense;
use common::message::{FuelRequest, MessagesPump};
use common::message::{RefuelRequest, SetAddress, Start};

use common::message::FuelRequestData;
use common::message::{GasPumpYPFMessage, MsgType};
use common::tcp_protocol::TCPProtocol;
use log::{debug, error, info};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, UdpSocket};

pub struct Pump {
    pub address: String,
    pub pumps: Arc<Mutex<Vec<Addr<Pump>>>>, // cuidado MUtex
    pub request_mailbox: VecDeque<RefuelRequest>,
    pub mailbox_expenses_lider: VecDeque<Expense>,
    pub buffered_expenses_pump: VecDeque<Expense>,
    pub is_leader: bool,
    pub leader_assigned: Arc<Mutex<bool>>,
    pub service_station_address: Option<Addr<Pump>>,
    pub leader_addr: Arc<Mutex<Option<Addr<Pump>>>>,
    //TODO admin regional
}
impl Actor for Pump {
    type Context = Context<Self>;
}
impl Pump {
    pub fn new(
        pumps: Arc<Mutex<Vec<Addr<Pump>>>>,
        leader_assigned: Arc<Mutex<bool>>,
        leader_addr: Arc<Mutex<Option<Addr<Pump>>>>,
    ) -> Self {
        Self {
            address: String::new(),
            pumps,
            request_mailbox: VecDeque::new(),
            mailbox_expenses_lider: VecDeque::new(),
            buffered_expenses_pump: VecDeque::new(),
            is_leader: false,
            leader_assigned,
            service_station_address: None,
            leader_addr,
        }
    }

    pub async fn spawn_with_setup(
        pumps: Arc<Mutex<Vec<Addr<Pump>>>>,
        leader_assigned: Arc<Mutex<bool>>,
        leader_handle: Arc<Mutex<Option<Addr<Pump>>>>,
        bind_addr: String,
    ) -> Addr<Pump> {
        let actor_addr = Pump::create(move |_ctx| {
            let mut pump = Pump::new(
                pumps.clone(),
                leader_assigned.clone(),
                leader_handle.clone(),
            );

            pump.address = bind_addr.clone();
            info!(
                "Created pump instance with address {} (will start on Start)",
                bind_addr
            );

            pump
        });

        actor_addr
    }

    pub fn listen_for_card_connection(&self) {
        let addr = self.address.clone();
        self.start_listener(&addr, self.leader_addr.clone());
    }
    pub fn start_listener(&self, address: &str, leader_handle: Arc<Mutex<Option<Addr<Pump>>>>) {
        let address = address.to_string();

        tokio::spawn(async move {
            let listener = match TcpListener::bind(&address).await {
                Ok(l) => {
                    info!("pump successfully bound to {}", address);
                    l
                }
                Err(e) => {
                    error!("Failed to bind TCP listener to address {}: {}", address, e);
                    return;
                }
            };

            loop {
                let (stream, peer_addr) = match listener.accept().await {
                    Ok(s) => s,
                    Err(e) => {
                        error!("Failed to accept TCP connection: {}", e);
                        continue;
                    }
                };

                let leader_handle = leader_handle.clone();

                tokio::spawn(async move {
                    let (mut reader, mut writer) = stream.into_split();

                    // Read one framed message from the connection
                    let msg_type =
                        match TCPProtocol::receive_msg_type_from_reader(&mut reader).await {
                            Ok(t) => t,
                            Err(e) => {
                                error!("Failed to read message type from {}: {}", peer_addr, e);
                                return;
                            }
                        };

                    match msg_type {
                        MsgType::FuelRequest => {
                            match TCPProtocol::receive_msg_from_reader::<GasPumpYPFMessage>(
                                &mut reader,
                            )
                            .await
                            {
                                Ok(GasPumpYPFMessage::FuelRequest {
                                    request,
                                    card_address,
                                }) => {
                                    if let Err(e) = Self::process_fuel_request(
                                        request,
                                        card_address,
                                        leader_handle.clone(),
                                        Some(&mut writer),
                                    )
                                    .await
                                    {
                                        error!(
                                            "Error processing fuel request from {}: {}",
                                            peer_addr, e
                                        );
                                    }
                                }
                                Ok(_) => {
                                    info!("Received unexpected protocol message from {}", peer_addr)
                                }
                                Err(e) => error!(
                                    "Failed to parse protocol message from {}: {}",
                                    peer_addr, e
                                ),
                            }
                        }
                        MsgType::FuelComplete => info!("Received FuelComplete from {}", peer_addr),
                    }
                });
            }
        });
    }
    /// Centralized handling of an incoming fuel request.
    /// - builds an Expense
    /// - forwards it to the leader pump (if available) and waits for its ack
    /// - awits for response of the leader
    /// - writes a FuelComplete reply on the provided TCP writer
    pub async fn process_fuel_request(
        request: FuelRequestData,
        card_address: String,
        leader_handle: Arc<Mutex<Option<Addr<Pump>>>>,
        writer: Option<&mut OwnedWriteHalf>,
    ) -> Result<(), String> {
        info!(
            "Processing FuelRequest: company_id={}, card_id={}, liters={}, card_address={}",
            request.company_id, request.card_id, request.liters, card_address
        );

        let expense = common::message::Expense {
            company_id: request.company_id,
            card_id: request.card_id,
            total: (request.liters as f64) * PRICEPERLITER,
            date: String::new(),
        };

        info!(
            "Created expense: company={}, card={}, total={}",
            expense.company_id, expense.card_id, expense.total
        );

        let leader_opt = leader_handle.lock().unwrap().clone();
        let leader_ack = if let Some(leader) = leader_opt {
            match Self::send_message_to_lider(leader, expense.clone()).await {
                Ok(ack) => {
                    info!("Forwarded expense to leader pump.");
                    ack
                }
                Err(e) => {
                    error!("Failed to send expense to leader: {}", e);
                    return Err(format!("Failed to send expense to leader: {}", e));
                }
            }
        } else {
            error!("No leader pump assigned; cannot forward expense");
            return Err("No leader pump assigned".to_string());
        };

        // If we have a TCP writer (card connection), send a FuelComplete reply
        if let Some(w) = writer {
            let complete_msg = GasPumpYPFMessage::FuelComplete {
                request: request.clone(),
                success: leader_ack,
            };

            if let Err(e) =
                TCPProtocol::send_with_writer(w, MsgType::FuelComplete, &complete_msg).await
            {
                error!("Failed to send FuelComplete to card: {}", e);
                return Err(format!("Failed to send FuelComplete: {}", e));
            }
        }

        Ok(())
    }

    pub async fn handle_connection(
        _socket: &UdpSocket,
        buffer: &[u8],
        peer_addr: &str,
        service_station_address: Option<Addr<Pump>>,
    ) -> Result<(), String> {
        match Self::receive_fuelrequest(buffer, peer_addr).await {
            Ok(Some((request, card_address))) => {
                info!(
                    "Pump (no leader) received RefuelRequest: company_id={}, card_id={}, liters={}",
                    request.company_id, request.card_id, request.liters
                );

                // Convert to protocol request type and reuse centralized handler. Create a
                // transient leader_handle wrapper from the optional service_station_address so
                // we can call the same process_fuel_request API used by the TCP path.
                let proto_req = FuelRequestData {
                    company_id: request.company_id,
                    card_id: request.card_id,
                    liters: request.liters,
                };

                let leader_handle = Arc::new(Mutex::new(service_station_address.clone()));

                if let Err(e) =
                    Self::process_fuel_request(proto_req, card_address, leader_handle, None).await
                {
                    error!(
                        "Error processing UDP fuel request from {}: {}",
                        peer_addr, e
                    );
                    return Err(e);
                }

                Ok(())
            }
            Ok(None) => {
                info!("Received non-refuel message from {}, ignoring.", peer_addr);
                Ok(())
            }
            Err(e) => Err(e),
        }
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
        info!("Raw message received from {}: {}", peer_addr, req_str);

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
                info!(
                    "Refueld Request: company_id={}, card_id={}, liters={}, card_address={}",
                    fuel_request.company_id,
                    fuel_request.card_id,
                    fuel_request.liters,
                    card_address
                );
                Ok(Some((fuel_request, card_address)))
            }
            Ok(_) => {
                // Other MessagesPump variants are not fuel requests for the card listener.
                Ok(None)
            }
            Err(e) => Err(format!("Failed to parse request: {}", e)),
        }
    }

    pub fn run(&self, _ctx: &mut Context<Self>) {
        if !self.is_leader {
            self.listen_for_card_connection();
        }
    }
}

// Handler to receive the actual bound address from the listener thread
impl Handler<SetAddress> for Pump {
    type Result = ();

    fn handle(&mut self, msg: SetAddress, _ctx: &mut Self::Context) -> Self::Result {
        self.address = msg.address.clone();
        info!("Pump saved its address: {}", self.address);

        if self.is_leader {
            info!("Leader pump is now listening on {}", self.address);
        }
    }
}

impl Handler<Start> for Pump {
    type Result = ();

    fn handle(&mut self, _msg: Start, ctx: &mut Self::Context) {
        debug!("Pump actor started.");

        let addr = ctx.address();
        let mut pumps = self.pumps.lock().unwrap();
        pumps.push(addr);

        {
            let mut leader_assigned = self.leader_assigned.lock().unwrap();
            if !*leader_assigned {
                self.is_leader = true;
                *leader_assigned = true;
                // mark leader and store leader address so other pumps can forward to it
                let leader = ctx.address();
                self.service_station_address = Some(leader.clone());
                // also update the shared leader handle so listeners can find it
                *self.leader_addr.lock().unwrap() = Some(leader.clone());
                info!(
                    "This pump became the leader. The listener will report the bound address shortly."
                );
            }
        }

        debug!(
            "Pump added to the shared list. Total pumps: {}",
            pumps.len()
        );
        self.run(ctx);
    }
}

//Leader
impl Handler<Expense> for Pump {
    // Return a bool ack to the sender
    type Result = bool;

    fn handle(&mut self, msg: Expense, _ctx: &mut Self::Context) -> Self::Result {
        info!(
            "Station Leader with address {} received Expense: Company {}, Card {}, Total {}, Date {}",
            self.address, msg.company_id, msg.card_id, msg.total, msg.date
        );
        self.mailbox_expenses_lider.push_back(msg);

        // TODO: send to admin regional and wait for their ack
        // For now, immediately send responde to sender:
        let ack = self.mailbox_expenses_lider.len() % 2 == 0;
        ack
    }
}
