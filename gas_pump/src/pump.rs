use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::constants::PRICEPERLITER;
use common::message::Expense;
use common::message::{FuelRequest, MessagesPump};
use common::message::{NotifyAvailability, RefuelRequest, SelectServiceStation, SetAddress, Start};

use common::message::{GasPumpYPFMessage, MsgType};
use common::tcp_protocol::TCPProtocol;
use log::{debug, error, info};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::net::{TcpListener, UdpSocket};
use tokio::time::timeout;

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
                                    info!(
                                        "Refueld Request: company_id={}, card_id={}, liters={}, card_address={}",
                                        request.company_id,
                                        request.card_id,
                                        request.liters,
                                        card_address
                                    );

                                    let expense = common::message::Expense {
                                        company_id: request.company_id,
                                        card_id: request.card_id,
                                        total: (request.liters as f64) * PRICEPERLITER,
                                        date: String::new(),
                                    };

                                    let leader_opt = leader_handle.lock().unwrap().clone();
                                    if let Some(leader) = leader_opt {
                                        if let Err(e) =
                                            Self::send_message_to_lider(leader, expense.clone())
                                                .await
                                        {
                                            error!("Failed to send expense to leader: {}", e);
                                        } else {
                                            info!("Forwarded expense to leader pump.");
                                        }
                                    } else {
                                        error!("No leader pump assigned; cannot forward expense");
                                    }
                                    // TODO WAIT FOR RESPONSE OF YPF LEADER
                                    let complete_msg = GasPumpYPFMessage::FuelComplete {
                                        request: request.clone(),
                                        success: true,
                                    };

                                    if let Err(e) = TCPProtocol::send_with_writer(
                                        &mut writer,
                                        MsgType::FuelComplete,
                                        &complete_msg,
                                    )
                                    .await
                                    {
                                        error!(
                                            "Failed to send FuelComplete to card {}: {}",
                                            peer_addr, e
                                        );
                                    } else {
                                        info!("Sent FuelComplete to card {}", peer_addr);
                                    }
                                }
                                Ok(_) => {
                                    info!(
                                        "Received unexpected protocol message from {}",
                                        peer_addr
                                    );
                                }
                                Err(e) => {
                                    error!(
                                        "Failed to parse protocol message from {}: {}",
                                        peer_addr, e
                                    );
                                }
                            }
                        }
                        MsgType::FuelComplete => {
                            // handle FuelComplete if needed
                            info!("Received FuelComplete from {}", peer_addr);
                        }
                    }
                });
            }
        });
    }
    pub async fn handle_connection(
        _socket: &UdpSocket,
        buffer: &[u8],
        peer_addr: &str,
        service_station_address: Option<Addr<Pump>>,
    ) -> Result<(), String> {
        match Self::receive_fuelrequest(buffer, peer_addr).await {
            Ok(Some((request, _card_address))) => {
                info!(
                    "Pump (no lider) Received RefuelRequest: company_id={}, card_id={}, liters={}",
                    request.company_id, request.card_id, request.liters
                );
                let expense = common::message::Expense {
                    company_id: request.company_id,
                    card_id: request.card_id,
                    total: (request.liters as f64) * PRICEPERLITER,
                    date: "2025-11-21".to_string(), // TODO: get current date
                };

                info!(
                    "Created expense: company={}, card={}, total={}",
                    expense.company_id, expense.card_id, expense.total
                );

                if let Some(leader_addr) = service_station_address {
                    Self::send_message_to_lider(leader_addr, expense.clone()).await?;
                    info!("Forwarded expense to leader pump.");
                } else {
                    error!("No leader pump assigned; cannot forward expense");
                }

                //guardar expense en buffered expenses
                // recibir respuesta
                // enviar resultado a tarjeta
                Ok(())
            }
            Ok(None) => {
                info!("Received non-refuel message from {}, ignoring.", peer_addr);
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    async fn send_message_to_lider(pump: Addr<Pump>, msg: Expense) -> Result<(), String> {
        match pump.send(msg).await {
            Ok(_) => Ok(()),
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

    async fn connect(address: &str) -> std::io::Result<tokio::net::TcpListener> {
        tokio::net::TcpListener::bind(address).await
    }

    pub fn run(&self, _ctx: &mut Context<Self>) {
        if !self.is_leader {
            self.listen_for_card_connection();
        }
        //todo else lider
    }

    async fn send_message_to_card(card_address: String, expense: common::message::Expense) {
        // Send to the card
        if let Ok(card_socket_addr) = card_address.parse::<std::net::SocketAddr>() {
            let udp_socket = match tokio::net::UdpSocket::bind("0.0.0.0:0").await {
                Ok(socket) => socket,
                Err(e) => {
                    error!("Failed to bind UDP socket: {}", e);
                    return;
                }
            }; // Bind to any available port
            let serialized_expense = serde_json::to_string(&expense).unwrap();

            if let Err(e) = udp_socket
                .send_to(serialized_expense.as_bytes(), card_socket_addr)
                .await
            {
                error!("Failed to send expense to card {}: {}", card_socket_addr, e);
            } else {
                info!("Sent expense to card at {}", card_socket_addr);
            }
        } else {
            error!("Invalid card address: {}", card_address);
        }
    }
}

impl Handler<SelectServiceStation> for Pump {
    type Result = Option<String>; // TODO Changed Addr<Pump>

    fn handle(&mut self, _msg: SelectServiceStation, _ctx: &mut Self::Context) -> Self::Result {
        None
    }
}

impl Handler<MessagesPump> for Pump {
    type Result = ();

    fn handle(&mut self, msg: MessagesPump, ctx: &mut Self::Context) -> Self::Result {
        match msg {
            MessagesPump::SelectServiceStation => {
                info!("Received SelectServiceStation message.");
                ctx.address().do_send(SelectServiceStation);
            }
            MessagesPump::NotifyAvailability => {
                info!("Received NotifyAvailability message.");
                ctx.address().do_send(NotifyAvailability);
            }
            MessagesPump::Start => {
                info!("Received Start message.");
                ctx.address().do_send(Start);
            }
            MessagesPump::RefuelRequest {
                op_code,
                request,
                card_address,
            } => {
                info!("Received Refueld Request message.");
                ctx.address().do_send(common::message::RefuelRequest {
                    op_code: op_code,
                    request,
                    card_address: card_address,
                });
            }
            MessagesPump::Expense { .. } => {
                info!("Received Expense message.");
                let expense = Expense {
                    company_id: 0,       // TODO
                    card_id: 0,          // Replace with appropriate value
                    total: 0.0,          // Replace with appropriate value
                    date: String::new(), // Replace with appropriate value
                };
                ctx.address().do_send(expense);
            }
            MessagesPump::SetAddress { .. } => {
                info!("Received SetAddress message.");
                //TODO
            }
        }
    }
}

impl Handler<NotifyAvailability> for Pump {
    type Result = bool;

    fn handle(&mut self, _msg: NotifyAvailability, _ctx: &mut Self::Context) -> Self::Result {
        info!("Pump is now available.");
        true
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
// Implement the Handler trait for ProcessPayment - Pump
impl Handler<RefuelRequest> for Pump {
    type Result = ();

    fn handle(&mut self, msg: RefuelRequest, _ctx: &mut Self::Context) {
        debug!(
            "Processing payment: Operation {}, Company {}, Card {}, Address {}, is the leader? {}",
            msg.op_code,
            msg.request.company_id,
            msg.request.card_id,
            msg.card_address,
            self.is_leader
        );

        //crear expense
        let expense = common::message::Expense {
            company_id: msg.request.company_id,
            card_id: msg.request.card_id,
            total: (msg.request.liters as f64) * PRICEPERLITER,
            date: "2025-16-11".to_string(), //TODO fecha
        };
        self.buffered_expenses_pump.push_back(expense.clone());

        //mandar al lider
        //pump.sendto mailbox delleader

        // enviar al líder
        if let Some(leader) = &self.service_station_address {
            info!(
                "Sending expense to leader pump: Company {}, Card {}, Total {}, Date {}",
                expense.company_id, expense.card_id, expense.total, expense.date
            );
            leader.do_send(expense.clone());
        } else {
            error!("No leader_addr found! Cannot send expense to leader");
        }
        // enviar a la tarjeta
        tokio::spawn(Self::send_message_to_card(
            msg.card_address.clone(),
            expense,
        ));
    }
}

//Leader
impl Handler<Expense> for Pump {
    type Result = ();

    fn handle(&mut self, msg: Expense, _ctx: &mut Self::Context) {
        info!(
            "Station Lider with address {} received Expense: Company {}, Card {}, Total {}, Date {}",
            self.address, msg.company_id, msg.card_id, msg.total, msg.date
        );

        //TODO SEND TO ADMIN REGIONAL
        /*  if let Some(service_station_address) = self.service_station_address.as_ref() {
            match service_station_address.try_send(msg) {
                Ok(_) => info!("Expense successfully sent to admin."),
                Err(e) => error!("Failed to send expense to admin: {}", e),
            }
        } else {
            error!("No admin address found! Cannot send expense to admin.");
        }*/
    }
}
