use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::constants::PRICEPERLITER;
use common::message::Expense;
use common::message::{FuelRequest, ServiceStationYPFMessage};
use common::message::{
    NotifyAvailability, ProcessPayment, SelectServiceStation, SetAddress, Start,
};
use log::{debug, error, info};
use tokio::net::UdpSocket;
use tokio::time::timeout;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

pub struct LoadRequest {
    pub operation_code: u32,
    pub company_id: u32,
    pub card_id: u32,
    pub expense: f64,
    pub date: String,
}

// Local representation for a buffered expense including the card TCP address
pub struct BufferedExpense {
    pub company_id: u32,
    pub card_id: u32,
    pub liters: u32,
    pub card_address: String,
}

pub struct Pump {
    pub address: String,
    pub pumps: Arc<Mutex<Vec<Addr<Pump>>>>, // cuidado MUtex
    pub request_mailbox: VecDeque<LoadRequest>,
    pub mailbox_expenses: VecDeque<Expense>,
    pub buffered_expenses: VecDeque<BufferedExpense>,
    pub is_leader: bool, // Flag to indicate if this pump is the leader
    pub leader_assigned: Arc<Mutex<bool>>, // Shared flag to track if a leader is assigned
    pub service_station_address: Option<Addr<Pump>>,
    //TODO admin regional
}
impl Actor for Pump {
    type Context = Context<Self>;
}
impl Pump {
    pub fn new(pumps: Arc<Mutex<Vec<Addr<Pump>>>>, leader_assigned: Arc<Mutex<bool>>) -> Self {
        Self {
            address: String::new(),
            pumps,
            request_mailbox: VecDeque::new(),
            mailbox_expenses: VecDeque::new(),
            buffered_expenses: VecDeque::new(),
            is_leader: false,
            leader_assigned,
            service_station_address: None,
        }
    }

    /// Async helper that performs any required setup and returns a started Pump actor address.
    /// It follows the Rider-style pattern: do async/setup work before creating the actor,
    /// then create the actor with `Pump::create` and perform any actor-local initialization
    /// (like starting the listener) inside the closure.
    pub async fn spawn_with_setup(
        pumps: Arc<Mutex<Vec<Addr<Pump>>>>,
        leader_assigned: Arc<Mutex<bool>>,
    ) -> Addr<Pump> {
        let listener = Self::connect("127.0.0.1:0").await.expect("Failed to bind to address spawn with setup");
        let service_addr = listener.local_addr().unwrap().to_string();
        info!("Bound to address: {}", service_addr);
        let actor_addr = Pump::create(move |ctx| {
            let mut pump = Pump::new(pumps.clone(), leader_assigned.clone());
            {
                let mut leader_guard = leader_assigned.lock().unwrap();
                if !*leader_guard {
                    *leader_guard = true;
                    pump.is_leader = true;
                    pump.service_station_address = Some(ctx.address());
                    info!("This pump became the leader.");
                }
            }

            pump.address = service_addr.clone();

            pump
        });

        actor_addr
    }

    pub fn listen_for_card_connection(&self) {
        if self.is_leader {
            let addr = self.address.clone();
            self.start_listener(&addr,  self.pumps.clone());
        }
    }

    pub fn start_listener(
        &self,
        address: &str,
        pumps: Arc<Mutex<Vec<Addr<Pump>>>>
    ) {
        let address = address.to_string();

        tokio::spawn(async move {
            let socket = match UdpSocket::bind(&address).await {
                Ok(socket) => {
                    info!("Leader pump successfully bound to {}", address);
                    socket
                }
                Err(e) => {
                    error!("Failed to bind to address {}: {}", address, e);
                    return;
                }
            };

            let mut buffer = vec![0; 1024]; 

            loop {
                let (size, src) = match socket.recv_from(&mut buffer).await {
                    Ok((size, src)) => (size, src),
                    Err(e) => {
                        error!("Failed to receive data: {}", e);
                        continue; // Continue listening even if an error occurs
                    }
                };

                let peer_addr = src.to_string();
                info!("Received UDP message from card at {}", peer_addr);

                if let Err(e) = Self::handle_connection(&socket, &buffer[..size], &peer_addr, pumps.clone()).await {
                    error!("Error handling connection: {}", e);
                }
            }
        });
    }

    async fn handle_connection(
        socket: &UdpSocket,
        buffer: &[u8],
        peer_addr: &str,
        pumps: Arc<Mutex<Vec<Addr<Pump>>>>,
    ) -> Result<(), String> {
        match Self::receive_fuelrequest(buffer, peer_addr).await {
            Ok(Some((request, card_address))) => {
                let address = Self::find_available_pump(&pumps).await;

                if let Some(pump) = address {
                    if let Err(e) = Self::send_message_to_pump(
                        pump,
                        ServiceStationYPFMessage::RefuelRequest {
                            op_code: 0, //TODO CODE
                            request,
                            card_address,
                        },
                    )
                    .await
                    {
                        error!("Failed to send message to pump: {}", e);
                    }
                }
            }
            Ok(None) => {
                info!("Received non-refuel message, ignoring for now");
            }
            Err(e) => {
                error!("Error processing FuelRequest: {}", e);
            }
        }

        // Send a response back to the card
        if let Ok(socket_addr) = peer_addr.parse::<std::net::SocketAddr>() {
            if let Err(e) = socket.send_to(b"OK", socket_addr).await {
                error!("Failed to send response to {}: {}", peer_addr, e);
            }
        } else {
            error!("Failed to parse peer address: {}", peer_addr);
        }
           
        Ok(())
    }

    async fn find_available_pump(pumps: &Arc<Mutex<Vec<Addr<Pump>>>>) -> Option<Addr<Pump>> {
        let pumps = pumps.lock().unwrap().clone(); // Clone the data to avoid holding the lock
        for pump in pumps.iter() {
            let result = timeout(Duration::from_millis(10), pump.send(NotifyAvailability)).await;

            match result {
                Ok(Ok(is_available)) if is_available => {
                    info!("Pump {:?} is available and will handle the request.", pump);
                    return Some(pump.clone()); // Return the available pump
                }
                Ok(Ok(_)) => {
                    info!("Pump is not available.");
                }
                Ok(Err(e)) => {
                    error!("Failed to send NotifyAvailability to pump: {}", e);
                }
                Err(_) => {
                    info!("Pump {:?} did not respond in time.", pump);
                }
            }
        }
        None
    }

    async fn send_message_to_pump(
        pump: Addr<Pump>,
        msg: ServiceStationYPFMessage,
    ) -> Result<(), String> {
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

        match serde_json::from_str::<ServiceStationYPFMessage>(&req_str) {
            Ok(ServiceStationYPFMessage::RefuelRequest { op_code: _, request, card_address }) => {
                info!(
                    "Parsed RefuelRequest: company_id={}, card_id={}, liters={}, card_address={}",
                    request.company_id, request.card_id, request.liters, card_address
                );
                Ok(Some((request, card_address)))
            }
            Ok(ServiceStationYPFMessage::NotifyAvailability) | Ok(ServiceStationYPFMessage::ProcessPayment) => {
                info!("Received non-refuel message, ignoring for now");
                Ok(None)
            }
            Err(e) => Err(format!("Failed to parse request: {}\nRaw: {}", e, req_str)),
        }
    }

    async fn connect(address: &str) -> std::io::Result<tokio::net::TcpListener> {
        tokio::net::TcpListener::bind(address).await
    }

    pub fn run(&self, ctx: &mut Context<Self>) {
        if self.is_leader {
            self.listen_for_card_connection();
        }

        ctx.run_interval(Duration::from_secs(1), |actor, _ctx| {
            debug!("Pump is running and checking for messages with address {}", actor.address);

            if let Some(request) = actor.request_mailbox.pop_front() {
                info!(
                    "Pump is processing request: Operation {}, Company {}, Card {}, Expense {}, Date {}",
                    request.operation_code,
                    request.company_id,
                    request.card_id,
                    request.expense,
                    request.date
                );
                
                actor.buffered_expenses.push_back(BufferedExpense {
                    company_id: request.company_id,
                    card_id: request.card_id,
                    liters: request.expense as u32,                   
                    card_address: String::new(),    
                });
            }
        });
    }
}

impl Handler<SelectServiceStation> for Pump {
    type Result = Option<String>; // TODO Changed Addr<Pump>

    fn handle(&mut self, _msg: SelectServiceStation, _ctx: &mut Self::Context) -> Self::Result {
        None
    }
}

// Handle incoming messages from the service station (RefuelRequest)
impl Handler<ServiceStationYPFMessage> for Pump {
    type Result = ();

    fn handle(&mut self, msg: ServiceStationYPFMessage, _ctx: &mut Self::Context) -> Self::Result {
        match msg {
            ServiceStationYPFMessage::RefuelRequest {
                op_code: _op,
                request,
                card_address,
            } => {
                info!(
                    "Pump actor received RefuelRequest: company={}, card={}, liters={} addr={}",
                    request.company_id, request.card_id, request.liters, card_address
                );

                self.buffered_expenses.push_back(BufferedExpense {
                    company_id: request.company_id,
                    card_id: request.card_id,
                    liters: request.liters,
                    card_address,
                });
            }
            ServiceStationYPFMessage::NotifyAvailability => {
                info!("Received NotifyAvailability message, no action taken.");
            }
            ServiceStationYPFMessage::ProcessPayment => {
                info!("Received ProcessPayment message, no action taken.");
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
                info!("This pump became leader; listener will report bound address shortly.");
            }
        }

        debug!(
            "Pump added to the shared list. Total pumps: {}",
            pumps.len()
        );
        self.run(ctx);
    }
}
// Implement the Handler trait for ProcessPayment - PUMP
impl Handler<ProcessPayment> for Pump {
    type Result = ();

    fn handle(&mut self, msg: ProcessPayment, _ctx: &mut Self::Context) {
        debug!(
            "Processing payment: Operation {}, Company {}, Card {}, Address {}, is the leader? {}",
            msg.operation_code,
            msg.company_id,
            msg.card_id,
            msg.card_address,
            self.is_leader
        );

        self.buffered_expenses.push_back(BufferedExpense {
            company_id: msg.company_id,
            card_id: msg.card_id,
            liters: msg.liters,
            card_address: msg.card_address.clone(),
        });

        //crear expense
        let expense = common::message::Expense {
            company_id: msg.company_id,
            card_id: msg.card_id,
            total: (msg.liters as f64) * PRICEPERLITER,
            date: "2025-16-11".to_string(), //TODO fecha
        };

        //mandar al lider
        //pump.sendto mailbox delleader

        // enviar al líder
        if let Some(leader) = &self.service_station_address {
            leader.do_send(expense);
        } else {
            error!("No leader_addr found! Cannot send expense to leader");
        }
    }
}

//Leader
impl Handler<Expense> for Pump {
    type Result = ();

    fn handle(&mut self, msg: Expense, _ctx: &mut Self::Context) {
        info!(
            "Station Lider with address {} received Expense: Company {}, Card {}, Total {}, Date {}",
            self.address, msg.company_id, msg.card_id, msg.total , msg.date
        );

        //TODO SEND TO ADMIN REGIONAL
        if let Some(service_station_address) = self.service_station_address.as_ref() {
            service_station_address.do_send(msg);
        } else {
            error!("No admin address found! Cannot send expense to admin.");
        }
    }
}
