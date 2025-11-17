use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::constants::PRICEPERLITER;
use common::message::Expense;
use common::message::{FuelRequest, ServiceStationYPFMessage};
use common::message::{
    NotifyAvailability, ProcessPayment, SelectServiceStation, SetAddress, Start,
};
use log::{debug, error, info};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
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
    pub limit: u32,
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
        // Bind to 127.0.0.1:0 to get a unique address for each pump
        let listener = Self::connect("127.0.0.1:0").await.expect("Failed to bind to address spawn with setup");
        let service_addr = listener.local_addr().unwrap().to_string();
        info!("Bound to address: {}", service_addr);
        // Create the actor and run actor-local initialization inside the create closure
        let actor_addr = Pump::create(move |ctx| {
            // Build the Pump instance
            let mut pump = Pump::new(pumps.clone(), leader_assigned.clone());

            // Assign leader role to the first pump
            {
                let mut leader_guard = leader_assigned.lock().unwrap();
                if !*leader_guard {
                    *leader_guard = true;
                    pump.is_leader = true;
                    pump.service_station_address = Some(ctx.address());
                    info!("This pump became the leader.");
                }
            }

            // Assign the unique address to the pump
            pump.address = service_addr.clone();

            pump
        });

        actor_addr
    }

    pub fn listen_for_card_connection(&self, ctx: &mut Context<Self>) {
        if self.is_leader {
            // Use the pump's own address for the listener
            let addr = self.address.clone();
            let pump_addr = ctx.address();
            self.start_listener(&addr, pump_addr, self.pumps.clone());
        }
    }

    pub fn start_listener(
        &self,
        address: &str,
        pump_addr: Addr<Pump>,
        pumps: Arc<Mutex<Vec<Addr<Pump>>>>
    ) {
        let address = address.to_string();
        let pump_addr = pump_addr.clone();

        tokio::spawn(async move {
            for _ in 0..3 {

                match Self::connect(&address).await {
                    Ok(tokio_listener) => {
                        match tokio_listener.local_addr() {
                            Ok(local) => {
                                info!("Leader pump successfully bound to {}", local);
                                let _ = pump_addr.do_send(SetAddress {
                                    address: local.to_string(),
                                });
                            }
                            Err(e) => {
                                error!("Could not get local_addr for listener {}: {}", address, e);
                            }
                        }

                        info!("Leader pump listening on {}", address);

                        // Start accepting connections
                        Self::accept_loop(tokio_listener, pumps).await;
                        break; // Successfully bound, exit the retry loop
                    }
                    Err(e) => {
                        error!("Failed to bind to address when starting listener {}: {}", address, e);
                    }
                }
            }
        });
    }

    async fn connect(address: &str) -> std::io::Result<TcpListener> {
        TcpListener::bind(address).await
    }
    async fn accept_loop(listener: TcpListener, pumps: Arc<Mutex<Vec<Addr<Pump>>>>) {
        let semaphore = Arc::new(tokio::sync::Semaphore::new(100)); // Limit to 100 connections
        loop {
            match listener.accept().await {
                Ok((stream, _addr)) => {
                    let pumps = pumps.clone();
                    let permit = semaphore.clone().acquire_owned().await.unwrap();
                    tokio::spawn(async move {
                        let _permit = permit; // Keep the permit alive for the duration of the task
                        Self::handle_connection(stream, pumps).await;
                    });
                }
                Err(e) => {
                    error!("Failed to accept connection: {}", e);
                }
            }
        }
    }
    async fn handle_connection(
        mut stream: TcpStream,
        pumps: Arc<Mutex<Vec<Addr<Pump>>>>
    ) {
        let peer_addr = stream
            .peer_addr()
            .map(|p| p.to_string())
            .unwrap_or_else(|_| "unknown".into());
    
        info!("Received connection from card at {}", peer_addr);
    
        if let Err(e) = Self::receive_fuelrequest(&mut stream, &peer_addr).await {
            error!("Error receiving FuelRequest: {}", e);
            let _ = stream.shutdown().await; // Gracefully close the connection
            return;
        }

        let address = Self::find_available_pump(&pumps).await;

        if let Some(pump) = address {
            if let Err(e) = Self::send_message_to_pump(pump, ServiceStationYPFMessage::NotifyAvailability).await {
                error!("Failed to send message to pump: {}", e);
            }
        }

    
        Self::log_and_send_response(&mut stream, b"OK").await;
    }

    async fn find_available_pump(pumps: &Arc<Mutex<Vec<Addr<Pump>>>>) -> Option<Addr<Pump>> {
         // Notify pumps and find an available one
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

    pub async fn send_response(stream: &mut TcpStream, msg: &[u8]) -> std::io::Result<()> {
        stream.write_all(msg).await
    }

    async fn log_and_send_response(stream: &mut TcpStream, msg: &[u8]) {
        if let Err(e) = Self::send_response(stream, msg).await {
            error!("Failed to send response: {}", e);
        }
    }

    // receive fuelrequest -> read from stream, parse JSON into FuelRequest
    // returns Ok(Some((FuelRequest, peer_addr))) on success,
    // Ok(None) if client closed the connection (0 bytes),
    // Err(String) on read/parse error
    pub async fn receive_fuelrequest(
        stream: &mut TcpStream,
        peer_addr: &str,
    ) -> Result<Option<(FuelRequest, String)>, String> {
        let mut req_str = String::new();
        if let Err(e) = stream.read_to_string(&mut req_str).await {
            return Err(format!("Failed to read from stream: {}", e));
        }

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
                // Option 1: ignore these here, maybe log
                info!("Received non-refuel message, ignoring for now");
                Ok(None)
            }
            Err(e) => Err(format!("Failed to parse request: {}\nRaw: {}", e, req_str)),
        }
    }

    pub fn run(&self, ctx: &mut Context<Self>) {
        if self.is_leader {
            self.listen_for_card_connection(ctx);
        }

        ctx.run_interval(Duration::from_secs(1), |actor, _ctx| {
            debug!("Pump is running and checking for messages with address {}", actor.address);

            //pump receives request_mailboz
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
                    limit: 0,                      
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
                // Log received values (FuelRequest has public fields)
                info!(
                    "Pump actor received RefuelRequest: company={}, card={}, liters={} addr={}",
                    request.company_id, request.card_id, request.liters, card_address
                );

                // Buffer the expense together with the TCP address of the card
                self.buffered_expenses.push_back(BufferedExpense {
                    company_id: request.company_id,
                    card_id: request.card_id,
                    liters: request.liters,
                    limit: request.limit,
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

        // Add this pump's address to the shared list
        let addr = ctx.address();
        let mut pumps = self.pumps.lock().unwrap();
        pumps.push(addr);

        // Assign leader role to the first pump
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
            "Processing payment: Operation {}, Company {}, Card {}, Liters {}, Limit {}, Address {}, is the leader? {}",
            msg.operation_code,
            msg.company_id,
            msg.card_id,
            msg.liters,
            msg.limit,
            msg.card_address,
            self.is_leader
        );

        self.buffered_expenses.push_back(BufferedExpense {
            company_id: msg.company_id,
            card_id: msg.card_id,
            liters: msg.liters,
            limit: msg.limit,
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
