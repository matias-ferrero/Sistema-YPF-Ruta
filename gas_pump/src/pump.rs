use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::constants::PRICEPERLITER;
use common::message::Expense;
use common::message::{FuelRequest, ServiceStationYPFMessage};
use common::message::{NotifyAvailability, ProcessPayment, SelectServiceStation, Start, SetAddress};
use log::{debug, error, info};
use std::io::{Read, Write};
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
    pub service_station_address: Option<String>,
    //TODO admin regional
}
impl Actor for Pump {
    type Context = Context<Self>;
}
impl Pump {
    pub fn new(pumps: Arc<Mutex<Vec<Addr<Pump>>>>, leader_assigned: Arc<Mutex<bool>>) -> Self {
        Self {

            address: String::new(),            pumps,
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
    // Placeholder for async setup work (config, DNS, etc.). Currently nothing to await,
    // but kept as async to allow future awaits (e.g. reading config or connecting).
    // Use port 0 so the OS assigns a free port (randomized port) for each leader.
    let service_addr = "127.0.0.1:0".to_string();

        // Create the actor and run actor-local initialization inside the create closure
        let actor_addr = Pump::create(move |ctx| {
            // Build the Pump instance
            let mut pump = Pump::new(pumps.clone(), leader_assigned.clone());

            // Decide leader here (first created becomes leader). This mirrors the previous Start logic
            let mut leader_guard = leader_assigned.lock().unwrap();
            if !*leader_guard {
                *leader_guard = true;
                pump.is_leader = true;
                pump.service_station_address = Some(service_addr.clone());
                // Save this pump's public address (will be overwritten if listener reports a different bound address)
                pump.address = service_addr.clone();
                // start listening for cards (spawns a thread)
                pump.start_listener(&service_addr, ctx.address());
                info!("Spawned pump and started listener on {}", service_addr);
            }

            pump
        });

        actor_addr
    }

    pub fn listen_for_card_connection(&self, ctx: &mut Context<Self>) {
        if self.is_leader {
            // Use configured service station address if present, otherwise fallback to constant
            let addr = self
                .service_station_address
                .as_deref()
                .unwrap_or("127.0.0.1:0")
                .to_string();
            // pass the actor address so the listener thread can notify the actor
            let pump_addr = ctx.address();
            self.start_listener(&addr, pump_addr);
        }
    }
    pub fn start_listener(&self, address: &str, pump_addr: Addr<Pump>) {
        let address = address.to_string();
        let pump_addr = pump_addr.clone();

        std::thread::spawn(move || match Self::connect(&address) {
            Ok(listener) => {
                // Inform actor of the actual bound address (OS may adjust/address may be resolved)
                match listener.local_addr() {
                    Ok(local) => {
                        let _ = pump_addr.do_send(SetAddress { address: local.to_string() });
                    }
                    Err(e) => {
                        error!("Could not get local_addr for listener {}: {}", address, e);
                    }
                }
                info!("Leader pump listening on {}", address);
                Self::accept_loop(listener, pump_addr);
            }
            Err(e) => {
                error!("Could not bind to {}: {}", address, e);
            }
        });
    }

    fn connect(address: &str) -> std::io::Result<std::net::TcpListener> {
        std::net::TcpListener::bind(address)
    }
    fn accept_loop(listener: std::net::TcpListener, pump_addr: Addr<Pump>) {
        for stream in listener.incoming() {
            match stream {
                Ok(mut stream) => {
                    Self::handle_connection(&mut stream, &pump_addr);
                }
                Err(e) => {
                    error!("Failed to accept connection: {}", e);
                }
            }
        }
    }
    fn handle_connection(stream: &mut std::net::TcpStream, pump_addr: &Addr<Pump>) {
        let peer_addr = stream
            .peer_addr()
            .map(|p| p.to_string())
            .unwrap_or_else(|_| "unknown".into());

        info!("Receive connection of card from {}", peer_addr);

        match Self::receive_fuelrequest(stream, &peer_addr) {
            Ok(Some((request, addr))) => {
                info!(
                    "Received FuelRequest: card_id={}, liters={} from {}",
                    request.card_id, request.liters, addr
                );

                let msg = ServiceStationYPFMessage::RefuelRequest {
                    op_code: 0,
                    request,
                    card_address: addr.clone(),
                };

                pump_addr.do_send(msg);

                if let Err(e) = Self::send_response(stream, b"OK") {
                    error!("Failed to send OK to {}: {}", addr, e);
                }
            }

            Ok(None) => {
                error!("Client {} closed the connection", peer_addr);
            }

            Err(err_msg) => {
                error!("{}", err_msg);
                let _ = Self::send_response(stream, b"ERROR_PARSE");
            }
        }
    }

    fn send_response(stream: &mut std::net::TcpStream, msg: &[u8]) -> std::io::Result<()> {
        stream.write_all(msg)
    }

    // receive fuelrequest -> read from stream, parse JSON into FuelRequest
    // returns Ok(Some((FuelRequest, peer_addr))) on success,
    // Ok(None) if client closed the connection (0 bytes),
    // Err(String) on read/parse error
    fn receive_fuelrequest(
        stream: &mut std::net::TcpStream,
        peer_addr: &str,
    ) -> Result<Option<(FuelRequest, String)>, String> {
        let mut buffer = [0u8; 4096];

        match stream.read(&mut buffer) {
            Ok(bytes_read) if bytes_read > 0 => {
                let req_str = String::from_utf8_lossy(&buffer[..bytes_read]);

                // Try to parse as a direct FuelRequest first (legacy/simple clients)
                if let Ok(request) = serde_json::from_str::<FuelRequest>(&req_str) {
                    Ok(Some((request, peer_addr.to_string())))
                } else {
                    // Otherwise try to parse as the ServiceStationYPFMessage wrapper and extract the inner request
                    match serde_json::from_str::<ServiceStationYPFMessage>(&req_str) {
                        Ok(ServiceStationYPFMessage::RefuelRequest {
                            op_code: _op,
                            request,
                            card_address,
                        }) => Ok(Some((request, card_address))),
                        Err(e) => Err(format!("Failed to parse request: {}\nRaw: {}", e, req_str)),
                    }
                }
            }

            Ok(_) => Ok(None), // closed connection

            Err(e) => Err(format!("Failed reading from client {}: {}", peer_addr, e)),
        }
    }

    pub fn run(&self, ctx: &mut Context<Self>) {
        if self.is_leader {
            debug!("Pump is running as leader.");
            self.listen_for_card_connection(ctx);
        } else {
            debug!("Pump is running as follower.");
        }
        // Schedule a periodic task every 1 second
        ctx.run_interval(Duration::from_secs(1), |actor, _ctx| {
            debug!("Pump is running and checking for messages...");

            // Process requests in the mailbox
            if let Some(request) = actor.request_mailbox.pop_front() {
                info!(
                    "Pump is Pocessing request: Operation {}, Company {}, Card {}, Expense {}, Date {}",
                    request.operation_code,
                    request.company_id,
                    request.card_id,
                    request.expense,
                    request.date
                );
                actor.buffered_expenses.push_back(BufferedExpense {
                    company_id: request.company_id,
                    card_id: request.card_id,
                    liters: request.expense as u32, // assuming expense represents liters here
                    limit: 0,                       // default limit, adjust as needed
                    card_address: String::new(),    // default address, adjust as needed
                });

            }

            // Process buffered expenses
            if let Some(buffered) = actor.buffered_expenses.pop_front() {
                info!(
                    "Processing buffered expense: Card {}, Company {}, Liters {}, Limit {}, Addr {}",
                    buffered.card_id, buffered.company_id, buffered.liters, buffered.limit, buffered.card_address
                );
            
                //create expense
                let expense = Expense {
                    company_id: buffered.company_id,
                    card_id:  buffered.card_id,
                    total: (buffered.liters as f64) * PRICEPERLITER,
                    date: String::new(),
                };

                //send to lider service station mailbox
                // Send expense to the leader pump if available (fallback to local mailbox)
                if let Some(leader) = actor.pumps.lock().unwrap().get(0).cloned() {
                    leader.do_send(expense);
                } else {
                    // no leader known, buffer expense
                    actor.mailbox_expenses.push_back(expense);
                }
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
        }
    }
}

impl Handler<NotifyAvailability> for Pump {
    type Result = ();

    fn handle(&mut self, _msg: NotifyAvailability, _ctx: &mut Self::Context) {
        info!("Pump is now available.");
    }
}

// Handler to receive the actual bound address from the listener thread
impl Handler<SetAddress> for Pump {
    type Result = ();

    fn handle(&mut self, msg: SetAddress, _ctx: &mut Self::Context) -> Self::Result {
        self.address = msg.address;
        info!("Pump saved its address: {}", self.address);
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

        // Assign leader role to the first pump TODO BULLY ALGORITHM
        let mut leader_assigned = self.leader_assigned.lock().unwrap();
        if !*leader_assigned {
            self.is_leader = true;
            *leader_assigned = true;
            info!("This pump became leader; listener will report bound address shortly.");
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
            "Processing payment: Operation {}, Company {}, Card {}, Liters {}, Limit {}, Address {}",
            msg.operation_code,
            msg.company_id,
            msg.card_id,
            msg.liters,
            msg.limit,
            msg.card_address
        );

        self.buffered_expenses.push_back(BufferedExpense {
            company_id: msg.company_id,
            card_id: msg.card_id,
            liters: msg.liters,
            limit: msg.limit,
            card_address: msg.card_address.clone(),
        });
    }
}

impl Handler<Expense> for Pump {
    type Result = ();

    fn handle(&mut self, msg: Expense, _ctx: &mut Self::Context) {
        info!(
            "Station Lider with address {} received Expense: Company {}, Card {}, Total {}, Date {}", self.address,
            msg.company_id, msg.card_id, msg.total, msg.date
        );

        //TODO SEND TO ADMIN REGIONAL
    }
}
