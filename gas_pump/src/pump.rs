use crate::message::{NotifyAvailability, ProcessPayment, SelectServiceStation, Start};
use actix::{Actor, Addr, AsyncContext, Context, Handler};
use common::constants::ADRESS_SERVICE_ESTATION;
use common::message::{FuelRequest, ServiceStationYPFMessage};
use serde::Deserialize;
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

// Temporary struct used to deserialize incoming JSON from the service station
#[derive(Deserialize)]
struct RawExpense {
    company_id: u32,
    card_id: u32,
    liters: u32,
    limit: u32,
}

pub struct Pump {
    pub pumps: Arc<Mutex<Vec<Addr<Pump>>>>, // cuidado MUtex
    pub request_mailbox: VecDeque<LoadRequest>,
    pub buffered_expenses: VecDeque<BufferedExpense>,
    pub is_leader: bool, // Flag to indicate if this pump is the leader
    pub leader_assigned: Arc<Mutex<bool>>, // Shared flag to track if a leader is assigned
    pub service_station_address: Option<String>,
    //TODO admin regional
}
impl Pump {
    pub fn new(pumps: Arc<Mutex<Vec<Addr<Pump>>>>, leader_assigned: Arc<Mutex<bool>>) -> Self {
        Self {
            pumps,
            request_mailbox: VecDeque::new(),
            buffered_expenses: VecDeque::new(),
            is_leader: false,
            leader_assigned,
            service_station_address: None,
        }
    }

    pub fn listen_for_card_connection(&self, ctx: &mut Context<Self>) {
        if self.is_leader {
            // Use configured service station address if present, otherwise fallback to constant
            let addr = self
                .service_station_address
                .as_deref()
                .unwrap_or(ADRESS_SERVICE_ESTATION)
                .to_string();
            // pass the actor address so the listener thread can notify the actor
            let pump_addr = ctx.address();
            self.start_listener(&addr, pump_addr);
        }
    }
    pub fn start_listener(&self, address: &str, pump_addr: Addr<Pump>) {
        let address = address.to_string();
        let pump_addr = pump_addr.clone();

        std::thread::spawn(move || {
            match Self::connect(&address) {
                Ok(listener) => {
                    println!("Leader pump listening on {}", address);

                    for stream in listener.incoming() {
                        match stream {
                            Ok(mut stream) => {
                                let peer_addr = stream
                                    .peer_addr()
                                    .map(|p| p.to_string())
                                    .unwrap_or_else(|_| "unknown".into());

                                println!("New connection from {}", peer_addr);

                                match Self::receive_fuelrequest(&mut stream, &peer_addr) {
                                    Ok(Some((request, addr))) => {
                                        println!(
                                            "Received FuelRequest: card_id={}, liters={} from {}",
                                            request.card_id, request.liters, addr
                                        );

                                        // Build actor message
                                        let msg = ServiceStationYPFMessage::RefuelRequest {
                                            op_code: 0,
                                            request,
                                            card_address: addr.clone(),
                                        };

                                        // Send to pump actor
                                        pump_addr.do_send(msg);

                                        // Inform client
                                        if let Err(e) = Self::send_expense(&mut stream, b"OK") {
                                            eprintln!("Failed to send OK to {}: {}", addr, e);
                                        }
                                    }

                                    Ok(None) => {
                                        // 0 bytes = closed connection
                                        eprintln!("Client {} closed the connection", peer_addr);
                                    }

                                    Err(err_msg) => {
                                        eprintln!("{}", err_msg);
                                        let _ = Self::send_expense(&mut stream, b"ERROR_PARSE");
                                    }
                                }
                            }

                            Err(e) => {
                                eprintln!("Failed to accept connection: {}", e);
                            }
                        }
                    }
                }
                Err(e) => {
                    eprintln!("Could not bind to {}: {}", address, e);
                }
            }
        });
    }

    // connect -> bind a TcpListener to the provided address
    fn connect(address: &str) -> std::io::Result<std::net::TcpListener> {
        std::net::TcpListener::bind(address)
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
                    return Ok(Some((request, peer_addr.to_string())));
                }

                // Otherwise try to parse as the ServiceStationYPFMessage wrapper and extract the inner request
                match serde_json::from_str::<ServiceStationYPFMessage>(&req_str) {
                    Ok(ServiceStationYPFMessage::RefuelRequest {
                        op_code: _op,
                        request,
                        card_address,
                    }) => {
                        return Ok(Some((request, card_address)));
                    }
                    Ok(_) => {
                        return Err(format!(
                            "Received unsupported ServiceStation message: {}",
                            req_str
                        ));
                    }
                    Err(e) => Err(format!("Failed to parse request: {}\nRaw: {}", e, req_str)),
                }
            }

            Ok(_) => Ok(None), // closed connection

            Err(e) => Err(format!("Failed reading from client {}: {}", peer_addr, e)),
        }
    }

    // send expense -> send a response back to the client (e.g., "OK" or error)
    fn send_expense(stream: &mut std::net::TcpStream, resp: &[u8]) -> std::io::Result<()> {
        stream.write_all(resp)
    }

    pub fn run(&self, ctx: &mut Context<Self>) {
        if self.is_leader {
            println!("Pump is running as leader.");
            self.listen_for_card_connection(ctx);
        } else {
            println!("Pump is running as follower.");
        }
        // Schedule a periodic task every 1 second
        ctx.run_interval(Duration::from_secs(1), |actor, _ctx| {
            println!("Pump is running and checking for messages...");

            // Process requests in the mailbox
            if let Some(request) = actor.request_mailbox.pop_front() {
                println!(
                    "Processing request: Operation {}, Company {}, Card {}, Expense {}, Date {}",
                    request.operation_code,
                    request.company_id,
                    request.card_id,
                    request.expense,
                    request.date
                );
            }

            // Process buffered expenses
            if let Some(buffered) = actor.buffered_expenses.pop_front() {
                println!(
                    "Processing buffered expense: Card {}, Company {}, Liters {}, Limit {}, Addr {}",
                    buffered.card_id, buffered.company_id, buffered.liters, buffered.limit, buffered.card_address
                );
            }
        });
    }
}

impl Actor for Pump {
    type Context = Context<Self>;
}

impl Handler<SelectServiceStation> for Pump {
    type Result = Option<Addr<Pump>>;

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
                println!(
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
        println!("Pump is now available.");
    }
}

impl Handler<Start> for Pump {
    type Result = ();

    fn handle(&mut self, _msg: Start, ctx: &mut Self::Context) {
        println!("Pump actor started.");

        // Add this pump's address to the shared list
        let addr = ctx.address();
        let mut pumps = self.pumps.lock().unwrap();
        pumps.push(addr);

        // Assign leader role to the first pump
        let mut leader_assigned = self.leader_assigned.lock().unwrap();
        if !*leader_assigned {
            self.is_leader = true;
            *leader_assigned = true;
            self.service_station_address = Some(ADRESS_SERVICE_ESTATION.to_string());
            println!("This pump is the leader.");
        }

        println!(
            "Pump added to the shared list. Total pumps: {}",
            pumps.len()
        );
        self.run(ctx);
    }
}
// Implement the Handler trait for ProcessPayment
impl Handler<ProcessPayment> for Pump {
    type Result = ();

    fn handle(&mut self, msg: ProcessPayment, _ctx: &mut Self::Context) {
        println!(
            "Processing payment: Operation {}, Company {}, Card {}, Liters {}, Limit {}, Address {}",
            msg.operation_code,
            msg.company_id,
            msg.card_id,
            msg.liters,
            msg.limit,
            msg.card_address
        );

        // Example logic: Add the payment to the buffered expenses (keep card TCP address)
        self.buffered_expenses.push_back(BufferedExpense {
            company_id: msg.company_id,
            card_id: msg.card_id,
            liters: msg.liters,
            limit: msg.limit,
            card_address: msg.card_address.clone(),
        });
    }
}
