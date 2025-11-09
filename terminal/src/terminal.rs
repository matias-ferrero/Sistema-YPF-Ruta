use crate::messages::{ProcessPayment, TerminalYPFMessage};
use actix::{Actor, Addr, Context, Handler};
use gas_pump::pump::Pump;
use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::TcpListener;

pub struct LoadRequest {
    pub operation_code: u32,
    pub company_id: u32,
    pub card_id: u32,
    pub liters: u32,
    pub limit: u32,
    pub card_address: String,
}

pub struct YPFTerminal {
    pub pumps: VecDeque<Addr<Pump>>,
    pub pending_clients: VecDeque<LoadRequest>,
}

impl YPFTerminal {
    pub fn new() -> Self {
        Self {
            pumps: VecDeque::new(),
            pending_clients: VecDeque::new(),
        }
    }
    pub fn start_listener(address: &str) {
        let listener = TcpListener::bind(address).expect("Failed to bind TCP listener");
        println!("YPFTerminal listening on {}", address);

        for stream in listener.incoming() {
            match stream {
                Ok(mut stream) => {
                    println!("New connection: {}", stream.peer_addr().unwrap());
                    let mut buffer = Vec::new();
                    stream.read_to_end(&mut buffer).unwrap();

                    let message: TerminalYPFMessage =
                        match serde_json::from_str(&String::from_utf8_lossy(&buffer)) {
                            Ok(msg) => msg,
                            Err(e) => {
                                eprintln!("Failed to deserialize JSON message: {}", e);
                                continue;
                            }
                        };

                    match message {
                        TerminalYPFMessage::CargarNafta {
                            codigo_operacion,
                            id_empresa,
                            id_tarjeta,
                            litros,
                            limite,
                        } => {
                            println!(
                                "Received CargarNafta: codigo_operacion={}, id_empresa={}, id_tarjeta={}, litros={}, limite={}",
                                codigo_operacion, id_empresa, id_tarjeta, litros, limite
                            );

                            let response = b"Message received";
                            stream.write_all(response).unwrap();
                        }
                    }
                }
                Err(e) => eprintln!("Failed to accept connection: {}", e),
            }
        }
    }
}

impl Actor for YPFTerminal {
    type Context = Context<Self>;
}

impl Handler<ProcessPayment> for YPFTerminal {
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

        println!("No available pumps. Adding request to the queue.");
        self.pending_clients.push_back(LoadRequest {
            operation_code: msg.operation_code,
            company_id: msg.company_id,
            card_id: msg.card_id,
            liters: msg.liters,
            limit: msg.limit,
            card_address: msg.card_address,
        });
    }
}
