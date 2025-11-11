use actix::{Actor, Context};
use common::message::SendMessageToCompany;
use serde_json;
use std::io::{Read, Write};
use std::net::TcpListener;

pub struct CompanyHandler;

impl Actor for CompanyHandler {
    type Context = Context<Self>;
}

impl CompanyHandler {
    #[allow(dead_code)]
    pub fn new() -> Self {
        Self {}
    }

    #[allow(dead_code)]
    pub fn start_listener(&self, address: &str) {
        let listener = TcpListener::bind(address).expect("Could not bind to address");
        println!("CompanyHandler listening on {}", address);
        for stream in listener.incoming() {
            match stream {
                Ok(mut stream) => {
                    println!("New connection: {}", stream.peer_addr().unwrap());
                    let mut buffer = [0; 512];

                    match stream.read(&mut buffer) {
                        Ok(bytes_read) => {
                            let req_str = String::from_utf8_lossy(&buffer[..bytes_read]);
                            match serde_json::from_str::<SendMessageToCompany>(&req_str) {
                                Ok(SendMessageToCompany::GetLimit { op_code: _, card_id }) => {
                                    println!("Received GetLimit for card_id {}", card_id);
                                    // TODO: replace hardcoded limit with real logic
                                    let response = b"5000";
                                    if let Err(e) = stream.write_all(response) {
                                        eprintln!("Failed to write response: {}", e);
                                    }
                                }
                                Ok(_) => {
                                    eprintln!("Received unsupported SendMessageToCompany variant");
                                    let _ = stream.write_all(b"ERROR_UNSUPPORTED_MESSAGE");
                                }
                                Err(e) => {
                                    eprintln!("Failed to parse message: {}\nraw: {}", e, req_str);
                                    let _ = stream.write_all(b"ERROR_PARSE");
                                }
                            }
                        }
                        Err(e) => {
                            eprintln!("Failed to read from stream: {}", e);
                        }
                    }
                }
                Err(e) => {
                    eprintln!("Failed to accept connection: {}", e);
                }
            }
        }
    }
}
