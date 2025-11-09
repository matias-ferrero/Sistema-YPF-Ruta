use actix::{Actor, Context};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};

pub struct CompanyHandler;

impl Actor for CompanyHandler {
    type Context = actix::Context<Self>;
}

impl CompanyHandler {
    #[allow(dead_code)]
    pub fn start_default() -> actix::Addr<Self> {
        Self.start()
    }
    #[allow(dead_code)]
    pub fn start_listener(address: &str) {
        let listener = TcpListener::bind(address).expect("Failed to bind TCP listener");
        println!("CompanyHandler listening on {}", address);

        for stream in listener.incoming() {
            match stream {
                Ok(mut stream) => {
                    println!("New connection: {}", stream.peer_addr().unwrap());
                    let mut buffer = [0; 512];
                    stream.read(&mut buffer).unwrap();

                    let response = b"5000"; //TODO LOGIC
                    stream.write_all(response).unwrap();
                }
                Err(e) => {
                    eprintln!("Failed to accept connection: {}", e);
                }
            }
        }
    }
}
