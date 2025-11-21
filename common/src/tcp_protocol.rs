use serde::Serialize;
use std::{
    io::{Error, Read, Result, Write},
    net::TcpStream,
};

pub struct TCPProtocol {
    stream: TcpStream,
}

impl TCPProtocol {
    pub fn new(addr: &str) -> Result<Self> {
        Ok(Self {
            stream: TcpStream::connect(addr)?,
        })
    }

    pub fn send<T: Serialize>(&mut self, msg: &T) -> Result<String> {
        let serialized = self.serialize(msg)?;
        self.send_message(&serialized)
    }

    fn serialize<T: Serialize>(&self, msg: &T) -> Result<String> {
        serde_json::to_string(msg).map_err(|e| Error::other(format!("Serialization error: {}", e)))
    }

    fn send_message(&mut self, message: &str) -> Result<String> {
        self.stream.write_all(message.as_bytes())?;

        let mut buffer = [0; 512];
        let bytes_read = self.stream.read(&mut buffer)?;
        let response = String::from_utf8_lossy(&buffer[..bytes_read]).to_string();

        Ok(response)
    }
}
