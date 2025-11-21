use serde::{de::DeserializeOwned, Serialize};
use std::{
    io::{Error, Read, Result, Write},
    net::TcpStream,
};

use crate::message::MsgType;

pub struct TCPProtocol {
    stream: TcpStream,
}

impl TCPProtocol {
    pub fn new(address: &str) -> Result<Self> {
        Ok(Self {
            stream: TcpStream::connect(address)?,
        })
    }

    pub fn send<T: Serialize>(&mut self, msg_type: MsgType, msg: &T) -> Result<()> {
        let serialized = self.serialize(msg)?;
        self.send_message(msg_type, &serialized)
    }

    fn serialize<T: Serialize>(&self, msg: &T) -> Result<String> {
        serde_json::to_string(msg).map_err(|e| Error::other(format!("Serialization error: {}", e)))
    }

    fn send_message(&mut self, msg_type: MsgType, msg: &str) -> Result<()> {
        let op_code = msg_type as u8;
        let msg_len = msg.len() as u32;
        let msg_bytes = msg.as_bytes();

        self.stream.write_all(&[op_code])?;
        self.stream.write_all(&msg_len.to_be_bytes())?;
        self.stream.write_all(msg_bytes)?;

        Ok(())
    }

    pub fn receive_msg_type(&mut self) -> Result<MsgType> {
        let mut op_code_buffer = [0u8; 1];
        self.stream.read_exact(&mut op_code_buffer)?;
        let op_code = op_code_buffer[0];

        let msg_type = MsgType::from_u8(op_code)?;

        Ok(msg_type)
    }

    pub fn receive_msg<T: DeserializeOwned>(&mut self) -> Result<T> {
        let mut len_buffer = [0u8; 4];
        self.stream.read_exact(&mut len_buffer)?;
        let msg_len = u32::from_be_bytes(len_buffer) as usize;
        
        let mut buffer = vec![0u8; msg_len];
        self.stream.read_exact(&mut buffer)?;
        let msg_str = String::from_utf8_lossy(&buffer);

        self.deserialize::<T>(&msg_str)
    }

    fn deserialize<T: DeserializeOwned>(&self, msg_str: &str) -> Result<T> {
        serde_json::from_str(msg_str)
            .map_err(|e| Error::other(format!("Deserialization error: {}", e)))
    }

    pub fn try_clone(&self) -> Result<Self> {
        let stream_clone = self.stream.try_clone()?;
        Ok(Self {
            stream: stream_clone,
        })
    }
}
