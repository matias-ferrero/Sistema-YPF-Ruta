use serde::{Serialize, de::DeserializeOwned};
use std::io::{Error, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::messages_company_admin::MsgType;

/*
 * TCP Protocol implementation for sending and receiving messages.
 *      - Messages are serialized as JSON strings.
 *      - Each message is prefixed with a 1-byte operation code (MsgType)
 *        followed by a 4-byte big-endian length of the message payload.
 */
pub struct TCPProtocol {
    stream: TcpStream,
}

impl TCPProtocol {
    pub async fn new(address: &str) -> Result<Self> {
        Ok(Self {
            stream: TcpStream::connect(address).await?,
        })
    }

    pub fn into_split(self) -> (OwnedReadHalf, OwnedWriteHalf) {
        self.stream.into_split()
    }

    fn serialize<T: Serialize>(msg: &T) -> Result<String> {
        serde_json::to_string(msg).map_err(|e| Error::other(format!("Serialization error: {}", e)))
    }

    fn deserialize<T: DeserializeOwned>(msg_str: &str) -> Result<T> {
        serde_json::from_str(msg_str)
            .map_err(|e| Error::other(format!("Deserialization error: {}", e)))
    }

    pub async fn send_with_writer<T: Serialize>(
        writer: &mut OwnedWriteHalf,
        msg_type: MsgType,
        msg: &T,
    ) -> Result<()> {
        let serialized = Self::serialize(msg)?;
        let op_code = msg_type as u8;
        let msg_len = serialized.len() as u32;
        let msg_bytes = serialized.as_bytes();

        println!("\n--- TCP SEND ---");
        println!("→ Enviando mensaje:");
        println!("  op_code       = {:?}", msg_type);
        println!("  msg_len       = {}", msg_len);
        println!("  msg (json)    = {}", serialized);

        // OPCODE
        println!("  -> write_all(op_code)");
        match writer.write_all(&[op_code]).await {
            Ok(_) => println!("     OK opcode"),
            Err(e) => println!("     ERROR opcode: {}", e),
        }

        // LENGTH
        println!("  -> write_all(len)");
        match writer.write_all(&msg_len.to_be_bytes()).await {
            Ok(_) => println!("     OK len"),
            Err(e) => println!("     ERROR len: {}", e),
        }

        // PAYLOAD
        println!("  -> write_all(payload)");
        match writer.write_all(msg_bytes).await {
            Ok(_) => println!("     OK payload"),
            Err(e) => println!("     ERROR payload: {}", e),
        }

        println!("--- END SEND ---\n");

        Ok(())
    }

    pub async fn receive_msg_type_from_reader(reader: &mut OwnedReadHalf) -> Result<MsgType> {
        println!("\n--- TCP RECV TYPE ---");
        println!("← Esperando op_code (1 byte)...");

        let mut op_code_buffer = [0u8; 1];

        match reader.read_exact(&mut op_code_buffer).await {
            Ok(_) => println!("  OK leí op_code = {}", op_code_buffer[0]),
            Err(e) => {
                println!("  ERROR leyendo op_code: {}", e);
                return Err(e);
            }
        }

        let msg_type = MsgType::from_u8(op_code_buffer[0]);
        println!("  MsgType parseado = {:?}\n", msg_type);

        msg_type
    }

    pub async fn receive_msg_from_reader<T: DeserializeOwned>(
        reader: &mut OwnedReadHalf,
    ) -> Result<T> {
        println!("--- TCP RECV PAYLOAD ---");

        // LENGTH
        let mut len_buffer = [0u8; 4];
        println!("← Esperando tamaño (4 bytes)...");

        match reader.read_exact(&mut len_buffer).await {
            Ok(_) => println!("  OK length raw bytes = {:?}", len_buffer),
            Err(e) => {
                println!("  ERROR leyendo length: {}", e);
                return Err(e);
            }
        }

        let msg_len = u32::from_be_bytes(len_buffer) as usize;
        println!("  Longitud = {} bytes", msg_len);

        // PAYLOAD
        println!("← Esperando payload...");
        let mut buffer = vec![0u8; msg_len];

        match reader.read_exact(&mut buffer).await {
            Ok(_) => println!("  OK payload leído ({} bytes)", buffer.len()),
            Err(e) => {
                println!("  ERROR leyendo payload: {}", e);
                return Err(e);
            }
        }

        let msg_str = String::from_utf8_lossy(&buffer);
        println!("  Payload JSON = {}", msg_str);

        println!("--- END RECV ---\n");

        Self::deserialize::<T>(&msg_str)
    }
}
