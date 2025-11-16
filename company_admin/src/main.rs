use common::constants::ADRESS_COMPANY;
use std::env;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

#[tokio::main]
async fn main() {
    let args: Vec<String> = env::args().collect();

    if args.len() != 2 {
        eprintln!("Uso: company_admin <company_id>");
        return;
    }

    let company_id = &args[1];
    let addr = ADRESS_COMPANY;

    println!("[ADMIN] Conectandose a {}", addr);

    let stream = match TcpStream::connect(addr).await {
        Ok(s) => {
            println!("[ADMIN] Conectado!");
            s
        }
        Err(e) => {
            eprintln!("[ADMIN] Error al conectar: {}", e);
            return;
        }
    };

    // Divido en reader + writer
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    // 1 Enviar solo el company_id como primera línea
    writer.write_all(company_id.as_bytes()).await.unwrap();
    writer.write_all(b"\n").await.unwrap();
    writer.flush().await.unwrap();

    println!("[ADMIN] Enviado company_id inicial: {}", company_id);
    println!("[ADMIN] Esperando mensajes del servidor...");

    // 2 Leer indefinidamente cualquier respuesta del server
    let mut line = String::new();

    loop {
        line.clear();

        let bytes = reader.read_line(&mut line).await.unwrap();

        if bytes == 0 {
            println!("[ADMIN] El servidor cerró la conexión.");
            break;
        }

        println!("[SERVER] => {}", line.trim());
    }
}
