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

    println!("[COMPANY ADMIN] Conectandose a {}", addr);

    let stream = match TcpStream::connect(addr).await {
        Ok(s) => {
            println!("[COMPANY ADMIN] Conectado!");
            s
        }
        Err(e) => {
            eprintln!("[COMPANY ADMIN] Error al conectar: {}", e);
            return;
        }
    };

    // split de stream en reader + writer
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    // se envia solo el regional_id como primera línea
    writer.write_all(company_id.as_bytes()).await.unwrap();
    writer.write_all(b"\n").await.unwrap();
    writer.flush().await.unwrap();

    println!("[COMPANY ADMIN] Enviado company_id inicial: {}", company_id);
    println!("[COMPANY ADMIN] Esperando mensajes del servidor...");

    // luego, se lee indefinidamente cualquier respuesta del server
    let mut line = String::new();

    loop {
        line.clear();

        let bytes = reader.read_line(&mut line).await.unwrap();

        if bytes == 0 {
            println!("[COMPANY ADMIN] El servidor cerró la conexión.");
            break;
        }

        println!("[SERVER me dijo:] => {}", line.trim());
    }
}
