use common::constants::ADRESS_COMPANY;
use std::env;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

#[tokio::main]
async fn main() {
    let args: Vec<String> = env::args().collect();

    if args.len() != 2 {
        eprintln!("Uso: regional_admin <regional_id>");
        return;
    }

    let regional_id = &args[1];
    let addr = ADRESS_COMPANY;

    println!("[REG ADMIN] Conectandose a {}", addr);

    let stream = match TcpStream::connect(addr).await {
        Ok(s) => {
            println!("[REG ADMIN] Conectado!");
            s
        }
        Err(e) => {
            eprintln!("[REG ADMIN] Error al conectar: {}", e);
            return;
        }
    };

    // split de stream en reader + writer
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    // se envia solo el regional_id como primera línea
    writer.write_all(regional_id.as_bytes()).await.unwrap();
    writer.write_all(b"\n").await.unwrap();
    writer.flush().await.unwrap();

    println!("[REG ADMIN] Enviado regional_id inicial: {}", regional_id);
    println!("[REG ADMIN] Esperando mensajes del servidor...");

    // luego, se lee indefinidamente cualquier respuesta del server
    let mut line = String::new();

    loop {
        line.clear();

        let bytes = reader.read_line(&mut line).await.unwrap();

        if bytes == 0 {
            println!("[REG ADMIN] El servidor cerró la conexión.");
            break;
        }

        println!("[SERVER response:] => {}", line.trim());
    }
}
