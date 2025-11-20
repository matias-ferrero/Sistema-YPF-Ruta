use actix::{Actor, Addr, Context, StreamHandler};
use tokio::io::AsyncBufReadExt;
use tokio::io::{BufReader, split};
use tokio::net::TcpStream;
use tokio_stream::wrappers::LinesStream;

use common::connection::{TcpMessage, TcpSender};
use company::company::CompanyHandler;
use common::message::SendMessageToCompany;
use std::collections::HashMap;

// =========================
// RegionalAdmin Actor Definition
// =========================
pub struct RegionalAdmin {
    pub companys: HashMap<u64, Addr<CompanyHandler>>
}

impl RegionalAdmin {
    pub fn new(stream: TcpStream, ctx: &mut Context<Self>) -> Self {
        /* let (read, write) = split(stream);

        // se crea el actor que escribe por socket
        let tcp_sender = TcpSender::new(write).start();

        // se crea y el stream de lectura (línea por línea)
        let reader = BufReader::new(read);
        let lines_stream = LinesStream::new(reader.lines());

        // esto registra el stream para que `handle()` se llame por cada línea
        RegionalAdmin::add_stream(lines_stream, ctx);

        RegionalAdmin {
            tcp_sender,
        } */

       companys: HashMap::new(),
    }

    pub fn register_handler(&mut self, company_id: u64, handler_addr: Addr<CompanyHandler>) {
        self.companys.insert(company_id, handler_addr);
    }
    
    pub fn get_company(&self, company_id: u64) -> Option<&Addr<CompanyHandler>> {
        self.companys.get(&company_id)
    }
}

impl Actor for RegionalAdmin {
    type Context = Context<Self>;

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        /**
         * TODO: 
         * 
         * Avisar al server del cierre. 
         * 
         * Cerrar sockets.
         * */  
    }
}
