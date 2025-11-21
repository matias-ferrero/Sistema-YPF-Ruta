/*
AdminRegionalHandler

Representa un admin regional. Cuando recibe un pedido de carga:

1) Lee el company_id del empleado.

2) Envía mensaje al RegistryActor:
“Dame el Addr<CompanyHandler> de la empresa X”.

3) Una vez recibido el Addr<CompanyHandler>, le puede enviar un mensaje del estilo:
ProcessFuelRequest { empleado_id, monto, estación_id }.
*/

#[allow(unused_imports)]
use crate::registry::{GetCompanyAddr, RegistryActor};
use actix::{Actor, Addr, Context, StreamHandler};
#[allow(unused_imports)]
use common::connection::{TcpMessage, TcpSender};
use tokio::io::AsyncBufReadExt;
use tokio::io::{BufReader, split};
use tokio::net::TcpStream;
use tokio_stream::wrappers::LinesStream;

#[allow(dead_code)]
pub struct RegionalAdminHandler {
    reg_admin_id: String,
    tcp_sender: Addr<TcpSender>,
    registry: Addr<RegistryActor>,
}

impl RegionalAdminHandler {
    pub fn new(
        stream: TcpStream,
        ctx: &mut Context<Self>,
        reg: Addr<RegistryActor>,
        reg_admin_id: String,
    ) -> Self {
        let (read, write) = split(stream);
        let tcp_sender = TcpSender::new(write).start();
        let reader = BufReader::new(read);
        let lines_stream = LinesStream::new(reader.lines());

        RegionalAdminHandler::add_stream(lines_stream, ctx);

        println!(
            "[RegionalAdminHandler {}] AdminRegional conectado!",
            reg_admin_id
        );
        RegionalAdminHandler {
            reg_admin_id,
            tcp_sender,
            registry: reg,
        }
    }
}

impl Actor for RegionalAdminHandler {
    type Context = Context<Self>;
}

/// ===============
/// LECTURA del socket
/// ===============
/// Llega cada línea del stream TCP como un String.
impl StreamHandler<Result<String, std::io::Error>> for RegionalAdminHandler {
    fn handle(&mut self, item: Result<String, std::io::Error>, _ctx: &mut Context<Self>) {
        let Ok(_line) = item else {
            println!("[RegAdminHandler] Error leyendo: {:?}", item);
            return;
        };

        /*
        // Ejemplo: GET_LIMIT YPF 12345
        let parts: Vec<_> = line.split_whitespace().collect();
        if parts[0] == "GET_LIMIT" {
            let company = parts[1].to_string();
            let card_id = parts[2].to_string();

            let registry = self.registry.clone();
            let sender = self.tcp_sender.clone();

            actix_rt::spawn(async move {
                if let Some(company_addr) = registry
                    .send(GetCompanyAddr { company_id: company })
                    .await
                    .unwrap()
                {
                // Mandamos mensaje real a la empresa
                    let response = company_addr
                    .send(GetLimit { card_id })
                        .await
                        .unwrap();

                    sender.do_send(TcpMessage(format!("{}\n", response)));
                } else {
                    sender.do_send(TcpMessage("EMPRESA_NO_EXISTE\n".into()));
                }
            });
        }
        */
    }
}
/*
impl Handler<FuelRequest> for RegionalAdminHandler {
    type Result = ResponseFuture<()>;

    fn handle(&mut self, msg: FuelRequest, _ctx: &mut Context<Self>) -> Self::Result {
        let registry = self.registry.clone();
        let employee = msg.employee_id;
        let amount = msg.amount;
        let station = msg.station_id;

        Box::pin(async move {
            if let Some(company_handler) = registry
            .send(GetCompanyAddr { company_id: msg.company_id })
            .await
            .unwrap()
            {
            company_handler
                    .send(ProcessFuelRequest {
                        employee_id: employee,
                        amount,
                        station_id: station,
                    })
                    .await
                    .unwrap();
            } else {
                println!("Empresa {} no está conectada", msg.company_id);
            }
        })
    }
}
*/
