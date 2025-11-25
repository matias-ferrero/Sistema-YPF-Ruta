/*
AdminRegionalHandler

Representa un admin regional. Cuando recibe un pedido de carga:

1) Lee el company_id del empleado.

2) Envía mensaje al RegistryActor:
“Dame el Addr<CompanyHandler> de la empresa X”.

3) Una vez recibido el Addr<CompanyHandler>, le puede enviar un mensaje del estilo:
ProcessFuelRequest { empleado_id, monto, estación_id }.
*/

use crate::persistence::PersistenceActor;
#[allow(unused_imports)]
use crate::registry::{GetCompanyAddr, RegistryActor};
use actix::{Actor, Addr, Context};
use log::info;
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

#[allow(dead_code)]
pub struct RegionalAdminHandler {
    reg_admin_id: String,
    writer: Option<OwnedWriteHalf>,
    reader: Option<OwnedReadHalf>,
    registry: Addr<RegistryActor>,
    persistence: Addr<PersistenceActor>,
}

impl RegionalAdminHandler {
    pub fn new(
        stream: TcpStream,
        _ctx: &mut Context<Self>,
        reg_admin_id: String,
        registry: Addr<RegistryActor>,
        persistence: Addr<PersistenceActor>,
    ) -> Self {
        let (read, write) = stream.into_split();

        info!(
            "[RegionalAdminHandler {}] AdminRegional conectado!",
            reg_admin_id
        );
        RegionalAdminHandler {
            reg_admin_id,
            writer: Some(write),
            reader: Some(read),
            registry,
            persistence,
        }
    }
}

impl Actor for RegionalAdminHandler {
    type Context = Context<Self>;

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        println!(
            "[RegionalAdminHandler {}] Actor desconectado del server.",
            self.reg_admin_id,
        );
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
