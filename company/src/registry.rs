use actix::prelude::*;
use std::collections::HashMap;

use crate::company::CompanyHandler;

/// Un ID de empresa simple (string como ya usás)
pub type CompanyId = String;

pub struct RegistryActor {
    companies: HashMap<CompanyId, Addr<CompanyHandler>>,
}

impl Default for RegistryActor {
    fn default() -> Self {
        Self::new()
    }
}

impl RegistryActor {
    pub fn new() -> Self {
        RegistryActor {
            companies: HashMap::new(),
        }
    }
}

impl Actor for RegistryActor {
    type Context = Context<Self>;
}

/// Mensaje para registrar empresa
#[derive(Message)]
#[rtype(result = "()")]
pub struct RegisterCompany {
    pub company_id: CompanyId,
    pub addr: Addr<CompanyHandler>,
}

/// Mensaje para obtener el handler de empresa
#[derive(Message)]
#[rtype(result = "Option<Addr<CompanyHandler>>")]
pub struct GetCompanyAddr {
    pub company_id: CompanyId,
}

impl Handler<RegisterCompany> for RegistryActor {
    type Result = ();

    fn handle(&mut self, msg: RegisterCompany, _ctx: &mut Self::Context) {
        println!("[REGISTRY] Registrando empresa {}", msg.company_id);
        self.companies.insert(msg.company_id.clone(), msg.addr);
    }
}

/*
Este mensaje es para un AdminRegional q pregunta el Addr de
una CompanyHandler en particular y devuelve:

- Some(addr) si la empresa está conectada.
- None si la empresa está offline (lo que te permite manejar lógica de fallback más adelante).
*/
impl Handler<GetCompanyAddr> for RegistryActor {
    type Result = MessageResult<GetCompanyAddr>;

    fn handle(&mut self, msg: GetCompanyAddr, _ctx: &mut Self::Context) -> Self::Result {
        let res = self.companies.get(&msg.company_id).cloned();
        MessageResult(res)
    }
}
