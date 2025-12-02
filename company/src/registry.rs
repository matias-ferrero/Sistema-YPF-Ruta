use actix::prelude::*;
use common::company_info;
use std::collections::HashMap;

use crate::company::CompanyHandler;
use crate::company::ServiceStationReconnected;
use crate::company::StoreRegionalAdminHandler;
use crate::regional::RegionalAdminHandler;

pub type CompanyId = u32;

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

/// Message for register company
#[derive(Message)]
#[rtype(result = "()")]
pub struct RegisterCompany {
    pub company_id: CompanyId,
    pub addr: Addr<CompanyHandler>,
}

/// Message for obtain CompanyHandler address
#[derive(Message)]
#[rtype(result = "Option<Addr<CompanyHandler>>")]
pub struct GetCompanyAddr {
    pub company_id: CompanyId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct NotifyServiceStationReconnection {
    pub service_station_id: String,
    pub regional_admin_id: String,
    pub regional_admin_handler: Addr<RegionalAdminHandler>,
}

impl Handler<RegisterCompany> for RegistryActor {
    type Result = ();

    fn handle(&mut self, msg: RegisterCompany, _ctx: &mut Self::Context) {
        company_info!("[REGISTRY] Registering company {}", msg.company_id);
        self.companies.insert(msg.company_id, msg.addr);
    }
}

impl Handler<GetCompanyAddr> for RegistryActor {
    type Result = MessageResult<GetCompanyAddr>;

    fn handle(&mut self, msg: GetCompanyAddr, _ctx: &mut Self::Context) -> Self::Result {
        let res = self.companies.get(&msg.company_id).cloned();
        MessageResult(res)
    }
}

impl Handler<NotifyServiceStationReconnection> for RegistryActor {
    type Result = ();

    fn handle(&mut self, msg: NotifyServiceStationReconnection, _ctx: &mut Self::Context) {
        company_info!(
            "[REGISTRY] Notifying all companies about service_station '{}' reconnection via regional_admin '{}'",
            msg.service_station_id,
            msg.regional_admin_id
        );

        for (company_id, company_addr) in self.companies.iter() {
            company_addr.do_send(StoreRegionalAdminHandler {
                regional_admin_id: msg.regional_admin_id.clone(),
                handler: msg.regional_admin_handler.clone(),
            });

            company_addr.do_send(ServiceStationReconnected {
                service_station_id: msg.service_station_id.clone(),
                regional_admin_id: msg.regional_admin_id.clone(),
            });
            company_info!(
                "[REGISTRY] Notified company {} about service_station '{}' reconnection",
                company_id,
                msg.service_station_id
            );
        }
    }
}
