#![allow(dead_code)]
pub const ADDRESS_COMPANY: &str = "127.0.0.1:8080";
pub const PUMP_BASE_PORT: u32 = 9000;
pub const ADDRESS_PUMP_BASE: &str = "127.0.0.1:";
pub const PRICEPERLITER: u32 = 1606;
pub const ADDRESS_REGIONAL_ADMIN: &str = "127.0.0.1:";
pub const REGIONAL_ADMIN_PORT: u32 = 30000;

pub const LOCALHOST: &str = "127.0.0.1";
pub const COMPANY_LEADER_PORT: u16 = 60000;
pub const COMPANIES_FINAL_PORT: u16 = 60009;
// let address = format!("{}:{}", LOCALHOST, COMPANY_LEADER_PORT);

pub enum OpCodes {
    RefuelRequest,
    GetLimit,
}

// Default service station address used by Card client. For local testing
// point it to the leader pump (first pump) which binds to 127.0.0.1:PUMP_BASE_PORT
pub const ADDRESS_SERVICE_STATION: &str = "127.0.0.1:9001"; // TODO: list of gas pumps
