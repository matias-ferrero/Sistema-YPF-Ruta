#![allow(dead_code)]
pub const ADRESS_COMPANY: &str = "127.0.0.1:8080";
pub const ADRESS_SERVICE_ESTATION: &str = "127.0.0.2:8081"; // TODO SHOULD BE LIST OF SERVICE STATIONS

pub const LOCALHOST: &str = "127.0.0.1";
pub const COMPANY_LEADER_PORT: u16 = 60000;
pub const COMPANIES_FINAL_PORT: u16 = 60009;
// let address = format!("{}:{}", LOCALHOST, COMPANY_LEADER_PORT);

pub enum OpCodes {
    RefuelRequest,
    GetLimit,
}
