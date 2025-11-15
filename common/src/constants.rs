#![allow(dead_code)]
pub const ADDRESS_COMPANY: &str = "127.0.0.1:8080";
pub const ADDRESS_SERVICE_ESTATION: &str = "127.0.0.2:8081"; // TODO SHOULD BE LIST OF SERVICE STATIONS

pub enum OpCodes {
    RefuelRequest,
    GetLimit,
}
