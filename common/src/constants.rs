#![allow(dead_code)]
pub const ADDRESS_COMPANY: &str = "127.0.0.1:8080";
pub const PUMP_BASE_PORT: u32 = 9000;
pub const ADDRESS_PUMP_BASE: &str = "127.0.0.1:";
pub const PRICEPERLITER: f64 = 1606.0;

pub enum OpCodes {
    RefuelRequest,
    GetLimit,
}
