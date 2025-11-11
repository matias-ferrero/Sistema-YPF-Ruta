#![allow(dead_code)]
pub const ADRESS_COMPANY: &str = "127.0.0.1:8080";
pub const ADRESS_TERMINAL: &str = "127.0.0.2:8081";

pub enum OpCodes {
    RefuelRequest,
    GetLimit,
}
