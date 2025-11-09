use crate::pump::Pump;
use actix::Addr;
use actix::Message;

pub struct SelectServiceStation;

impl Message for SelectServiceStation {
    type Result = Option<Addr<Pump>>;
}

pub struct NotifyAvailability;

impl Message for NotifyAvailability {
    type Result = ();
}

pub struct Start;

impl Message for Start {
    type Result = ();
}

// Add the ProcessPayment message
pub struct ProcessPayment {
    pub operation_code: u32,
    pub company_id: u32,
    pub card_id: u32,
    pub liters: u32,
    pub limit: u32,
    pub card_address: String,
}

impl Message for ProcessPayment {
    type Result = ();
}
