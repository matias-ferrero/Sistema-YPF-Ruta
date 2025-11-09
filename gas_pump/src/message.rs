use crate::pump::Pump;
use actix::Addr;
use actix::Message;

pub struct SelectServiceStation;

impl Message for SelectServiceStation {
    type Result = Option<Addr<Pump>>; // Return Option to handle no available pumps
}

pub struct NotifyAvailability;

impl Message for NotifyAvailability {
    type Result = ();
}

pub struct Start;

impl Message for Start {
    type Result = ();
}
