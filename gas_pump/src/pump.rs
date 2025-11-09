use crate::message::{NotifyAvailability, SelectServiceStation, Start};
use actix::{Actor, Addr, Context, Handler};
use std::collections::VecDeque;

pub struct LoadRequest {
    pub operation_code: u32,
    pub company_id: u32,
    pub card_id: u32,
    pub expense: f64,
    pub date: String,
}

pub struct Expense {
    pub card_id: u32,
    pub company_id: u32,
    pub total: f64,
    pub date: String,
}

pub struct Pump {
    pub pumps: VecDeque<Addr<Pump>>,
    pub request_mailbox: VecDeque<LoadRequest>,
    pub buffered_expenses: VecDeque<Expense>,
    //TODO admin regional
}

impl Pump {
    pub fn new() -> Self {
        Self {
            pumps: VecDeque::new(),
            request_mailbox: VecDeque::new(),
            buffered_expenses: VecDeque::new(),
        }
    }
}

impl Actor for Pump {
    type Context = Context<Self>;
}

impl Handler<SelectServiceStation> for Pump {
    type Result = Option<Addr<Pump>>;

    //TODO
    fn handle(&mut self, _msg: SelectServiceStation, _ctx: &mut Self::Context) -> Self::Result {
        None
    }
}

impl Handler<NotifyAvailability> for Pump {
    type Result = ();

    fn handle(&mut self, _msg: NotifyAvailability, _ctx: &mut Self::Context) {
        println!("Pump is now available.");
    }
}

impl Handler<Start> for Pump {
    type Result = ();

    fn handle(&mut self, _msg: Start, _ctx: &mut Self::Context) {
        println!("Pump actor started.");
    }
}
