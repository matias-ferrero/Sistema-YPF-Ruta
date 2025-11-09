use crate::messages::ProcessPayment;
use actix::{Actor, Addr, Context, Handler};
use gas_pump::pump::Pump;
use std::collections::VecDeque;

pub struct LoadRequest {
    pub operation_code: u32,
    pub company_id: u32,
    pub card_id: u32,
    pub liters: u32,
    pub limit: u32,
    pub card_address: String,
}

pub struct YPFTerminal {
    pub pumps: VecDeque<Addr<Pump>>,
    pub pending_clients: VecDeque<LoadRequest>,
}

impl YPFTerminal {
    pub fn new() -> Self {
        Self {
            pumps: VecDeque::new(),
            pending_clients: VecDeque::new(),
        }
    }
}

impl Actor for YPFTerminal {
    type Context = Context<Self>;
}

impl Handler<ProcessPayment> for YPFTerminal {
    type Result = ();

    fn handle(&mut self, msg: ProcessPayment, _ctx: &mut Self::Context) {
        println!(
            "Processing payment: Operation {}, Company {}, Card {}, Liters {}, Limit {}, Address {}",
            msg.operation_code,
            msg.company_id,
            msg.card_id,
            msg.liters,
            msg.limit,
            msg.card_address
        );

        println!("No available pumps. Adding request to the queue.");
        self.pending_clients.push_back(LoadRequest {
            operation_code: msg.operation_code,
            company_id: msg.company_id,
            card_id: msg.card_id,
            liters: msg.liters,
            limit: msg.limit,
            card_address: msg.card_address,
        });
    }
}
