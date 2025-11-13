use crate::message::{NotifyAvailability, ProcessPayment, SelectServiceStation, Start};
use actix::{Actor, Addr, AsyncContext, Context, Handler};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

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
    pub pumps: Arc<Mutex<Vec<Addr<Pump>>>>, // cuidado MUtex
    pub request_mailbox: VecDeque<LoadRequest>,
    pub buffered_expenses: VecDeque<Expense>,
    pub is_leader: bool, // Flag to indicate if this pump is the leader
    pub leader_assigned: Arc<Mutex<bool>>, // Shared flag to track if a leader is assigned

                         //TODO admin regional
}
impl Pump {
    pub fn new(pumps: Arc<Mutex<Vec<Addr<Pump>>>>, leader_assigned: Arc<Mutex<bool>>) -> Self {
        Self {
            pumps,
            request_mailbox: VecDeque::new(),
            buffered_expenses: VecDeque::new(),
            is_leader: false,
            leader_assigned,
        }
    }

    pub fn listen_for_card_connection(&self, ctx: &mut Context<Self>) {
        if self.is_leader {
            println!("Leader pump is listening for card connections...");
            ctx.run_interval(Duration::from_secs(2), |actor, _ctx| {
                println!("Leader pump checking for card connections...");
            });
        }
    }

    pub fn run(&self, ctx: &mut Context<Self>) {
        if self.is_leader {
            println!("Pump is running as leader.");
            self.listen_for_card_connection(ctx);
        } else {
            println!("Pump is running as follower.");
        }
        // Schedule a periodic task every 1 second
        ctx.run_interval(Duration::from_secs(1), |actor, _ctx| {
            println!("Pump is running and checking for messages...");

            // Process requests in the mailbox
            if let Some(request) = actor.request_mailbox.pop_front() {
                println!(
                    "Processing request: Operation {}, Company {}, Card {}, Expense {}, Date {}",
                    request.operation_code,
                    request.company_id,
                    request.card_id,
                    request.expense,
                    request.date
                );
            }

            // Process buffered expenses
            if let Some(expense) = actor.buffered_expenses.pop_front() {
                println!(
                    "Processing buffered expense: Card {}, Company {}, Total {}, Date {}",
                    expense.card_id, expense.company_id, expense.total, expense.date
                );
            }
        });
    }
}

impl Actor for Pump {
    type Context = Context<Self>;
}

impl Handler<SelectServiceStation> for Pump {
    type Result = Option<Addr<Pump>>;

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

    fn handle(&mut self, _msg: Start, ctx: &mut Self::Context) {
        println!("Pump actor started.");

        // Add this pump's address to the shared list
        let addr = ctx.address();
        let mut pumps = self.pumps.lock().unwrap();
        pumps.push(addr);

        // Assign leader role to the first pump
        let mut leader_assigned = self.leader_assigned.lock().unwrap();
        if (!*leader_assigned) {
            self.is_leader = true;
            *leader_assigned = true;
            println!("This pump is the leader.");
        }

        println!(
            "Pump added to the shared list. Total pumps: {}",
            pumps.len()
        );
        self.run(ctx);
    }
}
// Implement the Handler trait for ProcessPayment
impl Handler<ProcessPayment> for Pump {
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

        // Example logic: Add the payment to the buffered expenses
        self.buffered_expenses.push_back(Expense {
            card_id: msg.card_id,
            company_id: msg.company_id,
            total: msg.liters as f64, // Example: Use liters as the total expense
            date: "2025-11-08".to_string(), // Example date, replace with actual logic
        });
    }
}
