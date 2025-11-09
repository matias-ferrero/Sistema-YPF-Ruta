use actix::{Actor, System};
use common::constants::ADRESS_TERMINAL;
use messages::ProcessPayment;
use terminal::YPFTerminal;

pub mod messages;
pub mod terminal;

fn main() {
    let system = System::new();

    YPFTerminal::start_listener(ADRESS_TERMINAL);

    // Send a payment request
    // terminal.do_send(ProcessPayment {
    //     operation_code: 123,
    //     company_id: 1,
    //     card_id: 42,
    //     liters: 50,
    //     limit: 100,
    //     card_address: "127.0.0.1".to_string(),
    // });

    system.run().unwrap();
}
