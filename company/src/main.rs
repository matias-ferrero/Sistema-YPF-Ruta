use crate::company::CompanyHandler;
use common::constants::ADRESS_COMPANY;

mod company;
fn main() {
    println!("Hello, world!");
    let address = ADRESS_COMPANY;
    CompanyHandler::start_listener(address);
}
