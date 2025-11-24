use common::constants::ADDRESS_COMPANY;

mod company;
use crate::company::CompanyHandler;

fn main() {
    let company_handler = CompanyHandler::new();
    //company_handler.start_listener(ADDRESS_COMPANY);
}
