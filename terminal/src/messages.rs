use actix::Message;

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
