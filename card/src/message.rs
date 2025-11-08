use actix::Message;

#[derive(Debug)]
// Message to CompanyHandler
pub enum CompanyHandlerMessage {
    IniciarOperacion,
}

// Message to TerminalYPF
pub enum TerminalYPFMessage {
    CargarNafta {
        codigo_operacion: u32,
        id_empresa: u32,
        id_tarjeta: u32,
        litros: u32,
        limite: u32,
    },
}

// Implement the Message trait for CompanyHandlerMessage
impl Message for CompanyHandlerMessage {
    type Result = ();
}

// Implement the Message trait for TerminalYPFMessage
impl Message for TerminalYPFMessage {
    type Result = ();
}

pub struct ChangeLimitMessage {
    pub new_limit: u32,
}

impl actix::Message for ChangeLimitMessage {
    type Result = ();
}
