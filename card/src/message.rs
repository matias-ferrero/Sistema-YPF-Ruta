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

pub struct SendMessageToCompany;

impl Message for SendMessageToCompany {
    type Result = Result<u32, String>; // The result type returned by the handler
}

// Implement the Message trait for TerminalYPFMessage
impl Message for TerminalYPFMessage {
    type Result = ();
}
