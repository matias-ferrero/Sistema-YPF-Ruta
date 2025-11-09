use actix::Message;

pub enum TerminalYPFMessage {
    CargarNafta {
        codigo_operacion: u32,
        id_empresa: u32,
        id_tarjeta: u32,
        litros: u32,
        limite: u32,
    },
}
