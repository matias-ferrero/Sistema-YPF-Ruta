use actix::Message;
use num_derive::{FromPrimitive, ToPrimitive};
use serde::{Deserialize, Serialize};

#[derive(Message, Clone, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct PedirSaldoTotal;

#[derive(Message, Clone, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct CargarSaldo {
    pub monto: u32,
}

#[derive(Message, Clone, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct ChequearLimite {
    pub tarjeta_id: String,
}

#[derive(Message, Clone, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct EstablecerSaldoVehiculo {
    pub tarjeta_id: String,
    pub monto: u32,
}

#[derive(Message, Clone, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct VisualizarGastos {
    pub fecha: String,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, FromPrimitive, ToPrimitive)]
pub enum MsgType {
    // =====================================================
    // OPERACIONES DE ADMIN EMPRESA
    // =====================================================
    PedirSaldoTotal = 10,
    CargarSaldo = 11,
    ChequearLimite = 12,
    EstablecerSaldoVehiculo = 13,
    VisualizarGastos = 14,
}

impl MsgType {
    pub fn from_u8(v: u8) -> Result<Self, std::io::Error> {
        num_traits::FromPrimitive::from_u8(v)
            .ok_or_else(|| std::io::Error::other(format!("Unknown MsgType opcode: {}", v)))
    }
}
