use serde::{Deserialize, Serialize};

/*
 * Msg types used in the TCP Protocol as operation codes.
 */
#[derive(Serialize, Deserialize, Debug)]
pub enum MsgType {
    FuelRequest,
    FuelComplete,
}

impl MsgType {
    #[allow(dead_code)]
    pub fn from_u8(value: u8) -> std::io::Result<Self> {
        match value {
            0 => Ok(MsgType::FuelRequest),
            1 => Ok(MsgType::FuelComplete),
            _ => Err(std::io::Error::other(format!("Invalid MsgType: {}", value))),
        }
    }
}

/*
 * Common request data structure for protocol messages.
 */
#[allow(dead_code)]
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct FuelRequestData {
    pub company_id: u32,
    pub card_id: u32,
    pub liters: u32,
}

/*
----------------------------------------------
              PROTOCOL MESSAGES
----------------------------------------------
*/

/*
 * Messages used in the TCP protocol between GasPump and Card.
 */
#[allow(dead_code)]
#[derive(Serialize, Deserialize)]
pub enum GasPumpYPFMessage {
    FuelRequest {
        request: FuelRequestData,
        card_address: String,
    },
    FuelComplete {
        request: FuelRequestData,
        success: bool,
    },
}
