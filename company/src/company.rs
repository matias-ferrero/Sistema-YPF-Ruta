use actix::{Actor, ActorFutureExt, Addr, AsyncContext, Context, Handler, WrapFuture};
use std::collections::HashMap;
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::task;

use crate::registry::{RegisterCompany, RegistryActor};
use common::messages_company_admin::MsgType;
use common::messages_company_admin::*;
use common::tcp_protocol::TCPProtocol;

#[derive(Debug, Clone)]
pub struct Gasto {
    pub descripcion: String,
    pub card_id: u32,
    pub monto: f64,
    pub timestamp: String, // O usar chrono::DateTime
}

// ----------------------------------------------------
// 2. Struct para representar una Tarjeta (Card)
// ----------------------------------------------------
// (Este será el valor del HashMap)
#[derive(Debug)]
pub struct Card {
    pub saldo_actual: f64,            // El saldo disponible de la tarjeta
    pub gastos_recientes: Vec<Gasto>, // Lista de gastos asociados a esta tarjeta
}

#[allow(dead_code)]
pub struct CompanyHandler {
    company_id: String,
    reader: Option<OwnedReadHalf>,
    writer: Option<OwnedWriteHalf>,
    registry: Addr<RegistryActor>,
    balance: f64,
    cards: HashMap<u32, Card>,
}

impl CompanyHandler {
    pub fn new(
        stream: TcpStream,
        ctx: &mut Context<Self>,
        registry: Addr<RegistryActor>,
        company_id: String,
    ) -> Self {
        let (reader, writer) = stream.into_split();

        registry.do_send(RegisterCompany {
            company_id: company_id.clone(),
            addr: ctx.address(),
        });

        println!("[CompanyHandler {}] Empresa conectada!", company_id);

        CompanyHandler {
            company_id,
            reader: Some(reader),
            writer: Some(writer),
            registry,
            balance: 0.0,
            cards: HashMap::new(),
        }
    }

    fn spawn_read_loop(&mut self, ctx: &mut Context<Self>) {
        let mut reader = self.reader.take().expect("reader missing");
        let addr = ctx.address();

        task::spawn(async move {
            loop {
                let msg_type = match TCPProtocol::receive_msg_type_from_reader(&mut reader).await {
                    Ok(t) => t,
                    Err(e) => {
                        println!("read error: {}", e);
                        break;
                    }
                };

                let payload: serde_json::Value =
                    match TCPProtocol::receive_msg_from_reader(&mut reader).await {
                        Ok(v) => v,
                        Err(e) => {
                            println!("payload error: {}", e);
                            break;
                        }
                    };

                match msg_type {
                    MsgType::PedirSaldoTotal => {
                        addr.do_send(PedirSaldoTotal);
                    }

                    MsgType::CargarSaldo => {
                        let monto = payload["monto"].as_u64().unwrap_or(0) as u32;
                        addr.do_send(CargarSaldo { monto });
                    }

                    MsgType::ChequearLimite => {
                        let tarjeta_id = payload["tarjeta_id"].as_str().unwrap_or("").to_string();
                        addr.do_send(ChequearLimite { tarjeta_id });
                    }

                    MsgType::EstablecerSaldoVehiculo => {
                        let tarjeta_id = payload["tarjeta_id"].as_str().unwrap_or("").to_string();
                        let monto = payload["monto"].as_u64().unwrap_or(0) as u32;
                        addr.do_send(EstablecerSaldoVehiculo { tarjeta_id, monto });
                    }

                    MsgType::VisualizarGastos => {
                        let fecha = payload["fecha"].as_str().unwrap_or("").to_string();
                        addr.do_send(VisualizarGastos { fecha });
                    }
                }
            }

            println!("[CompanyHandler] conexión cerrada");
        });
    }

    pub fn send_msg<T: serde::Serialize>(
        &mut self,
        ctx: &mut Context<Self>,
        msg_type: MsgType,
        payload: &T,
    ) {
        let serialized = match serde_json::to_string(payload) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("serialize error: {}", e);
                return;
            }
        };

        if let Some(mut writer) = self.writer.take() {
            let fut = async move {
                let res = TCPProtocol::send_with_writer(&mut writer, msg_type, &serialized).await;
                (writer, res)
            }
            .into_actor(self)
            .map(|(writer, res), actor, _ctx| {
                actor.writer = Some(writer);
                if let Err(e) = res {
                    eprintln!("send error: {}", e);
                }
            });

            ctx.spawn(fut);
        }
    }

    pub fn add_balance(&mut self, amount: f64) -> Result<f64, String> {
        if amount.is_nan() || amount < 0.0 {
            return Err(format!(
                "Monto de recarga inválido o no positivo: {}",
                amount
            ));
        }

        self.balance += amount;

        Ok(self.balance)
    }

    pub fn get_card_limit(&self, card_id: u32) -> Result<f64, String> {
        match self.cards.get(&card_id) {
            Some(card) => Ok(card.saldo_actual),

            None => {
                let error_msg = format!("Tarjeta ID {} no encontrada.", card_id);
                Err(error_msg)
            }
        }
    }

    pub fn set_card_limit(&mut self, card_id: u32, mut new_limit: f64) -> Result<f64, String> {
        if new_limit.is_nan() || new_limit < 0.0 {
            return Err(format!(
                "El nuevo saldo ({}) no es válido o es negativo.",
                new_limit
            ));
        }

        match self.cards.get_mut(&card_id) {
            Some(card) => {
                if new_limit > self.balance {
                    new_limit = self.balance;
                }
                card.saldo_actual = new_limit;

                Ok(new_limit)
            }

            None => {
                let error_msg = format!(
                    "Tarjeta ID {} no encontrada. No se pudo actualizar el saldo.",
                    card_id
                );
                Err(error_msg)
            }
        }
    }

    pub fn get_all_expenses(&self) -> Vec<Gasto> {
        let mut consolidated_expenses: Vec<Gasto> = Vec::new();

        // 1. Iterar sobre todas las tarjetas
        for card in self.cards.values() {
            // 2. Crear un iterador que clona cada Gasto
            // .iter() -> &Gasto
            // .cloned() -> Gasto (mueve una copia)
            let cloned_expenses = card.gastos_recientes.iter().cloned();

            // 3. Concatenar: Añadir todos los elementos del iterador al vector
            // Esto es generalmente más eficiente que hacer push() repetidamente.
            consolidated_expenses.extend(cloned_expenses);
        }
        consolidated_expenses
    }

    pub fn process_transaction(&mut self, new_gasto: Gasto) -> Result<(), String> {
        let amount = new_gasto.monto;

        if amount.is_nan() || amount <= 0.0 || amount > self.balance {
            return Err(format!(
                "Monto de la transacción inválido o no positivo: {}",
                amount
            ));
        }

        let card = match self.cards.get_mut(&new_gasto.card_id) {
            Some(card) => card,
            None => {
                return Err(format!(
                    "Tarjeta ID {} no encontrada para procesar el gasto.",
                    new_gasto.card_id
                ));
            }
        };

        if card.saldo_actual < amount {
            return Err(format!(
                "Limite superado! No podes gastar mas de {}.",
                card.saldo_actual
            ));
        }

        card.saldo_actual -= amount;
        self.balance -= amount;
        card.gastos_recientes.push(new_gasto);

        Ok(())
    }
}

impl Actor for CompanyHandler {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[COMPANY {}] Actor started.", self.company_id);
        self.spawn_read_loop(ctx);
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        println!(
            "[COMPANY {}] Actor detenido. Balance final: {}. Tarjetas: {}.",
            self.company_id,
            self.balance,
            self.cards.len()
        );
    }
}

impl Handler<PedirSaldoTotal> for CompanyHandler {
    type Result = ();

    fn handle(&mut self, _msg: PedirSaldoTotal, ctx: &mut Self::Context) {
        let payload = serde_json::json!({
            "saldo_total": self.balance
        });

        self.send_msg(ctx, MsgType::PedirSaldoTotal, &payload);
    }
}

impl Handler<CargarSaldo> for CompanyHandler {
    type Result = ();

    fn handle(&mut self, msg: CargarSaldo, ctx: &mut Self::Context) {
        self.balance += msg.monto as f64;

        let payload = serde_json::json!({
            "nuevo_saldo": self.balance
        });

        self.send_msg(ctx, MsgType::CargarSaldo, &payload);
    }
}

impl Handler<ChequearLimite> for CompanyHandler {
    type Result = ();

    fn handle(&mut self, msg: ChequearLimite, ctx: &mut Self::Context) {
        let id = msg.tarjeta_id.parse::<u32>().unwrap_or(0);

        let payload = match self.cards.get(&id) {
            Some(card) => serde_json::json!({
                "tarjeta_id": id,
                "limite": card.saldo_actual
            }),
            None => serde_json::json!({
                "error": format!("Tarjeta {} no encontrada", id)
            }),
        };

        self.send_msg(ctx, MsgType::ChequearLimite, &payload);
    }
}

impl Handler<EstablecerSaldoVehiculo> for CompanyHandler {
    type Result = ();

    fn handle(&mut self, msg: EstablecerSaldoVehiculo, ctx: &mut Self::Context) {
        let id = msg.tarjeta_id.parse::<u32>().unwrap_or(0);

        let payload = if let Some(card) = self.cards.get_mut(&id) {
            card.saldo_actual = msg.monto as f64;
            serde_json::json!({
                "tarjeta_id": id,
                "nuevo_saldo": card.saldo_actual
            })
        } else {
            serde_json::json!({
                "error": format!("Tarjeta {} no encontrada", id)
            })
        };

        self.send_msg(ctx, MsgType::EstablecerSaldoVehiculo, &payload);
    }
}

impl Handler<VisualizarGastos> for CompanyHandler {
    type Result = ();

    fn handle(&mut self, msg: VisualizarGastos, ctx: &mut Self::Context) {
        let fecha = msg.fecha;

        let gastos: Vec<_> = self
            .cards
            .values()
            .flat_map(|c| c.gastos_recientes.iter())
            .filter(|g| g.timestamp.contains(&fecha))
            .map(|g| {
                serde_json::json!({
                    "card_id": g.card_id,
                    "descripcion": g.descripcion,
                    "monto": g.monto,
                    "timestamp": g.timestamp
                })
            })
            .collect();

        let payload = serde_json::json!({
            "fecha": fecha,
            "gastos": gastos,
        });

        self.send_msg(ctx, MsgType::VisualizarGastos, &payload);
    }
}
