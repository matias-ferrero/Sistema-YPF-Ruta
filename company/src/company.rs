use actix::{
    Actor, ActorContext, ActorFutureExt, Addr, AsyncContext, Context, Handler, Message, WrapFuture,
};
use log::{debug, error, info};
use std::collections::HashMap;
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::task;

use crate::persistence::*;
use crate::registry::{RegisterCompany, RegistryActor};
use common::message::*;
use common::tcp_protocol::TCPProtocol;

#[allow(dead_code)]
pub struct CompanyHandler {
    company_id: String,
    reader: Option<OwnedReadHalf>,
    writer: Option<OwnedWriteHalf>,
    registry: Addr<RegistryActor>,
    persistence: Addr<PersistenceActor>,
    balance: u32,
    cards: HashMap<u32, Card>,
}

impl CompanyHandler {
    pub fn new(
        stream: TcpStream,
        ctx: &mut Context<Self>,
        company_id: String,
        registry: Addr<RegistryActor>,
        persistence: Addr<PersistenceActor>,
    ) -> Self {
        // después de crear la instancia:
        let path = format!("data/{}.json", company_id);
        let mut balance = 0;
        let mut cards: HashMap<u32, Card> = HashMap::new();
        #[allow(clippy::collapsible_if)]
        if let Ok(data) = std::fs::read_to_string(&path) {
            if let Ok(state) = serde_json::from_str::<CompanyStateData>(&data) {
                info!("[CompanyHandler {}] Estado cargado desde JSON.", company_id);
                balance = state.balance;
                cards = state.cards;
            }
        }

        registry.do_send(RegisterCompany {
            company_id: company_id.clone(),
            addr: ctx.address(),
        });

        let (reader, writer) = stream.into_split();
        info!("[CompanyHandler {}] Empresa conectada!", company_id);

        CompanyHandler {
            company_id,
            reader: Some(reader),
            writer: Some(writer),
            registry,
            persistence,
            balance,
            cards,
        }
    }

    fn persist_state(&self) {
        let state = CompanyStateData::from_handler(self.balance, self.cards.clone());
        let serialized = serde_json::to_string_pretty(&state).unwrap();

        self.persistence.do_send(PersistCompanyState {
            company_id: self.company_id.clone(),
            json_state: serialized,
        });
    }

    fn spawn_read_loop(&mut self, ctx: &mut Context<Self>) {
        let mut reader = self.reader.take().expect("reader missing");
        let addr = ctx.address();

        task::spawn(async move {
            loop {
                let msg_type = match TCPProtocol::receive_msg_type_from_reader(&mut reader).await {
                    Ok(t) => t,
                    Err(e) => {
                        error!("read error: {}", e);
                        addr.do_send(Disconnect);
                        break;
                    }
                };

                let payload: serde_json::Value =
                    match TCPProtocol::receive_msg_from_reader(&mut reader).await {
                        Ok(v) => v,
                        Err(e) => {
                            error!("payload error: {}", e);
                            break;
                        }
                    };

                match msg_type {
                    MsgType::AskTotalBalance => {
                        addr.do_send(AskTotalBalance);
                    }

                    MsgType::ChargeBalance => {
                        let amount = payload["amount"].as_u64().unwrap_or(0) as u32;
                        addr.do_send(ChargeBalance { amount });
                    }

                    MsgType::CheckLimit => {
                        let card_id = payload["card_id"].as_str().unwrap_or("").to_string();
                        addr.do_send(CheckLimit { card_id });
                    }

                    MsgType::EstablishCarBalance => {
                        let card_id = payload["card_id"].as_str().unwrap_or("").to_string();
                        let amount = payload["amount"].as_u64().unwrap_or(0) as u32;
                        addr.do_send(EstablishCarBalance { card_id, amount });
                    }

                    MsgType::CheckExpenses => {
                        let date = payload["date"].as_str().unwrap_or("").to_string();
                        addr.do_send(CheckExpenses { date });
                    }

                    _ => {
                        debug!(
                            "[CompanyHandler] Received an unknown MsgType: {:?}",
                            msg_type
                        );
                    }
                }
            }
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
                error!("serialize error: {}", e);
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
                    error!("send error: {}", e);
                }
            });

            ctx.spawn(fut);
        }
    }

    pub fn add_balance(&mut self, amount: u32) -> Result<u32, String> {
        info!(
            "[CompanyHandler {}] Agregando saldo: {}. Saldo previo: {}",
            self.company_id, amount, self.balance
        );
        self.balance += amount;

        self.persist_state();
        Ok(self.balance)
    }

    pub fn get_card_limit(&self, card_id: u32) -> Result<u32, String> {
        match self.cards.get(&card_id) {
            Some(card) => Ok(card.saldo_actual),

            None => {
                let error_msg = format!("Tarjeta ID {} no encontrada.", card_id);
                Err(error_msg)
            }
        }
    }

    pub fn set_card_limit(&mut self, card_id: u32, mut new_limit: u32) -> Result<u32, String> {
        match self.cards.get_mut(&card_id) {
            Some(card) => {
                if new_limit > self.balance {
                    new_limit = self.balance;
                }
                card.saldo_actual = new_limit;

                self.persist_state();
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

        if amount == 0 || amount > self.balance {
            return Err(format!("Monto de la transacción inválido: {}", amount));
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

        self.persist_state();
        Ok(())
    }
}

impl Actor for CompanyHandler {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        info!("[CompanyHandler {}] Actor started.", self.company_id);
        self.spawn_read_loop(ctx);
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        info!(
            "[CompanyHandler {}] Actor stopped. Final Balance: {}. Cards: {}.",
            self.company_id,
            self.balance,
            self.cards.len()
        );
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct Disconnect;

impl Handler<Disconnect> for CompanyHandler {
    type Result = ();

    fn handle(&mut self, _msg: Disconnect, ctx: &mut Self::Context) {
        debug!(
            "[CompanyHandler {}] Cliente desconectado! Cerrando actor...",
            self.company_id
        );
        ctx.stop();
    }
}

impl Handler<AskTotalBalance> for CompanyHandler {
    type Result = ();

    fn handle(&mut self, _msg: AskTotalBalance, ctx: &mut Self::Context) {
        let payload = serde_json::json!({
            "saldo_total": self.balance
        });

        self.send_msg(ctx, MsgType::AskTotalBalance, &payload);
    }
}

impl Handler<ChargeBalance> for CompanyHandler {
    type Result = ();

    fn handle(&mut self, msg: ChargeBalance, ctx: &mut Self::Context) {
        let amount = msg.amount;
        let new_balance = match self.add_balance(amount) {
            Ok(new) => new,
            Err(e) => {
                error!(
                    "[CompanyHandler {}] Error en add_balance: {}",
                    self.company_id, e
                );
                self.balance
            }
        };
        let payload = serde_json::json!({
            "nuevo_saldo": new_balance
        });
        self.send_msg(ctx, MsgType::ChargeBalance, &payload);
    }
}

impl Handler<CheckLimit> for CompanyHandler {
    type Result = ();

    fn handle(&mut self, msg: CheckLimit, ctx: &mut Self::Context) {
        let id = msg.card_id.parse::<u32>().unwrap_or(0);
        let res = self.get_card_limit(id);

        let payload = match res {
            Ok(limit) => serde_json::json!({
                "card_id": id,
                "limite": limit
            }),
            Err(err_msg) => serde_json::json!({
                "error": err_msg
            }),
        };

        self.send_msg(ctx, MsgType::CheckLimit, &payload);
    }
}

impl Handler<EstablishCarBalance> for CompanyHandler {
    type Result = ();

    fn handle(&mut self, msg: EstablishCarBalance, ctx: &mut Self::Context) {
        let id = msg.card_id.parse::<u32>().unwrap_or(0);
        let res = self.set_card_limit(id, msg.amount);

        let payload = match res {
            Ok(new_limit) => serde_json::json!({
                "tarjeta_id": id,
                "nuevo_saldo": new_limit
            }),
            Err(err_msg) => serde_json::json!({
                "error": err_msg
            }),
        };

        self.send_msg(ctx, MsgType::EstablishCarBalance, &payload);
    }
}

impl Handler<CheckExpenses> for CompanyHandler {
    type Result = ();

    fn handle(&mut self, msg: CheckExpenses, ctx: &mut Self::Context) {
        let date = msg.date;

        let gastos_filtrados: Vec<_> = self
            .get_all_expenses()
            .into_iter()
            .filter(|g| g.timestamp.contains(&date))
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
            "date": date,
            "gastos": gastos_filtrados,
        });

        self.send_msg(ctx, MsgType::CheckExpenses, &payload);
    }
}
