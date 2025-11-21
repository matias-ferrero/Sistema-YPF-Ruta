use actix::{Actor, Addr, AsyncContext, Context, StreamHandler};
use tokio::io::AsyncBufReadExt;
use tokio::io::{BufReader, split};
use tokio::net::TcpStream;
use tokio_stream::wrappers::LinesStream;

use crate::registry::{RegisterCompany, RegistryActor};
use common::connection::{TcpMessage, TcpSender};
use common::message::SendMessageToCompany;
use std::collections::HashMap;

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

// =========================
// CompanyHandler Actor Definition
// =========================
#[allow(dead_code)]
pub struct CompanyHandler {
    company_id: String,
    tcp_sender: Addr<TcpSender>,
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
        let (read, write) = split(stream);

        // se crea el actor que escribe por socket
        let tcp_sender = TcpSender::new(write).start();

        // se crea y el stream de lectura (línea por línea)
        let reader = BufReader::new(read);
        let lines_stream = LinesStream::new(reader.lines());

        // esto registra el stream para que `handle()` se llame por cada línea recibida en el skt
        CompanyHandler::add_stream(lines_stream, ctx);

        // REGISTRO en el Registry
        registry.do_send(RegisterCompany {
            company_id: company_id.clone(),
            addr: ctx.address(),
        });

        println!("[CompanyHandler {}] Empresa conectada!", company_id);
        CompanyHandler {
            company_id,
            tcp_sender,
            registry,
            balance: 0.0,
            cards: HashMap::new(),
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

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        println!(
            "[COMPANY {}] Actor detenido. Balance final: {}. Tarjetas gestionadas: {}.",
            self.company_id,
            self.balance,     // Usando account_balance
            self.cards.len()  // Usando cards
        );
    }
}

/// ===============
/// LECTURA del socket
/// ===============
/// Llega cada línea del stream TCP como un String.
impl StreamHandler<Result<String, std::io::Error>> for CompanyHandler {
    fn handle(&mut self, item: Result<String, std::io::Error>, _ctx: &mut Self::Context) {
        let Ok(line) = item else {
            println!("[CompanyHandler] Error leyendo: {:?}", item);
            return;
        };

        // resto de mensajes = JSON del protocolo (seguro cambie)
        match serde_json::from_str::<SendMessageToCompany>(&line) {
            Ok(SendMessageToCompany::GetLimit {
                op_code: _,
                card_id,
            }) => {
                println!("Received GetLimit for card_id {}", card_id);

                // TODO reemplazar por lógica real
                let limit = "5000\n".to_string();

                // este tcp sender deberia ser hacia la entidad de "abajo",
                // (tarjeta?) que esta pidiendo obtener su limite
                self.tcp_sender.do_send(TcpMessage(limit));
            }

            Err(e) => {
                println!("Failed to parse JSON {:?} | raw={}", e, line);
                self.tcp_sender.do_send(TcpMessage("ERROR_PARSE\n".into()));
            }
        }
    }
}
