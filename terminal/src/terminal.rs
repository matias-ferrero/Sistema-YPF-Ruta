use actix::Actor;

pub struct TerminalYPF;

impl Actor for TerminalYPF {
    type Context = actix::Context<Self>;
}
