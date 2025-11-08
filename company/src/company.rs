use actix::Actor;

pub struct CompanyHandler;

impl Actor for CompanyHandler {
    type Context = actix::Context<Self>;
}

impl CompanyHandler {
    #[allow(dead_code)]
    pub fn start_default() -> actix::Addr<Self> {
        Self.start()
    }
}
