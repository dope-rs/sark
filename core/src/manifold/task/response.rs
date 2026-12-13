use crate::life;

pub enum State {
    Complete(life::Outcome),
    Streaming,
}
