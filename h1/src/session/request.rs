pub trait Request {
    fn has_input(&self) -> bool;
    fn has_work(&self) -> bool;
    fn clear(&mut self);
}
