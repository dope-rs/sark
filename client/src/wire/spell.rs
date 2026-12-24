use sark::reply;

/// the target and the fields of a request, spelled for its wire
pub trait Spell: Clone {
    fn new(verb: sark::Verb, path: &str) -> Result<Self, crate::Wrong>;
    fn verb(&self) -> sark::Verb;
    /// its body is JSON
    fn json(&mut self);
    fn header<V: reply::Value>(&mut self, name: &str, value: V) -> Result<(), crate::Wrong>;
}

impl crate::Spell for crate::Head {
    fn new(verb: sark::Verb, path: &str) -> Result<Self, crate::Wrong> {
        Self::new(verb, path)
    }

    fn verb(&self) -> sark::Verb {
        self.verb
    }

    fn json(&mut self) {
        use crate::Field;
        const JSON: &Field = &Field::new("content-type", reply::JSON.name);
        self.field(JSON);
    }

    fn header<V: reply::Value>(&mut self, name: &str, value: V) -> Result<(), crate::Wrong> {
        Self::header(self, name, value)
    }
}
