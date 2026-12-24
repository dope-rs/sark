use crate::{head, http, reply};
use std::time;

pub struct Cookie<'a> {
    name: &'a str,
    ticket: Option<http::Ticket>,
    age: u64,
}

impl Cookie<'_> {
    pub const fn session(name: head::Name, ticket: http::Ticket, age: time::Duration) -> Self {
        Self {
            name: name.as_str(),
            ticket: Some(ticket),
            age: age.as_secs(),
        }
    }

    pub const fn end(name: head::Name) -> Self {
        Self {
            name: name.as_str(),
            ticket: None,
            age: 0,
        }
    }
}

impl reply::Value for Cookie<'_> {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        out.run((self.name, "="));
        self.ticket.write(out);
        out.run("; Path=/; Max-Age=");
        self.age.write(out);
        out.run("; HttpOnly; Secure; SameSite=Lax");
    }
}

impl reply::Headers for Cookie<'_> {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        let field = const {
            use crate::reply::Field;
            &Field::new(head::Name::answer("set-cookie"))
        };
        lines.field(field, self);
    }
}

impl reply::Response for Cookie<'_> {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        use crate::Status;
        out.status(Status::NO_CONTENT).with(self).blank()
    }
}
