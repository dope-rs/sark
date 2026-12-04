use super::{
    AUTHORITY, AUTHORITY_PORT, CONTENT_LENGTH, Dibit, EXTENDED_ENABLED, Gate, HOST, Initial,
    METHOD, Method, PATH, PATH_ASTERISK, PROTOCOL, REQUIRE_SCHEME_AUTHORITY, RESPONSE_SHIFT,
    SCHEME, STATUS, block, uri,
};

impl Gate<block::Plan> {
    fn plan_request(&self) -> block::Outcome<block::Plan> {
        if self.word & METHOD == 0 {
            return block::Outcome::Rejected(block::Validation::Malformed);
        }
        let has = |bit| self.word & bit != 0;
        let scheme = self.scheme();
        let method = self.method();
        let source = if has(AUTHORITY) {
            block::Authority::Pseudo
        } else if has(HOST) {
            block::Authority::Host
        } else {
            block::Authority::None
        };
        let allowed = |source| {
            self.word & REQUIRE_SCHEME_AUTHORITY == 0
                || !matches!(scheme, uri::Scheme::Http | uri::Scheme::Https)
                || source != block::Authority::None
        };

        if method == Method::Connect && !has(PROTOCOL) {
            if has(SCHEME) || has(PATH) || !has(AUTHORITY) || !has(AUTHORITY_PORT) {
                return block::Outcome::Rejected(block::Validation::Malformed);
            }
            return block::Outcome::Initial(block::Plan::new(
                block::Form::Connect,
                uri::Scheme::None,
                block::Authority::Target,
                method.response(),
                has(CONTENT_LENGTH).then_some(self.length),
            ));
        }

        if method == Method::Connect {
            if self.word & EXTENDED_ENABLED == 0 || !has(SCHEME) || !has(PATH) || !allowed(source) {
                return block::Outcome::Rejected(block::Validation::Malformed);
            }
            return block::Outcome::Initial(block::Plan::new(
                block::Form::ExtendedConnect,
                scheme,
                source,
                method.response(),
                has(CONTENT_LENGTH).then_some(self.length),
            ));
        }

        if has(PROTOCOL) || !has(SCHEME) || !has(PATH) || !allowed(source) {
            return block::Outcome::Rejected(block::Validation::Malformed);
        }
        let form = if self.word & PATH_ASTERISK == 0 {
            block::Form::Path
        } else {
            block::Form::Asterisk
        };
        block::Outcome::Initial(block::Plan::new(
            form,
            scheme,
            source,
            method.response(),
            has(CONTENT_LENGTH).then_some(self.length),
        ))
    }
}

impl Initial for block::Plan {
    const REQUEST: bool = true;

    fn finish(gate: Gate<Self>) -> block::Outcome<Self> {
        let validation = gate.finish_validation();
        if validation != block::Validation::Valid {
            return block::Outcome::Rejected(validation);
        }
        match gate.kind {
            block::Kind::Initial => gate.plan_request(),
            block::Kind::Trailers => block::Outcome::Other,
            block::Kind::PushPromise => gate.finish_promise(),
        }
    }

    fn connect(&self) -> bool {
        self.form() == block::Form::Connect
    }
}

impl Initial for block::Response {
    const REQUEST: bool = false;

    fn finish(gate: Gate<Self>) -> block::Outcome<Self> {
        let validation = gate.finish_validation();
        if validation != block::Validation::Valid {
            return block::Outcome::Rejected(validation);
        }
        match gate.kind {
            block::Kind::Initial if gate.word & STATUS == 0 => {
                block::Outcome::Rejected(block::Validation::Malformed)
            }
            block::Kind::Initial => match Dibit::read(gate.word, RESPONSE_SHIFT) {
                Dibit::One => block::Outcome::Initial(Self::Informational),
                Dibit::Two => block::Outcome::Initial(Self::Final),
                Dibit::Zero | Dibit::Three => {
                    block::Outcome::Rejected(block::Validation::Malformed)
                }
            },
            block::Kind::Trailers => block::Outcome::Other,
            block::Kind::PushPromise => gate.finish_promise(),
        }
    }

    fn informational(&self) -> bool {
        *self == Self::Informational
    }
}
