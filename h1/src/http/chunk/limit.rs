use crate::http::chunk::Axis;

#[derive(Clone, Copy)]
pub struct Limit {
    pub(super) body_bytes: usize,
    pub(super) framing: Framing,
}

#[derive(Clone, Copy)]
pub(in crate::http) struct Framing {
    pub(super) body_axis: Axis,
    pub(super) wire_bytes: usize,
    pub(super) line_bytes: usize,
    pub(in crate::http) trailer_bytes: usize,
    pub(super) trailer_fields: usize,
}

impl Framing {
    pub(in crate::http) const DEFAULT: Self = Self {
        body_axis: Axis::Body,
        wire_bytes: usize::MAX,
        line_bytes: 1024,
        trailer_bytes: 16 * 1024,
        trailer_fields: 128,
    };
}

impl Limit {
    pub const fn body_bytes(&self) -> usize {
        self.body_bytes
    }

    pub const fn is_bodyless(&self) -> bool {
        matches!(self.framing.body_axis, Axis::ForbiddenContent)
    }

    pub const NO_CONTENT: Self = Self {
        body_bytes: 0,
        framing: Framing {
            body_axis: Axis::ForbiddenContent,
            ..Framing::DEFAULT
        },
    };

    pub const fn with_body(body: usize) -> Self {
        Self {
            body_bytes: body,
            framing: Framing::DEFAULT,
        }
    }

    pub const fn new(
        body: usize,
        wire: usize,
        line: usize,
        trailers: usize,
        fields: usize,
    ) -> Self {
        Self {
            body_bytes: body,
            framing: Framing {
                body_axis: Axis::Body,
                wire_bytes: wire,
                line_bytes: line,
                trailer_bytes: trailers,
                trailer_fields: fields,
            },
        }
    }
}
