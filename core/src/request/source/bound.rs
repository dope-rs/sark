use std::ops;

use crate::{
    http::field::metadata::{
        block, packed,
        section::{
            self, rules,
            state::decode::Head,
            storage::{Block, Bytes},
        },
    },
    request::{Error, Form, Source, Target, span::Span},
};

#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Layout {
    target: Target,
    authority: Option<Span>,
    route: Option<Span>,
}

impl Layout {
    /// The single checked construction path for a retained layout: the target
    /// span is packed for `form` and the companion spans are proved to sit
    /// inside that target before they are stored.
    pub fn try_new(
        form: Form,
        target: Span,
        peer: Option<Span>,
        route: Option<Span>,
    ) -> Result<Self, Error> {
        let layout = Self::new(Target::from_span(form, target)?, peer, route);
        if layout.is_shaped() {
            Ok(layout)
        } else {
            Err(Error::InvalidRange)
        }
    }

    /// Stores pre-packed parts without re-checking the shape they must share.
    ///
    /// Binding must prove the shape, ranges and bytes for the exact owner,
    /// either with [`Self::is_valid`] or by preserving parser admission.
    pub const fn new(target: Target, peer: Option<Span>, route: Option<Span>) -> Self {
        Self {
            target,
            authority: peer,
            route,
        }
    }

    fn from_kept(
        owner: &[u8],
        path: Option<ops::Range<usize>>,
        path_len: Option<usize>,
        pseudo: Option<ops::Range<usize>>,
        host: Option<ops::Range<usize>>,
        plan: block::Plan,
    ) -> Result<Self, Error> {
        let path = checked_span(path)?;
        let pseudo = checked_span(pseudo)?;
        let host = checked_span(host)?;
        if path.is_some_and(|span| span.end() > owner.len())
            || pseudo.is_some_and(|span| span.end() > owner.len())
            || host.is_some_and(|span| span.end() > owner.len())
        {
            return Err(Error::InvalidRange);
        }
        let layout = Self::from_spans(path, path_len, pseudo, host, plan)?;
        if layout.target_in(owner).is_some() {
            Ok(layout)
        } else {
            Err(Error::InvalidRange)
        }
    }

    fn from_spans(
        path: Option<Span>,
        path_len: Option<usize>,
        pseudo: Option<Span>,
        host: Option<Span>,
        plan: block::Plan,
    ) -> Result<Self, Error> {
        let selected = match plan.authority() {
            block::Authority::None => None,
            block::Authority::Pseudo | block::Authority::Target => pseudo,
            block::Authority::Host => host,
        };
        let (target, peer, route) = match plan.form() {
            block::Form::Path | block::Form::ExtendedConnect => {
                let target = path.ok_or(Error::InvalidRange)?;
                let len = path_len.ok_or(Error::InvalidRange)?;
                let route = Span::checked(target.start(), len).map_err(Error::Span)?;
                (target, selected, Some(route))
            }
            block::Form::Asterisk => (path.ok_or(Error::InvalidRange)?, selected, None),
            block::Form::Connect => (selected.ok_or(Error::MissingAuthority)?, None, None),
        };
        let form = match plan.form() {
            block::Form::Path => Form::Path,
            block::Form::Asterisk => Form::Asterisk,
            block::Form::Connect => Form::Authority,
            block::Form::ExtendedConnect => Form::Extended,
        };
        let target = Target::from_span(form, target)?;
        Ok(Self::new(target, peer, route))
    }

    pub const fn target(self) -> Target {
        self.target
    }

    pub const fn authority(self) -> Option<Span> {
        if matches!(self.target.form(), Form::Authority) {
            Some(Span::from_target(self.target))
        } else {
            self.authority
        }
    }

    pub const fn route(self) -> Option<Span> {
        self.route
    }

    pub fn route_path(self, owner: &[u8]) -> Option<&[u8]> {
        match self.target.form() {
            Form::Root => Some(b"/"),
            Form::Asterisk | Form::Authority => Some(b"*"),
            Form::Path | Form::Extended => self.route?.get(owner),
        }
    }

    pub const fn require(self) -> Result<Self, Error> {
        if matches!(self.target.form(), Form::Authority) || self.authority.is_some() {
            Ok(self)
        } else {
            Err(Error::MissingAuthority)
        }
    }

    /// The owner-independent structure every retained layout shares.
    const fn is_shaped(self) -> bool {
        match self.target.form() {
            Form::Path | Form::Extended => match self.route {
                Some(route) => {
                    route.start() >= self.target.start() && route.end() <= self.target.end()
                }
                None => false,
            },
            Form::Root => match self.route {
                Some(route) => {
                    route.is_empty()
                        && route.start() >= self.target.start()
                        && route.start() <= self.target.end()
                }
                None => false,
            },
            Form::Asterisk | Form::Authority => self.route.is_none(),
        }
    }

    pub fn is_valid(self, owner: &[u8]) -> bool {
        self.authority.is_none_or(|span| span.end() <= owner.len())
            && self.target_in(owner).is_some_and(Target::is_valid)
    }

    pub fn target_in(self, owner: &[u8]) -> Option<&[u8]> {
        if !self.is_shaped() {
            return None;
        }
        let target = self.target.get(owner)?;
        let shaped = match self.target.form() {
            Form::Path | Form::Extended => self.route.is_some_and(|route| {
                route.end() == self.target.end() || owner.get(route.end()) == Some(&b'?')
            }),
            Form::Root => self.route.is_some_and(|route| {
                route.start() == self.target.end() || owner.get(route.start()) == Some(&b'?')
            }),
            Form::Asterisk => target == b"*",
            Form::Authority => true,
        };
        shaped.then_some(target)
    }
}

fn checked_span(range: Option<ops::Range<usize>>) -> Result<Option<Span>, Error> {
    range.map(Span::from_range).transpose().map_err(Error::Span)
}

const _: () = assert!(core::mem::size_of::<Layout>() == 24);

/// A layout validated against the immutable owner carried with it.
pub struct Bound<O> {
    owner: O,
    layout: Layout,
}

impl<O> Bound<O> {
    pub fn into_parts(self) -> (O, Layout) {
        (self.owner, self.layout)
    }
}

impl<O: Source> Bound<O> {
    pub fn try_bind(owner: O, layout: Layout) -> Result<Self, Error> {
        if !layout.is_valid(owner.as_ref()) {
            return Err(Error::InvalidRange);
        }
        Ok(Self { owner, layout })
    }
}

impl Bound<Bytes> {
    pub fn try_kept<P: section::Policy, S>(
        head: Head<P, block::Plan, S>,
        path: Option<ops::Range<usize>>,
        path_len: usize,
        pseudo: Option<ops::Range<usize>>,
        host: Option<ops::Range<usize>>,
    ) -> Result<Self, Error> {
        let (fields, _, plan) = head.into_parts();
        let owner = fields.into_bytes();
        let layout = Layout::from_kept(owner.as_ref(), path, Some(path_len), pseudo, host, plan)?;
        Ok(Self { owner, layout })
    }
}

impl TryFrom<Head<rules::RetainRaw>> for Bound<packed::Decoded> {
    type Error = Error;

    fn try_from(head: Head<rules::RetainRaw>) -> Result<Self, Error> {
        let (owner, _, plan) = head.into_parts();
        let (mut path, mut path_len, mut pseudo, mut host) = (None, None, None, None);
        for (field, range) in owner.ranges() {
            match field.name {
                b":path" => {
                    let value = field.value;
                    path = Some(range);
                    path_len = if value == b"*" {
                        None
                    } else {
                        Some(value.iter().position(|&b| b == b'?').unwrap_or(value.len()))
                    };
                }
                b":authority" => pseudo = Some(range),
                b"host" => host = Some(range),
                _ => {}
            }
        }
        let layout = Layout::from_spans(
            checked_span(path)?,
            path_len,
            checked_span(pseudo)?,
            checked_span(host)?,
            plan,
        )?;
        if plan.form() == block::Form::Asterisk && path_len.is_some() {
            return Err(Error::InvalidRange);
        }
        Ok(Self { owner, layout })
    }
}
