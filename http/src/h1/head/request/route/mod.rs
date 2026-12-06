mod sealed;

use o3::{buffer, buffer::write};
use std::{mem, num::NonZero};
use write::CopyError;

use crate::{
    h1::{field::expect, head::request::pool, switch},
    request,
    request::span,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::h1::head::request) struct Line {
    pub(in crate::h1::head::request) target: request::Target,
    pub(in crate::h1::head::request) auth: span::Span,
    pub(super) route: Option<span::Span>,
    intent: switch::Intent,
    expect: expect::Decision,
}

impl Line {
    pub(in crate::h1::head::request) const fn new(
        layout: request::Layout,
        auth: span::Span,
        intent: switch::Intent,
        expect: expect::Decision,
    ) -> Self {
        Self {
            target: layout.target(),
            auth,
            route: layout.route(),
            intent,
            expect,
        }
    }

    pub(in crate::h1::head::request) const fn layout(self) -> request::Layout {
        let auth = match self.target.form() {
            request::Form::Authority => None,
            request::Form::Path
            | request::Form::Root
            | request::Form::Asterisk
            | request::Form::Extended => Some(self.auth),
        };
        request::Layout::new(self.target, auth, self.route)
    }

    pub(super) const fn method_end(self) -> u32 {
        (self.target.start() - 1) as u32
    }

    pub(in crate::h1::head::request) const fn transition(self) -> switch::Intent {
        self.intent
    }

    pub(super) fn take_expect(&mut self) -> expect::Decision {
        mem::replace(&mut self.expect, expect::Decision::None)
    }
}

const _: () = assert!(size_of::<Line>() == size_of::<[u32; 7]>());

/// Admitted request routing ranges and their immutable source.
#[derive(PartialEq, Eq)]
pub struct Route<S> {
    pub(in crate::h1::head::request) source: S,
    pub(in crate::h1::head::request) line: Line,
    pub(in crate::h1::head::request) end: NonZero<u32>,
    pub(in crate::h1::head::request) offers: switch::Offers,
}

impl Copy for Route<&[u8]> {}

impl Clone for Route<&[u8]> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Route<S> {
    pub(in crate::h1::head::request) const fn new(
        source: S,
        line: Line,
        end: NonZero<u32>,
        offers: switch::Offers,
    ) -> Self {
        Self {
            source,
            line,
            end,
            offers,
        }
    }

    pub fn into_source(self) -> S {
        self.source
    }

    pub fn transition(&self) -> switch::Intent {
        self.line.transition()
    }

    pub fn take_expect(&mut self) -> expect::Decision {
        self.line.take_expect()
    }

    pub const fn head_end(&self) -> NonZero<u32> {
        self.end
    }
}

impl<'d> Route<pool::Buf<'d>> {
    pub fn seal(self) -> pool::Meta<'d> {
        let target = self.line.target;
        let layout = pool::Layout {
            method: self.line.method_end() as u16,
            end: target.end() as u16,
            head: self.end.get() as u16,
            intent: self.transition(),
        };
        self.source.seal(layout)
    }
}

impl<S: buffer::raw::Source> Route<S> {
    pub fn as_ref(&self) -> Route<&[u8]> {
        Route {
            source: self.source.as_ref(),
            line: self.line,
            end: self.end,
            offers: self.offers,
        }
    }

    pub fn try_copy<D>(&self, target: D) -> Result<Route<D>, (D, CopyError<D::Error>)>
    where
        D: buffer::raw::Source + write::Sink,
    {
        let target = write::Sink::try_copy(target, self.source.as_ref())?;
        Ok(Route {
            source: target,
            line: self.line,
            end: self.end,
            offers: self.offers,
        })
    }
}

impl<S: write::Sink> Route<S> {
    pub fn try_extend(&mut self, bytes: &[u8]) -> Result<(), S::Error> {
        self.source.write_slice(bytes)
    }
}

impl<'a> Route<&'a [u8]> {
    pub const fn bytes(self) -> &'a [u8] {
        self.source
    }

    pub fn body(self) -> &'a [u8] {
        sealed::split(self).1
    }

    pub fn method(self) -> &'a str {
        sealed::names(self).0
    }

    pub fn target(self) -> &'a str {
        sealed::names(self).1
    }

    pub fn authority(self) -> &'a str {
        sealed::names(self).2
    }

    pub fn route_path(self) -> Option<&'a str> {
        match self.line.target.form() {
            request::Form::Root => Some("/"),
            request::Form::Asterisk | request::Form::Authority => Some("*"),
            request::Form::Path | request::Form::Extended => sealed::path(self),
        }
    }
}

const _: () = assert!(size_of::<Route<&[u8]>>() == 7 * size_of::<usize>());
