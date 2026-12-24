use crate::press::brotli::{self, fresh, state, table};
use o3::{
    data::bytes::write::{self, swap},
    proof::{decimal, width},
};
use std::convert;

pub(super) struct Pen<'p> {
    pub(super) state: state::State,
    pub(super) table: &'p mut table::Table,
}

impl Pen<'_> {
    #[inline(always)]
    fn byte(&mut self, byte: u8) {
        use crate::press::brotli::state::place;
        let Self { state, table } = self;
        let what = u64::from(byte) << 3 | 4;
        let source = state.event.wrapping_sub(state.lag);
        if state.open.copy != 0 && table.log[place(source)][0] == what {
            state.open.copy += 1;
        } else {
            state.close(table);
            if state.glue == 0 {
                state.edge.first = state.edge.last;
            }
            state.glue += 1;
        }
        state.note(what, 1, byte, table);
    }

    #[inline(always)]
    fn name<const SET: u128>(&mut self, text: &[u8], coded: Option<swap::Spelled<'_, SET>>) {
        use crate::press::brotli::table::{Name, Text};
        let Self { state, table } = self;
        let name = Name::new(text, coded.is_some());
        let home = name.slot();
        let is_home = table.texts[home].name == name;
        let slot = if is_home { home } else { home ^ 1 };
        let is_known = is_home || table.texts[slot].name == name;
        let Text {
            what,
            last,
            size,
            from,
            end,
            ..
        } = table.texts[slot];
        let now = table.rest.base + state.event;
        if is_known
            && (!name.is_long() || table.rest.is_held(from, text))
            && (state.follow(what, size, end, table).is_some()
                || state.turn(last, what, size, end, table).is_some())
        {
            table.texts[slot].last = now;
        } else {
            *state = fresh::name(*state, (name, slot, is_known), text, coded, table);
        }
    }
}

impl write::Stream for Pen<'_> {
    type Error = convert::Infallible;

    #[inline(always)]
    fn append(&mut self, source: &[u8]) -> Result<(), convert::Infallible> {
        match source {
            [] => {}
            [byte] => self.byte(*byte),
            _ => self.name::<0>(source, None),
        }
        Ok(())
    }

    #[inline(always)]
    fn fixed<const N: usize>(
        &mut self,
        text: &'static write::Fixed<N>,
    ) -> Result<(), convert::Infallible> {
        use std::ptr::from_ref;
        let bytes = text.as_bytes();
        if bytes.len() < 2 {
            return self.append(bytes);
        }
        let Self { state, table } = self;
        let what = from_ref(text).addr() as u64;
        let end = bytes[bytes.len() - 1];
        if state.follow(what, bytes.len() as u32, end, table).is_none() {
            use crate::press::brotli::fresh::site;
            *state = site(*state, what, bytes, table);
        }
        Ok(())
    }

    #[inline(always)]
    fn lead<const N: usize>(
        &mut self,
        lead: &'static write::Lead<N>,
    ) -> Result<(), convert::Infallible> {
        let Some(own) = lead.own else {
            return self.fixed(&lead.text);
        };
        self.state = apart(self.state, self.table, lead.text.as_bytes(), own);
        Ok(())
    }

    #[inline(always)]
    fn number<T: width::Bitwidth>(
        &mut self,
        value: &decimal::Printer<T>,
    ) -> Result<(), convert::Infallible> {
        use o3::{
            proof::range::Fitted,
            store::vector::{Borne, Copied},
        };
        const MOST: usize = decimal::Printer::<i128>::LIMIT;
        let Self { state, table } = self;
        if let Some((false, mass)) = value.split()
            && let Ok(few) = Fitted::try_new(mass)
        {
            state.close(table);
            state.loose(0, table);
            let (word, count) = decimal::Printer::word::<999_999>(few);
            state.digits(word, count, table);
            return Ok(());
        }
        let text = Borne::<u8, u8, MOST, Copied>::from(value);
        *state = fresh::text(*state, text.as_ref(), brotli::table::HOLE, table);
        Ok(())
    }

    #[inline(always)]
    fn real(&mut self, value: decimal::Real) -> Result<(), convert::Infallible> {
        use o3::data::bytes::write::Spill;
        let mut window = [0; 48];
        let mut text = Spill::new(&mut window);
        text.run(value);
        self.state = fresh::text(self.state, text.live(), brotli::table::HOLE, self.table);
        Ok(())
    }

    #[inline(always)]
    fn swap<const SET: u128>(
        &mut self,
        text: swap::Spelled<'_, SET>,
    ) -> Result<(), convert::Infallible> {
        use o3::data::bytes::scan::CLEAN;
        if SET != CLEAN {
            return text.walk(self);
        }
        match text.0 {
            [] => {}
            [byte @ (b' '..=b'!' | b'#'..=b'[' | b']'..=0x7f)] => self.byte(*byte),
            letters => self.name(letters, Some(text)),
        }
        Ok(())
    }
}

/// closes a row byte by byte, the opening of the next one is named by itself
#[cold]
#[inline(never)]
fn apart(state: state::State, table: &mut table::Table, text: &[u8], own: usize) -> state::State {
    let mut pen = Pen { state, table };
    let (end, own) = text.split_at_checked(own).unwrap_or((text, b""));
    for byte in end {
        pen.byte(*byte);
    }
    let Ok(()) = write::Stream::append(&mut pen, own);
    pen.state
}
