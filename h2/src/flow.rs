use std::{num::NonZero, ops::ControlFlow};

use sark_core::manifold::stream::Boundary;

use crate::{
    conn::{DataBlock, Sent},
    frame::{self, layout, numbers},
    stream,
};

#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub struct Increase {
    pub value: i32,
    pub committed: i32,
    pub inc: numbers::Increment,
}

#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub struct Adjust {
    pub value: i32,
    pub committed: i32,
    pub delta: i32,
}

#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum Receive {
    Stalled { available: i32, amount: u32 },
    Refill { spent: i32, held: u32 },
}

#[repr(transparent)]
#[derive(Copy, Clone)]
pub(crate) struct Target(u32);

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Window {
    /// Effective credit available to the scheduler after staged reservations.
    value: i32,
    /// Protocol credit including cancellable DATA reservations, always >= `value`.
    /// Reserving lowers only `value`; accepting or canceling consumes that exact
    /// reservation. Other operations shift both equally or replace both together.
    committed: i32,
}

impl Target {
    pub(crate) const fn new(value: u32) -> Option<Self> {
        if value <= Window::MAX as u32 {
            Some(Self(value))
        } else {
            None
        }
    }

    pub(crate) const fn initial(self) -> u32 {
        if self.0 < Window::INITIAL as u32 {
            Window::INITIAL as u32
        } else {
            self.0
        }
    }

    pub(crate) const fn low(self) -> u32 {
        let half = self.0 / 2;
        if half == 0 { 1 } else { half }
    }

    pub(crate) fn increment(self) -> Option<numbers::Increment> {
        self.0
            .checked_sub(Window::INITIAL as u32)
            .and_then(numbers::Increment::new)
    }
}

impl Window {
    pub const INITIAL: i32 = 65_535;
    pub const MAX: i32 = 0x7fff_ffff;

    pub fn new() -> Self {
        Self::with(Self::INITIAL)
    }

    pub const fn with(value: i32) -> Self {
        Self {
            value,
            committed: value,
        }
    }

    pub const fn value(self) -> i32 {
        self.value
    }

    pub fn available(self) -> usize {
        if self.value < 0 {
            0
        } else {
            self.value as usize
        }
    }

    pub fn is_stalled(self) -> bool {
        self.value <= 0
    }

    pub fn increase(&mut self, inc: numbers::Increment) -> Result<(), Increase> {
        let n_i32 = inc.into_i32();
        let bound = i64::from(self.committed) + i64::from(n_i32);
        let next = (self.value as i64) + i64::from(n_i32);
        if bound > Self::MAX as i64 {
            return Err(Increase {
                value: self.value,
                committed: self.committed,
                inc,
            });
        }
        self.value = next as i32;
        self.committed = bound as i32;
        Ok(())
    }

    pub fn adjust(&mut self, delta: i32) -> Result<(), Adjust> {
        let next = (self.value as i64) + (delta as i64);
        let bound = i64::from(self.committed) + i64::from(delta);
        if bound > Self::MAX as i64 || next < i32::MIN as i64 {
            return Err(Adjust {
                value: self.value,
                committed: self.committed,
                delta,
            });
        }
        self.value = next as i32;
        self.committed = bound as i32;
        Ok(())
    }
}

impl Default for Window {
    fn default() -> Self {
        Self::new()
    }
}

pub struct Pair<'a> {
    pub conn: &'a mut Window,
    pub stream: &'a mut Window,
}

pub(crate) struct Inline(NonZero<u16>);

impl Inline {
    pub(crate) const fn amount(&self) -> NonZero<u16> {
        self.0
    }

    pub(crate) fn commit(self, pair: Pair<'_>, more: bool) -> Sent {
        let amount = u32::from(self.0.get());
        let sent = pair.sent(amount, more);
        pair.charge(amount as i32);
        sent
    }
}

pub(crate) struct Debit<'a, T = u32> {
    pair: Pair<'a>,
    stream: stream::Key,
    length: numbers::Length<T>,
}

#[must_use = "reserved flow credit must be accepted, canceled, or transferred"]
#[derive(PartialEq, Eq)]
pub(crate) struct Reserved {
    stream: stream::Key,
    amount: u32,
}

pub(crate) struct Endpoint<'a> {
    window: &'a mut u32,
    next: u32,
    bump: Option<numbers::Increment>,
}

impl<'a> Pair<'a> {
    pub fn available(&self) -> usize {
        self.conn.available().min(self.stream.available())
    }

    pub(crate) fn debit_up_to(
        self,
        stream: stream::Key,
        frame: numbers::Limit,
        len: usize,
        room: Option<usize>,
        max: NonZero<usize>,
    ) -> ControlFlow<DataBlock, Debit<'a>> {
        let Some(len) = NonZero::new(len) else {
            return match room {
                Some(_) => ControlFlow::Continue(Debit {
                    pair: self,
                    stream,
                    length: numbers::Length::ZERO,
                }),
                None => ControlFlow::Break(DataBlock::Egress),
            };
        };
        let debit = self.debit(stream, frame, len, room, max)?;
        ControlFlow::Continue(Debit {
            pair: debit.pair,
            stream,
            length: debit.length.into(),
        })
    }

    pub(crate) fn debit(
        self,
        stream: stream::Key,
        frame: numbers::Limit,
        len: NonZero<usize>,
        room: Option<usize>,
        max: NonZero<usize>,
    ) -> ControlFlow<DataBlock, Debit<'a, NonZero<usize>>> {
        let Some(room) = room.and_then(NonZero::new) else {
            return ControlFlow::Break(DataBlock::Egress);
        };
        let windows = self.open()?;
        let length = frame.take_nonzero(len.min(room).min(max).min(windows));
        ControlFlow::Continue(Debit {
            pair: self,
            stream,
            length,
        })
    }
}

impl Pair<'_> {
    fn open(&self) -> ControlFlow<DataBlock, NonZero<usize>> {
        let Some(conn) = NonZero::new(self.conn.available()) else {
            return ControlFlow::Break(DataBlock::ConnectionFlow);
        };
        let Some(stream) = NonZero::new(self.stream.available()) else {
            return ControlFlow::Break(DataBlock::StreamFlow);
        };
        ControlFlow::Continue(conn.min(stream))
    }

    pub(crate) fn inline(&self, length: NonZero<u16>) -> ControlFlow<DataBlock, Inline> {
        let credit = self.open()?.min(length.into());
        ControlFlow::Continue(Inline(NonZero::new(credit.get() as u16).unwrap_or(length)))
    }

    fn sent(&self, amount: u32, more: bool) -> Sent {
        let blocked = if !more {
            None
        } else if self.conn.value <= amount as i32 {
            Some(DataBlock::ConnectionFlow)
        } else if self.stream.value <= amount as i32 {
            Some(DataBlock::StreamFlow)
        } else {
            None
        };
        Sent {
            bytes: amount as usize,
            blocked,
        }
    }

    fn charge(self, amount: i32) {
        self.conn.value -= amount;
        self.conn.committed -= amount;
        self.stream.value -= amount;
        self.stream.committed -= amount;
    }
}

impl<T: Copy> Debit<'_, T>
where
    numbers::Length<T>: Into<numbers::Length>,
{
    pub(crate) fn length(&self) -> numbers::Length<T> {
        self.length
    }

    pub(crate) fn boundary(&self, whole: usize, end: Boundary) -> Boundary {
        if Into::<numbers::Length>::into(self.length).into_usize() == whole {
            end
        } else {
            Boundary::More
        }
    }

    pub(crate) fn header(&self, boundary: Boundary) -> [u8; frame::HEADER_LEN] {
        layout::Data::wire_header(self.stream.id(), boundary, self.length.into())
    }

    pub(crate) fn sent(&self, whole: usize) -> Sent {
        let amount = Into::<numbers::Length>::into(self.length).into_u32();
        self.pair.sent(amount, (amount as usize) < whole)
    }

    pub(crate) fn commit(self) {
        let amount = Into::<numbers::Length>::into(self.length).into_u32() as i32;
        self.pair.charge(amount);
    }

    pub(crate) fn reserve(self) -> Reserved {
        let amount = Into::<numbers::Length>::into(self.length).into_u32();
        self.pair.conn.value -= amount as i32;
        self.pair.stream.value -= amount as i32;
        Reserved {
            stream: self.stream,
            amount,
        }
    }
}

impl Reserved {
    pub(crate) const fn amount(&self) -> usize {
        self.amount as usize
    }

    pub(crate) const fn stream(&self) -> stream::Key {
        self.stream
    }

    pub(crate) fn accept(self, conn: &mut Window, stream: Option<&mut Window>) {
        Self::accept_one(conn, self.amount);
        if let Some(stream) = stream {
            Self::accept_one(stream, self.amount);
        }
    }

    pub(crate) fn cancel(self, conn: &mut Window, stream: Option<&mut Window>) {
        Self::cancel_one(conn, self.amount);
        if let Some(stream) = stream {
            Self::cancel_one(stream, self.amount);
        }
    }

    fn accept_one(window: &mut Window, amount: u32) {
        let next = i64::from(window.committed) - i64::from(amount);
        window.committed = next as i32;
    }

    fn cancel_one(window: &mut Window, amount: u32) {
        let next = i64::from(window.value) + i64::from(amount);
        window.value = next as i32;
    }
}

const _: () = {
    assert!(core::mem::size_of::<Window>() == core::mem::size_of::<[i32; 2]>());
    assert!(core::mem::size_of::<Increase>() == 3 * core::mem::size_of::<u32>());
    assert!(core::mem::size_of::<Adjust>() == 3 * core::mem::size_of::<u32>());
    assert!(core::mem::size_of::<Receive>() == 3 * core::mem::size_of::<u32>());
    assert!(core::mem::size_of::<Reserved>() == 3 * core::mem::size_of::<u32>());
    assert!(core::mem::size_of::<Option<Reserved>>() == core::mem::size_of::<Reserved>());
};

impl<'a> Endpoint<'a> {
    pub(crate) fn receive_data(
        window: &'a mut u32,
        amount: numbers::Length,
        target: Target,
    ) -> Result<Self, Receive> {
        Self::new(
            window,
            target.initial(),
            target.low(),
            amount,
            Boundary::More,
        )
    }

    pub(crate) fn new(
        window: &'a mut u32,
        base: u32,
        limit: u32,
        amount: numbers::Length,
        boundary: Boundary,
    ) -> Result<Self, Receive> {
        let amount = amount.into_u32();
        if amount > *window {
            return Err(Receive::Stalled {
                available: *window as i32,
                amount,
            });
        }
        if amount == 0 {
            return Ok(Self {
                next: *window,
                bump: None,
                window,
            });
        }
        let spent = *window - amount;
        let held = base - spent;
        let (next, bump) = match boundary {
            Boundary::End => (spent, None),
            Boundary::More if held < limit => (spent, None),
            Boundary::More => {
                let Some(bump) = numbers::Increment::new(held) else {
                    return Err(Receive::Refill {
                        spent: spent as i32,
                        held,
                    });
                };
                (base, Some(bump))
            }
        };
        Ok(Self { window, next, bump })
    }

    pub(crate) const fn bump(&self) -> Option<numbers::Increment> {
        self.bump
    }

    pub(crate) fn commit(self) {
        *self.window = self.next;
    }
}
