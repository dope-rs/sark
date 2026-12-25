use crate::load;
use dope::timer;
use dope_fiber::{ask::part, resource::store};
use sark::reply;
use std::{cell, hash, marker};

pub(super) mod entry;
mod maybe;
mod own;
mod rows;
mod same;

pub(crate) use maybe::Maybe;
pub(crate) use own::Own;
pub(crate) use rows::{Kept, Key, Rows, Seed, Text};
pub(crate) use same::Same;

/// so much of the room in which texts are written stays with a cache
const ROOM: usize = 4 << 10;

type Loads<K> = load::Loads<K, Option<reply::Load>>;
type Good<'l, L> = <L as part::Try>::Good<'l>;
/// an entry, or an `Option` of one where the load may find none
type Found<'l, L, M, T = entry::Entry> = <Good<'l, L> as Maybe<M>>::Of<T>;

/// answers kept by their key, each loaded once however many ask; a store alone takes changes
///
/// ```compile_fail,E0599
/// fn change(pages: &sark_fiber::Cache<i64, String>) {
///     pages.invalidate(&1, ());
/// }
/// ```
pub struct Cache<K, V, S: store::Behind<K> = Own> {
    rows: cell::RefCell<Rows<K, Text>>,
    loads: Loads<K>,
    life: timer::Span,
    side: S::Keys,
    room: cell::Cell<Vec<u8>>,
    value: marker::PhantomData<fn() -> V>,
}

fn entry<F: Maybe<M>, M>(
    text: Option<reply::Load>,
    is_fresh: bool,
) -> sark::Result<F::Of<entry::Entry>> {
    let media = <F::Value as reply::Body<F::Kind>>::MEDIA;
    F::of(text.map(|text| entry::Entry::new(text, media, is_fresh)))
}

impl<K, V, S: store::Behind<K>> Cache<K, V, S> {
    fn with(side: S::Keys, bytes: usize, life: std::time::Duration) -> Self {
        let life = life.as_millis().min(u64::MAX.into()) as u64;
        Self {
            rows: Rows::new(bytes).into(),
            loads: Loads::default(),
            life: timer::Span::ms(life),
            side,
            room: cell::Cell::default(),
            value: marker::PhantomData,
        }
    }
}

impl<K, V> Cache<K, V> {
    /// `bytes`: at the most, in each worker, out of the eighth of its memory that is the program's own
    pub fn new(bytes: usize, life: std::time::Duration) -> Self {
        Self::with((), bytes, life)
    }
}

impl<K, V, S> Cache<K, V, S>
where
    K: Clone + Eq + hash::Hash,
    S: store::Store<K>,
{
    /// behind the store it stands under `name:key`: who changes it there, from wherever, is heard here
    pub fn on(store: S, name: &str, bytes: usize, life: std::time::Duration) -> Self {
        Self::with(store.keys(name), bytes, life)
    }

    #[dope_fiber::fiber]
    pub async fn invalidate<C>(&self, key: &K, change: C) -> sark::Result<C::Owned>
    where
        C: part::Try,
        sark::Error: From<C::Bad> + From<S::Error>,
    {
        use dope_fiber::ask::part::{Kind as _, Whole};
        let done = Whole::of(change).await;
        let gone = S::remove(&self.side, key).await;
        self.cut(key.clone());
        let value = done?;
        gone?;
        Ok(value)
    }
}

impl<K: Eq + hash::Hash, V, S: store::Behind<K>> Cache<K, V, S> {
    fn cut(&self, key: K) {
        let mut rows = self.rows.borrow_mut();
        let key = rows.key(key);
        rows.remove(&key);
        self.loads.cut(&key);
    }

    fn hear(&self) {
        while let Some(news) = S::news(&self.side) {
            use dope_fiber::resource::store::News;
            match news {
                News::Gone(key) => self.cut(key),
                News::Lost => {
                    self.rows.borrow_mut().clear();
                    self.loads.clear();
                }
            }
        }
    }
}

impl<K: Clone + Eq + hash::Hash, V, S: store::Behind<K>> Cache<K, V, S> {
    fn keep(&self, key: &Key<K>, text: &reply::Load, from: timer::Tick, left: timer::Span) {
        if S::is_heard(&self.side)
            && let reply::Load::Shelf(text) = text
            && let Some(rest) = left.get().checked_sub(1)
        {
            let (text, end) = (text.clone(), from.after(timer::Span::ms(rest)));
            let mut rows = self.rows.borrow_mut();
            rows.keep(key.clone(), Text { text, end }, from);
        }
    }

    /// among the texts of this cache, or in a place of the row that asks if there is none
    fn shelve(&self, text: Vec<u8>) -> sark::Result<reply::Load> {
        let text = self.rows.borrow_mut().shelve(text);
        use dope_fiber::Turn;
        let owed = Turn::space(|_space, seen| text.clone().owe(seen));
        owed.transpose()?;
        Ok(text)
    }

    /// what is lent is written while the loan lasts, and stays in a text of its own size
    fn text<F: Maybe<M>, M>(&self, found: F) -> sark::Result<Option<reply::Load>> {
        use sark::reply::{Body as _, Sheet};
        let Some(value) = found.value() else {
            return Ok(None);
        };
        let mut sheet = Sheet::from(self.room.take());
        value.write(&mut sheet, "")?;
        let mut room = Vec::from(sheet);
        let text = self.shelve(room.clone());
        room.clear();
        room.shrink_to(ROOM);
        self.room.set(room);
        text.map(Some)
    }

    /// an entry of the worker, of the store behind it, or else of `load`; an `Option` of one if that may find none
    #[dope_fiber::fiber]
    pub async fn try_get_with<'s, L, M>(&'s self, key: K, load: L) -> sark::Result<Found<'s, L, M>>
    where
        L: part::Try<Owned = Found<'s, L, M, V>, Bad: From<dope_fiber::time::Elapsed>>,
        for<'l> L::Good<'l>: Maybe<M>,
        sark::Error: From<L::Bad>,
    {
        use dope_fiber::{ask::Asked, resource::store::Read, time::Now};
        let (mut key, came) = (self.rows.borrow().key(key), self.loads.now());
        let (lead, now) = loop {
            let now = Now.await;
            self.hear();
            if let Some(held) = self.rows.borrow().find(key.lend(), now) {
                let text = reply::Load::Shelf(held.text.clone());
                return entry::<Good<'s, L>, M>(Some(text), false);
            }
            match self.loads.join(key) {
                Ok(lead) => break (lead, now),
                Err((own, load)) => {
                    key = own;
                    if let Some(text) = load.wait(came).await {
                        return entry::<Good<'s, L>, M>(text?, false);
                    }
                }
            }
        };
        let mark = match S::read(&self.side, &lead.key.own).await {
            Read::Found(bytes, left) => {
                let text = self.shelve(bytes);
                if let Ok(text) = &text
                    && lead.is_on()
                {
                    self.keep(&lead.key, text, now, left.min(self.life));
                }
                return entry::<Good<'s, L>, M>(lead.tell(text.map(Some))?, false);
            }
            Read::Vacant(mark) => Some(mark),
            Read::Away => {
                lead.begin();
                None
            }
        };
        let text = match Asked::from(load).await {
            Ok(found) => self.text(found),
            Err(error) => Err(error.into()),
        };
        let now = Now.await;
        let mark = match (&text, mark) {
            (Ok(Some(text)), Some(mark)) if lead.is_on() => {
                self.keep(&lead.key, text, now, self.life);
                Some(mark)
            }
            _ => None,
        };
        let text = lead.tell(text)?;
        if let (Some(mark), Some(text)) = (mark, &text) {
            S::fill(&self.side, mark, text.as_ref(), self.life).await;
        }
        entry::<Good<'s, L>, M>(text, true)
    }
}
