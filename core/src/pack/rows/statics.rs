use crate::pack::{self, hpack, qpack};

type Names<const N: usize> = [(&'static [u8], &'static [u8]); N];

const fn size<const N: usize>(rows: &Names<N>) -> usize {
    let mut size = 0;
    let mut at = 0;
    while at < N {
        size += rows[at].0.len() + rows[at].1.len();
        at += 1;
    }
    size
}

const fn is_in<const N: usize>(rows: &Names<N>, name: &[u8]) -> bool {
    let mut at = 0;
    while at < N {
        if rows[at].0.eq_ignore_ascii_case(name) {
            return true;
        }
        at += 1;
    }
    false
}

const TWO: usize = size(&hpack::ROWS);
const THREE: usize = size(&qpack::ROWS);

const _: () = assert!(pack::rows::Place::OWN + TWO + THREE <= u16::MAX as usize);

const fn fill<const N: usize>(rows: &Names<N>, text: &mut [u8]) {
    let mut end = 0;
    let mut at = 0;
    while at < 2 * N {
        let (name, value) = rows[at / 2];
        let part = if at.is_multiple_of(2) { name } else { value };
        let (_, rest) = text.split_at_mut(end);
        rest.split_at_mut(part.len()).0.copy_from_slice(part);
        end += part.len();
        at += 1;
    }
}

pub(super) static TEXT: [u8; TWO + THREE] = {
    let mut text = [0; TWO + THREE];
    let (two, three) = text.split_at_mut(TWO);
    fill(&hpack::ROWS, two);
    fill(&qpack::ROWS, three);
    text
};

const fn table<const N: usize>(names: &Names<N>, mut end: usize) -> [pack::rows::Entry; N] {
    let mut rows = [pack::rows::Entry::BLANK; N];
    let mut at = 0;
    while at < N {
        use crate::pack::rows::{Fact, Field};
        let (name, value) = names[at];
        let field = Field {
            name: pack::rows::Place::new(end, name.len()),
            value: pack::rows::Place::new(end + name.len(), value.len()),
        };
        rows[at] = pack::rows::Entry::new(field, Fact::fixed(name, value));
        end += name.len() + value.len();
        at += 1;
    }
    rows
}

static HPACK: [pack::rows::Entry; hpack::ROWS.len()] = table(&hpack::ROWS, pack::rows::Place::OWN);
static QPACK: [pack::rows::Entry; qpack::ROWS.len()] =
    table(&qpack::ROWS, pack::rows::Place::OWN + TWO);

pub enum Statics {}

impl Statics {
    pub const TWO: &'static [pack::rows::Entry; hpack::ROWS.len()] = &HPACK;
    pub const THREE: &'static [pack::rows::Entry; qpack::ROWS.len()] = &QPACK;

    /// does a name stand in one of the two tables
    pub(crate) const fn is_name(name: &str) -> bool {
        is_in(&hpack::ROWS, name.as_bytes()) || is_in(&qpack::ROWS, name.as_bytes())
    }
}
