use crate::{
    head::{self, path::tree},
    pack::rows,
};

/// all paths of a program
#[derive(Debug)]
pub struct Paths {
    all: &'static [head::Path],
    whole: tree::Tree,
    open: tree::Tree,
}

impl Paths {
    pub const NONE: Self = Self {
        all: &[],
        whole: tree::Tree::NONE,
        open: tree::Tree::NONE,
    };

    pub const fn new(all: &'static [head::Path]) -> Self {
        assert!(
            all.len() <= tree::MOST,
            "an application has at most 1,024 paths"
        );
        assert!(
            !is_twice(all),
            "a path that ends in a number is found before the front that would read it"
        );
        Self {
            all,
            whole: plant(all, false),
            open: plant(all, true),
        }
    }

    /// whose path `code` is, by the one place where it belongs
    #[inline(always)]
    pub(crate) fn near<'b>(
        &self,
        code: &'b [u8],
        rest: &[u8],
        asked: &mut head::Asked<'b>,
    ) -> head::Look {
        let near = near(rest, code);
        let Some((path, side)) = self.whole.look(self.all, code, near) else {
            return self.front(code, near, asked);
        };
        if side == head::path::Side::Asked && path.is_read() {
            return head::Rest::asked(path, code).put(asked);
        }
        *asked = head::Asked::Known(path);
        match side {
            head::path::Side::Whole => head::Look::Read(path.mark()),
            _ => head::Look::Text,
        }
    }

    #[cold]
    #[inline(never)]
    fn front<'b>(&self, code: &'b [u8], near: u128, asked: &mut head::Asked<'b>) -> head::Look {
        match self.open.look(self.all, code, near) {
            Some((path, _)) if path.is_open() => {
                let rest = path
                    .is_read()
                    .then(|| head::Rest::open(path, code))
                    .flatten();
                if let Some(rest) = rest {
                    return rest.put(asked);
                }
                *asked = head::Asked::Text;
                head::Look::Text
            }
            _ => head::Look::Far,
        }
    }

    /// a path of which the first look did not say everything
    #[cold]
    #[inline(never)]
    pub(crate) fn read<'b>(
        &self,
        (look, code): (head::Look, &'b [u8]),
        asked: &mut head::Asked<'b>,
        text: &mut rows::Pad,
        spot: rows::Spot<'_>,
    ) -> Result<rows::Put, rows::Fault> {
        if let head::Look::Far = look {
            *asked = self.find(code).unwrap_or_default();
            let mark = match asked {
                head::Asked::Known(path) if code.len() == path.size() => Some(path.mark()),
                head::Asked::Coded(rest) => Some(rest.mark()),
                _ => None,
            };
            if let Some(mark) = mark {
                use crate::pack::rows::Entry;
                let blank = Entry::BLANK;
                return Ok(spot.put(&Entry { mark, ..blank }));
            }
        }
        Ok(spot.put(&text.path(asked, code)?))
    }

    #[inline(always)]
    fn find<'b>(&self, code: &'b [u8]) -> Option<head::Asked<'b>> {
        let near = near(code, code);
        let found = self.open.find(self.all, code, near);
        let (path, side) = found.or_else(|| self.whole.find(self.all, code, near))?;
        Some(match side {
            head::path::Side::Whole => head::Asked::Known(path),
            _ if !path.is_read() => path.into(),
            _ if path.is_open() => head::Asked::Coded(head::Rest::open(path, code)?),
            _ => head::Asked::Coded(head::Rest::asked(path, code)),
        })
    }

    pub fn get(&self, at: usize) -> Option<&'static head::Path> {
        self.all.get(at)
    }
}

const fn is_in(all: &[head::Path], path: &head::Path, is_open: bool) -> bool {
    if path.is_never() {
        return false;
    }
    if !is_open {
        return !path.is_open();
    }
    let mut at = 0;
    while at < all.len() {
        if all[at].is_open() && !all[at].is_never() && all[at].code.is_head(&path.code) {
            return true;
        }
        at += 1;
    }
    false
}

/// is a path of ours the front of another and figures alone
const fn is_twice(all: &[head::Path]) -> bool {
    let mut front = 0;
    while front < all.len() {
        let own = &all[front];
        let mut at = 0;
        while at < all.len() {
            if at != front && own.is_open() && own.is_read() && own.is_front(&all[at]) {
                return true;
            }
            at += 1;
        }
        front += 1;
    }
    false
}

const fn plant(all: &[head::Path], is_open: bool) -> tree::Tree {
    use crate::head::path::tree::NONE;
    let mut group = [NONE; tree::MOST];
    let mut count = 0;
    let mut at = 0;
    while at < all.len() {
        assert!(all[at].at as usize == at, "a path knows its place");
        if is_in(all, &all[at], is_open) {
            group[count] = at as u16;
            count += 1;
        }
        at += 1;
    }
    tree::Tree::new(all, group, count)
}

/// the first sixteen bytes of `rest`, or of `code` that it begins with, all ones behind it
fn near(rest: &[u8], code: &[u8]) -> u128 {
    use o3::proof::range::Slice;
    match rest.first_chunk() {
        Some(near) => u128::from_le_bytes(*near),
        None => Slice::<16>::prefix(code).word(0xff),
    }
}
