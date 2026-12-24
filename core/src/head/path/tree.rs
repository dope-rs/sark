use crate::head;

pub(super) const NONE: u16 = u16::MAX;
pub(super) const MOST: usize = 1024;
const SLOTS: usize = 256;
const SHORT: usize = SLOTS;

#[derive(Debug)]
pub(super) struct Tree {
    next: [[u16; 3]; MOST],
    roots: [u16; SLOTS + 1],
    hash: Hash,
}

#[derive(Clone, Copy, Debug)]
struct Hash {
    width: u32,
    factor: u32,
}

impl Hash {
    const fn slot(self, near: u128) -> usize {
        let word = (near as u64) << (u64::BITS - self.width);
        let word = (word ^ word >> 32) as u32;
        (word.wrapping_mul(self.factor) >> (u32::BITS - SLOTS.trailing_zeros())) as usize
    }

    const fn root(self, path: &head::Path) -> usize {
        if path.sure() < self.width as usize {
            SHORT
        } else {
            self.slot(path.head().swap_bytes())
        }
    }

    const fn cost(self, all: &[head::Path], group: &[u16]) -> usize {
        let mut counts = [0usize; SLOTS + 1];
        let mut cost = 0;
        let mut at = 0;
        while at < group.len() {
            let root = self.root(&all[group[at] as usize]);
            counts[root] += 1;
            cost += counts[root] + (root == SHORT) as usize;
            at += 1;
        }
        cost
    }

    const fn best(all: &[head::Path], group: &[u16]) -> Self {
        let mut best = Self {
            width: 56,
            factor: 1,
        };
        let mut least = usize::MAX;
        let mut width = 56;
        while width >= 16 {
            let mut factor = 0x9e37_79b9_7f4a_7c15u64;
            let mut left = 24;
            while left != 0 {
                let hash = Self {
                    width,
                    factor: (factor >> 32) as u32 | 1,
                };
                let cost = hash.cost(all, group);
                if cost < least {
                    (least, best) = (cost, hash);
                }
                factor = factor.wrapping_mul(0x5851_f42d_4c95_7f2d) | 1;
                left -= 1;
            }
            width -= 8;
        }
        best
    }
}

impl Tree {
    pub(super) const NONE: Self = Self {
        next: [[NONE; 3]; MOST],
        roots: [NONE; SLOTS + 1],
        hash: Hash {
            width: 56,
            factor: 0,
        },
    };

    pub(super) const fn new(all: &[head::Path], mut group: [u16; MOST], count: usize) -> Self {
        let hash = Hash::best(all, group.split_at(count).0);
        let mut tree = Self { hash, ..Self::NONE };
        let mut at = 1;
        while at < count {
            let own = group[at];
            let path = &all[own as usize];
            let root = hash.root(path);
            let mut to = at;
            while to > 0 {
                let other = &all[group[to - 1] as usize];
                let its = hash.root(other);
                if its < root || its == root && !path.code.is_before(&other.code) {
                    break;
                }
                group[to] = group[to - 1];
                to -= 1;
            }
            group[to] = own;
            at += 1;
        }
        let mut rest = group.split_at(count).0;
        while let [first, ..] = rest {
            let root = hash.root(&all[*first as usize]);
            let mut end = 1;
            while end < rest.len() && hash.root(&all[rest[end] as usize]) == root {
                end += 1;
            }
            let group;
            (group, rest) = rest.split_at(end);
            tree.roots[root] = tree.plant(all, group);
        }
        tree
    }

    const fn plant(&mut self, all: &[head::Path], group: &[u16]) -> u16 {
        if group.is_empty() {
            return NONE;
        }
        let mut mid = group.len() / 2;
        let mut at = mid;
        while at > 0 {
            at -= 1;
            let (own, other) = (group[at] as usize, group[mid] as usize);
            if all[own].code.is_head(&all[other].code) {
                mid = at;
            }
        }
        let path = group[mid];
        let mut end = mid + 1;
        while end < group.len()
            && let own = &all[path as usize].code
            && own.is_head(&all[group[end] as usize].code)
        {
            end += 1;
        }
        let (group, more) = group.split_at(end);
        let (less, inner) = group.split_at(mid);
        let (_, inner) = inner.split_at(1);
        self.next[path as usize] = [
            self.plant(all, less),
            self.plant(all, inner),
            self.plant(all, more),
        ];
        path
    }

    #[inline(always)]
    const fn root(&self, near: u128) -> usize {
        self.roots[self.hash.slot(near)] as usize
    }

    /// the path in the one place where `code` belongs, if it is that one
    #[inline(always)]
    pub(super) fn look(
        &self,
        all: &'static [head::Path],
        code: &[u8],
        near: u128,
    ) -> Option<(&'static head::Path, head::path::Side)> {
        let path = all.get(self.root(near))?;
        Some((path, path.side(code, near)?))
    }

    /// the longest path that `code` is, or begins with
    pub(super) fn find(
        &self,
        all: &'static [head::Path],
        code: &[u8],
        near: u128,
    ) -> Option<(&'static head::Path, head::path::Side)> {
        let mut found = None;
        for mut at in [self.root(near), usize::from(self.roots[SHORT])] {
            while let Some(path) = all.get(at) {
                let side = path.side(code, near);
                let [less, inner, more] = self.next[at];
                at = usize::from(match side.unwrap_or_else(|| path.order(code, near)) {
                    side @ (head::path::Side::Whole | head::path::Side::Asked) => {
                        found = Some((path, side));
                        if !path.is_open() {
                            return found;
                        }
                        inner
                    }
                    head::path::Side::Less => less,
                    head::path::Side::Inner => inner,
                    head::path::Side::More => more,
                });
            }
            if found.is_some() {
                break;
            }
        }
        found
    }
}
