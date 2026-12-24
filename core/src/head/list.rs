use crate::{head, request};

#[derive(Clone, Copy, Debug)]
pub struct List {
    names: [&'static str; List::MOST],
    count: usize,
}

impl List {
    pub const MOST: usize = 64;

    pub const NONE: Self = Self {
        names: [""; Self::MOST],
        count: 0,
    };

    pub const fn new(names: &[head::Name]) -> Self {
        let mut list = Self::NONE;
        while list.count < names.len() {
            list.names[list.count] = names[list.count].as_str();
            list.count += 1;
        }
        list
    }

    pub const fn of(names: &[&'static str]) -> Self {
        let mut list = Self::NONE;
        while list.count < names.len() {
            list.names[list.count] = names[list.count];
            list.count += 1;
        }
        list
    }

    pub const fn without(mut self, name: &str) -> Self {
        let mut at = 0;
        while let Some(next) = self.place(name, at) {
            self.names[next] = "";
            at = next + 1;
        }
        self
    }

    pub(crate) const fn join(mut self, other: Self) -> Self {
        let mut at = 0;
        while at < other.count {
            assert!(
                self.count < Self::MOST,
                "one page declares at most 64 names"
            );
            self.names[self.count] = other.names[at];
            self.count += 1;
            at += 1;
        }
        self
    }

    pub(crate) const fn sizes(&self) -> u128 {
        let mut sizes = 0;
        let mut at = 0;
        while at < self.count {
            sizes |= 1 << self.names[at].len();
            at += 1;
        }
        sizes
    }

    /// does each name stand there once, in letters that a query needs no code for
    pub(crate) const fn is_plain(&self) -> bool {
        let mut at = 0;
        while at < self.count {
            let mut rest = self.names[at].as_bytes();
            while let [byte, tail @ ..] = rest {
                if matches!(byte, b'=' | b'&' | b'+' | b'%') {
                    return false;
                }
                rest = tail;
            }
            let mut before = 0;
            while before < at {
                use o3::data::bytes::scan::Equal;
                let name = self.names[at].as_bytes();
                if Equal::matches(name, self.names[before].as_bytes()) {
                    return false;
                }
                before += 1;
            }
            at += 1;
        }
        true
    }

    /// is one of them a name of the static tables
    pub(crate) const fn is_fixed(&self) -> bool {
        let mut at = 0;
        while at < self.count {
            use crate::pack::rows::Statics;
            if Statics::is_name(self.names[at]) {
                return true;
            }
            at += 1;
        }
        false
    }

    pub const fn get(&self, at: usize) -> Option<&'static str> {
        if at < self.count {
            Some(self.names[at])
        } else {
            None
        }
    }

    pub(crate) const fn len(&self) -> usize {
        self.count
    }

    pub const fn place(&self, name: &str, mut at: usize) -> Option<usize> {
        while at < self.count {
            if self.names[at].eq_ignore_ascii_case(name) {
                return Some(at);
            }
            at += 1;
        }
        None
    }

    pub(crate) fn find(&self, name: request::Text<'_>, mut at: usize) -> Option<usize> {
        while let Some(known) = self.names[..self.count].get(at) {
            if name.is_named(known) {
                return Some(at);
            }
            at += 1;
        }
        None
    }

    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }
}
