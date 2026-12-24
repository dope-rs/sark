#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Known {
    Host,
    Length,
    Media,
    Coding,
    Expect,
    Upgrade,
    Link,
    Transfer,
    Te,
    Alive,
    Proxy,
    Cookie,
    Match,
    Unlike,
    Until,
    Since,
    Guard,
    Range,
}

const SLOTS: usize = 64;
const NONE: u8 = u8::MAX;

static PLACES: [u8; SLOTS] = {
    let mut places = [NONE; SLOTS];
    let mut at = 0;
    while at < Known::ALL.len() {
        let place = &mut places[slot(Known::ALL[at].0.as_bytes(), FACTOR)];
        assert!(*place == NONE, "two names in one place");
        *place = at as u8;
        at += 1;
    }
    places
};

const FACTOR: usize = {
    let mut factor = 1;
    while !is_apart(factor) {
        factor += 1;
    }
    factor
};

impl Known {
    pub const ALL: [(&str, Self); 18] = [
        ("host", Self::Host),
        ("content-length", Self::Length),
        ("content-type", Self::Media),
        ("accept-encoding", Self::Coding),
        ("expect", Self::Expect),
        ("upgrade", Self::Upgrade),
        ("connection", Self::Link),
        ("transfer-encoding", Self::Transfer),
        ("te", Self::Te),
        ("keep-alive", Self::Alive),
        ("proxy-connection", Self::Proxy),
        ("cookie", Self::Cookie),
        ("if-match", Self::Match),
        ("if-none-match", Self::Unlike),
        ("if-unmodified-since", Self::Until),
        ("if-modified-since", Self::Since),
        ("if-range", Self::Guard),
        ("range", Self::Range),
    ];

    /// the conditions of a file
    pub const WANTS: u32 = Self::Match.bit()
        | Self::Unlike.bit()
        | Self::Until.bit()
        | Self::Since.bit()
        | Self::Guard.bit()
        | Self::Range.bit();

    /// what only two neighbours say to each other
    pub const LINK: u32 = Self::Link.bit()
        | Self::Alive.bit()
        | Self::Proxy.bit()
        | Self::Transfer.bit()
        | Self::Upgrade.bit();

    pub const fn bit(self) -> u32 {
        1 << self as u32
    }

    pub fn is_named(self, name: &[u8]) -> bool {
        Self::find(name) == Some(self)
    }

    pub const fn is_in(self, kinds: u32) -> bool {
        kinds & self.bit() != 0
    }

    pub const fn find(name: &[u8]) -> Option<Self> {
        if name.is_empty() {
            return None;
        }
        let place = PLACES[slot(name, FACTOR)] as usize;
        if place >= Self::ALL.len() {
            return None;
        }
        let (own, known) = Self::ALL[place];
        if name.eq_ignore_ascii_case(own.as_bytes()) {
            Some(known)
        } else {
            None
        }
    }
}

const fn slot(name: &[u8], factor: usize) -> usize {
    let last = name[name.len() - 1] | b' ';
    (name.len() * factor + last as usize) % SLOTS
}

const fn is_apart(factor: usize) -> bool {
    let mut seen = 0u64;
    let mut at = 0;
    while at < Known::ALL.len() {
        let bit = 1 << slot(Known::ALL[at].0.as_bytes(), factor);
        if seen & bit != 0 {
            return false;
        }
        seen |= bit;
        at += 1;
    }
    true
}
