pub const MAX_SECONDS: u64 = u64::MAX / 1_000_000_000;

pub const CASES: [(u64, &[u8; 29]); 4] = [
    (0, b"Thu, 01 Jan 1970 00:00:00 GMT"),
    (951_782_400, b"Tue, 29 Feb 2000 00:00:00 GMT"),
    (2_147_483_647, b"Tue, 19 Jan 2038 03:14:07 GMT"),
    (253_402_300_799, b"Fri, 31 Dec 9999 23:59:59 GMT"),
];

pub const WEEKDAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
pub const MONTHS: [(&str, u8); 12] = [
    ("Jan", 31),
    ("Feb", 28),
    ("Mar", 31),
    ("Apr", 30),
    ("May", 31),
    ("Jun", 30),
    ("Jul", 31),
    ("Aug", 31),
    ("Sep", 30),
    ("Oct", 31),
    ("Nov", 30),
    ("Dec", 31),
];
