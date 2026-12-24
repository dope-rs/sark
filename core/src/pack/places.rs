/// the place of each status in a table of rows, counted from one, nought where the table has none
#[derive(Debug)]
pub struct Places([u8; 1 << 10]);

impl Places {
    pub const fn new(rows: &[(&[u8], &[u8])]) -> Self {
        let mut places = [0; 1 << 10];
        let mut at = 0;
        while at < rows.len() {
            if let (b":status", [a, b, c]) = rows[at] {
                let code = *a as usize * 100 + *b as usize * 10 + *c as usize - b'0' as usize * 111;
                places[code] = at as u8 + 1;
            }
            at += 1;
        }
        Self(places)
    }

    pub const fn find(&self, status: crate::Status) -> Option<u8> {
        self.0[status.code().get() as usize % (1 << 10)].checked_sub(1)
    }
}
