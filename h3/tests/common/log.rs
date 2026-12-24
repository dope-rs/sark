#[derive(Default)]
pub(crate) struct Log {
    pub control: Vec<u8>,
    pub routes: u32,
    pub calls: u32,
    pub resets: Vec<(u64, u64)>,
    pub stops: Vec<(u64, u64)>,
    pub closed: Option<u64>,
    pub replies: Vec<Vec<u8>>,
    /// each stream that has ended, and how many milliseconds behind its first step
    pub ended: Vec<(u64, u64)>,
}

impl Log {
    /// the body of a whole answer, which came in one frame
    pub(crate) fn reply(&self, stream: usize, status: u16) -> Vec<u8> {
        use dope_test::http3::Answer;
        let is_over = self.ended.iter().any(|end| end.0 == stream as u64);
        assert!(is_over, "{:?} {:?}", self.closed, self.resets);
        let answer = Answer::read(&self.replies[stream / 4]).expect("answer");
        assert_eq!(answer.status, status);
        assert!(answer.parts.len() < 2, "{answer:?}");
        answer.parts.concat()
    }
}
