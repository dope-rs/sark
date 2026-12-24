use crate::request;
use std::{error, fmt, string};

const HEAD: usize = 8 << 10;
const MARK: usize = 70;

enum State {
    Start,
    Open,
    Between,
    Over,
}

pub struct Multipart {
    mark: Vec<u8>,
    state: State,
}

#[derive(Debug, Eq, PartialEq)]
pub struct Part {
    pub name: String,
    pub file_name: Option<String>,
    pub content_type: Option<String>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Next {
    More,
    Pass(usize),
    Part(Part, usize),
    End,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Piece {
    More,
    Bytes(usize),
    End(usize),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Broken {
    Boundary,
    Head,
    Long,
    Name,
    Text,
}

impl fmt::Display for Broken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Boundary => "the form is broken behind a boundary",
            Self::Head => "the head of a part of the form is broken",
            Self::Long => "the head of a part of the form is too long",
            Self::Name => "a part of the form has no name",
            Self::Text => "the head of a part of the form is not UTF-8",
        })
    }
}

impl error::Error for Broken {}

impl From<string::FromUtf8Error> for Broken {
    fn from(_: string::FromUtf8Error) -> Self {
        Self::Text
    }
}

fn find(input: &[u8], mark: &[u8]) -> Result<usize, usize> {
    let mut at = 0;
    while let Some(next) = input[at..].iter().position(|byte| *byte == mark[0]) {
        at += next;
        let rest = &input[at..];
        if rest.starts_with(mark) {
            return Ok(at);
        }
        if mark.starts_with(rest) {
            return Err(at);
        }
        at += 1;
    }
    Err(input.len())
}

struct Params<'a>(&'a [u8]);

impl<'a> Iterator for Params<'a> {
    type Item = (&'a [u8], Vec<u8>);

    fn next(&mut self) -> Option<Self::Item> {
        let (name, rest) = request::Part::cut(self.0.trim_ascii_start().strip_prefix(b";")?, b'=');
        let rest = rest.strip_prefix(b"=")?;
        let mut value = Vec::new();
        self.0 = if let Some(mut text) = rest.strip_prefix(b"\"") {
            loop {
                text = match text {
                    [b'"', rest @ ..] => break rest,
                    [b'\\', byte @ (b'"' | b'\\'), rest @ ..] | [byte, rest @ ..] => {
                        value.push(*byte);
                        rest
                    }
                    [] => return None,
                };
            }
        } else {
            let (text, rest) = request::Part::cut(rest, b';');
            value.extend(text.trim_ascii());
            rest
        };
        Some((name.trim_ascii(), value))
    }
}

impl Part {
    fn read(head: &[u8]) -> Result<Self, Broken> {
        let (mut name, mut file, mut media) = (None, None, None);
        for line in head.split(|byte| *byte == b'\n') {
            let line = line.trim_ascii();
            if line.is_empty() {
                continue;
            }
            let (key, value) = request::Part::cut(line, b':');
            let value = value.strip_prefix(b":").ok_or(Broken::Head)?.trim_ascii();
            if key.eq_ignore_ascii_case(b"content-type") {
                media = Some(String::from_utf8(value.into())?);
            } else if key.eq_ignore_ascii_case(b"content-disposition") {
                let (kind, params) = request::Part::cut(value, b';');
                if !kind.trim_ascii().eq_ignore_ascii_case(b"form-data") {
                    return Err(Broken::Head);
                }
                for (key, value) in Params(params) {
                    if key.eq_ignore_ascii_case(b"name") {
                        name = Some(String::from_utf8(value)?);
                    } else if key.eq_ignore_ascii_case(b"filename") {
                        file = Some(String::from_utf8(value)?);
                    }
                }
            }
        }
        Ok(Self {
            name: name.ok_or(Broken::Name)?,
            file_name: file,
            content_type: media,
        })
    }
}

impl Multipart {
    pub fn new(media: &[u8]) -> Option<Self> {
        let (kind, params) = request::Part::cut(media, b';');
        if !kind
            .trim_ascii()
            .eq_ignore_ascii_case(b"multipart/form-data")
        {
            return None;
        }
        let mut params = Params(params);
        let (_, text) = params.find(|(key, _value)| key.eq_ignore_ascii_case(b"boundary"))?;
        (1..=MARK).contains(&text.len()).then(|| Self {
            mark: [b"\r\n--", text.as_slice()].concat(),
            state: State::Start,
        })
    }

    pub fn next(&mut self, input: &[u8]) -> Result<Next, Broken> {
        let mark = match self.state {
            State::Over => return Ok(Next::End),
            State::Between => return self.head(input),
            State::Start => &self.mark[2..],
            State::Open => &self.mark,
        };
        Ok(match find(input, mark) {
            Ok(at) => {
                let size = at + mark.len();
                self.state = State::Between;
                Next::Pass(size)
            }
            Err(0) => Next::More,
            Err(size) => Next::Pass(size),
        })
    }

    fn head(&mut self, input: &[u8]) -> Result<Next, Broken> {
        if input.starts_with(b"--") {
            self.state = State::Over;
            return Ok(Next::End);
        }
        let Ok(end) = find(input, b"\r\n\r\n") else {
            return if input.len() > HEAD {
                Err(Broken::Long)
            } else {
                Ok(Next::More)
            };
        };
        let (blank, head) = request::Part::cut(&input[..end], b'\r');
        if !blank.trim_ascii().is_empty() {
            return Err(Broken::Boundary);
        }
        let part = Part::read(head)?;
        self.state = State::Open;
        Ok(Next::Part(part, end + 4))
    }

    pub fn piece(&mut self, input: &[u8]) -> Piece {
        if !matches!(self.state, State::Open) {
            return Piece::End(0);
        }
        match find(input, &self.mark) {
            Ok(0) => {
                self.state = State::Between;
                Piece::End(self.mark.len())
            }
            Err(0) => Piece::More,
            Ok(size) | Err(size) => Piece::Bytes(size),
        }
    }
}
