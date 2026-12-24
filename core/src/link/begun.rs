/// what a page has begun, by the code that its peer was told
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Begun {
    Pipe = 101,
    Parts = 200,
}
