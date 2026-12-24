use crate::request;
use dope::file::path;

/// as long as the kernel takes a path, its zero aside
const MOST: usize = 4095;

/// the path of a file as a request names it; one that leads elsewhere has no `path`
#[derive(Clone, Debug)]
pub struct Name(Option<path::Own>);

const _: () = assert!(size_of::<Name>() == 64);

impl Name {
    pub(super) fn path(&self) -> Option<path::Relative<'_>> {
        self.0.as_ref().map(path::Own::lend)
    }
}

impl request::Param<'_> for Name {
    fn parse(text: request::Text<'_>) -> Result<Self, request::Invalid> {
        const PLAIN: u128 = path::LETTERS & !(1 << b'%');
        let text = text.raw();
        match path::Relative::read::<PLAIN, false>(text) {
            Ok(name) if text.len() <= MOST => Ok(Self(Some(name.into()))),
            _ => odd(text),
        }
    }
}

/// a name with letters in code, with a dot in front, or none that is ours
#[cold]
fn odd(name: &[u8]) -> Result<Name, request::Invalid> {
    use crate::request::Code;
    use dope::file::path::Error;
    let text = request::Text::new(name, Code::Path).decode()?;
    let slashes = |text: &[u8]| text.iter().filter(|byte| **byte == b'/').count();
    let is_shown = |part: &[u8]| !part.starts_with(b".") || part == b".well-known";
    let is_ours = text.len() <= MOST && slashes(&text) == slashes(name);
    let name = match path::Relative::read::<{ path::LETTERS }, false>(&text) {
        Err(Error::Hidden { .. }) if text.split(|byte| *byte == b'/').all(is_shown) => {
            path::Relative::parse(&text)
        }
        name => name,
    };
    Ok(Name(name.ok().filter(|_name| is_ours).map(Into::into)))
}
