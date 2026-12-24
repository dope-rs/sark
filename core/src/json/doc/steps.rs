use crate::json::doc::misfit;
use std::borrow;

/// the steps of a path as RFC 6901 writes it, one after the other
pub(super) struct Steps<'p> {
    path: &'p str,
    /// where the slash of the next one stands
    at: usize,
}

pub(super) struct Step<'p> {
    pub(super) name: borrow::Cow<'p, str>,
    /// the path up to here
    pub(super) path: &'p str,
}

impl<'p> Steps<'p> {
    pub(super) fn new(path: &'p str) -> Result<Self, misfit::Stop<'p>> {
        if path.is_empty() || path.starts_with('/') {
            Ok(Self { path, at: 0 })
        } else {
            Err((path, misfit::Why::Slash))
        }
    }

    pub(super) const fn is_over(&self) -> bool {
        self.at == self.path.len()
    }

    pub(super) fn next(&mut self) -> Result<Option<Step<'p>>, misfit::Stop<'p>> {
        let Some(rest) = self.path.get(self.at + 1..) else {
            return Ok(None);
        };
        let name = rest.split('/').next().unwrap_or_default();
        self.at += 1 + name.len();
        let path = &self.path[..self.at];
        match plain(name) {
            Some(name) => Ok(Some(Step { name, path })),
            None => Err((path, misfit::Why::Tilde)),
        }
    }
}

/// `~1` stands for a slash and `~0` for a tilde
fn plain(name: &str) -> Option<borrow::Cow<'_, str>> {
    let Some((front, rest)) = name.split_once('~') else {
        return Some(name.into());
    };
    let mut plain = front.to_owned();
    for part in rest.split('~') {
        let (sign, letters) = match part.strip_prefix('0') {
            Some(letters) => ('~', letters),
            None => ('/', part.strip_prefix('1')?),
        };
        plain.push(sign);
        plain.push_str(letters);
    }
    Some(plain.into())
}

/// a place in a list: figures alone, and no zero in front of others
pub(super) fn index(name: &str) -> Option<usize> {
    let is_plain = name.bytes().all(|byte| byte.is_ascii_digit());
    if is_plain && (name == "0" || !name.starts_with('0')) {
        name.parse().ok()
    } else {
        None
    }
}
