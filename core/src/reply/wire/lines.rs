use crate::reply;

/// writes fields of a head as its wire wants them
pub struct Lines<'a, 'w> {
    pub(crate) wire: reply::Wire,
    out: &'a mut reply::Sheet<'w>,
    aside: Option<&'a mut Option<&'static reply::Line>>,
}

impl<'a, 'w> Lines<'a, 'w> {
    pub const fn new(wire: reply::Wire, out: &'a mut reply::Sheet<'w>) -> Self {
        Self {
            wire,
            out,
            aside: None,
        }
    }

    pub const fn aside(self, line: &'a mut Option<&'static reply::Line>) -> Self {
        Self {
            aside: Some(line),
            ..self
        }
    }

    #[inline(always)]
    pub fn line(&mut self, line: &'static reply::Line) {
        if let Some(aside) = &mut self.aside
            && aside.is_none()
        {
            **aside = Some(line);
        } else {
            self.out.run(line.on(self.wire));
        }
    }

    pub(crate) fn text(&mut self, lines: &[u8]) {
        self.out.run(lines);
    }

    #[inline(always)]
    pub fn field<V: reply::Value + ?Sized>(&mut self, field: &'static reply::Field, value: &V) {
        let name = field.on(self.wire);
        if !name.is_empty() && !value.is_absent() {
            let at = self.out.size();
            self.out.run(name);
            if V::SECRET {
                let first = &mut self.out.text()[at];
                *first = self.wire.never(*first);
            }
            self.value(value);
        }
    }

    #[inline(always)]
    pub(crate) fn spelled(&mut self, lines: &[Vec<u8>; 3]) {
        self.text(&lines[self.wire as usize]);
    }

    /// the value of a field whose name stands there
    #[inline(always)]
    pub fn value(&mut self, value: &(impl reply::Value + ?Sized)) {
        let is_one = self.wire == reply::Wire::One;
        if !is_one {
            self.out.run([0]);
        }
        let start = self.out.size();
        self.out.value(value);
        if is_one {
            self.out.run("\r\n");
            return;
        }
        let end = self.out.size();
        let size = end - start;
        if let Some(rest) = size.checked_sub(127) {
            use crate::pack::Integer;
            Integer::rest(rest, self.out);
            let count = self.out.size() - end;
            self.out.text()[start..].rotate_right(count);
        }
        self.out.text()[start - 1] = size.min(127) as u8;
    }
}
