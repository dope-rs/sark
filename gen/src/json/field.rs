use crate::json::{rules, word};

pub(super) struct Field<'a> {
    pub(super) id: &'a syn::Ident,
    pub(super) ty: &'a syn::Type,
    pub(super) name: String,
    pub(super) null: bool,
    kind: Kind,
}

enum Kind {
    Plain(Member),
    Omit(Member),
    Group,
    Word,
}

struct Member {
    more: Vec<String>,
    missing: Missing,
    bytes: Option<syn::Expr>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Missing {
    Type,
    Default,
    Never,
}

impl<'a> Field<'a> {
    /// ```compile_fail
    /// #[derive(sark::Decode)]
    /// struct Page { size: i64 }
    /// #[derive(sark::Decode)]
    /// struct List { #[json(flatten, name = "page")] page: Page }
    /// ```
    /// ```compile_fail
    /// #[derive(sark::Decode)]
    /// struct List { #[json(default, missing = false)] size: i64 }
    /// ```
    fn parse(rules: &rules::Rules, field: &'a syn::Field) -> syn::Result<Self> {
        use crate::json::rules::attrs;
        let Some(id) = &field.ident else {
            return Err(syn::Error::new_spanned(field, "expected a named field"));
        };
        let mut names = Vec::new();
        let (mut omit, mut flat, mut null) = (false, false, true);
        let mut missing = Missing::Type;
        let mut bytes = None;
        let mut seen = Vec::new();
        for attr in attrs(&field.attrs) {
            attr.parse_nested_meta(|meta| {
                use crate::item::once;
                if meta.path.is_ident("name") {
                    use crate::json::rules::call;
                    use syn::LitStr;
                    let name: LitStr = meta.value()?.parse()?;
                    return call(&mut names, name.value(), &name);
                }
                match once(&meta, &mut seen)?.as_str() {
                    "omit" => omit = true,
                    "flatten" => flat = true,
                    "bytes" => bytes = Some(meta.value()?.parse()?),
                    "default" | "missing" if missing != Missing::Type => {
                        return Err(meta.error("expected one of `default` and `missing = false`"));
                    }
                    "default" => missing = Missing::Default,
                    word @ ("null" | "missing") => {
                        use syn::LitBool;
                        if meta.value()?.parse::<LitBool>()?.value {
                            return Err(meta.error("expected `false` for `null` or `missing`"));
                        }
                        if word == "null" {
                            null = false;
                        } else {
                            missing = Missing::Never;
                        }
                    }
                    _ => {
                        use crate::json::rules::unknown;
                        return Err(unknown(&meta.path));
                    }
                }
                Ok(())
            })?;
        }
        let (name, kind) = if flat {
            if seen.len() > 1 || !names.is_empty() {
                return Err(syn::Error::new_spanned(
                    id,
                    "expected `flatten` alone: the members have their options in their own type",
                ));
            }
            (String::new(), Kind::Group)
        } else {
            let mut names = names.into_iter();
            let name = names.next().unwrap_or_else(|| rules.case.spell(id));
            let member = Member {
                more: names.collect(),
                missing,
                bytes,
            };
            (
                name,
                if omit {
                    Kind::Omit(member)
                } else {
                    Kind::Plain(member)
                },
            )
        };
        Ok(Self {
            id,
            ty: &field.ty,
            name,
            null,
            kind,
        })
    }

    pub(super) fn fields(rules: &rules::Rules, fields: &'a syn::Fields) -> syn::Result<Vec<Self>> {
        let mut result = Vec::new();
        for field in fields {
            let part = Self::parse(rules, field)?;
            if part.names().any(|name| {
                rules.tag.as_ref() == Some(name)
                    || rules.check.contains(name)
                    || result
                        .iter()
                        .any(|old: &Self| old.names().any(|old| old == name))
            }) {
                return Err(syn::Error::new_spanned(part.id, "duplicate json member"));
            }
            result.push(part);
        }
        Ok(result)
    }

    pub(super) fn word(word: &'a word::Word) -> Self {
        Self {
            id: &word.id,
            ty: &word.ty,
            name: word.tag.clone(),
            null: true,
            kind: Kind::Word,
        }
    }

    pub(super) fn is_flat(&self) -> bool {
        matches!(self.kind, Kind::Group)
    }

    pub(super) fn is_omit(&self) -> bool {
        matches!(self.kind, Kind::Omit(_))
    }

    pub(super) fn is_word(&self) -> bool {
        matches!(self.kind, Kind::Word)
    }

    pub(super) fn is_sure(&self) -> bool {
        matches!(self.kind, Kind::Plain(_))
    }

    pub(super) fn missing(&self) -> Missing {
        match &self.kind {
            Kind::Plain(member) | Kind::Omit(member) => member.missing,
            Kind::Group | Kind::Word => Missing::Type,
        }
    }

    pub(super) fn bytes(&self) -> Option<&syn::Expr> {
        match &self.kind {
            Kind::Plain(member) | Kind::Omit(member) => member.bytes.as_ref(),
            _ => None,
        }
    }

    pub(super) fn more(&self) -> &[String] {
        match &self.kind {
            Kind::Plain(member) | Kind::Omit(member) => &member.more,
            _ => &[],
        }
    }

    pub(super) fn names(&self) -> impl Iterator<Item = &String> {
        let own = (!self.is_flat()).then_some(&self.name);
        own.into_iter().chain(self.more())
    }
}
