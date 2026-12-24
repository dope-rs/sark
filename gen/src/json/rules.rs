use crate::style;

#[derive(Default)]
pub(super) struct Rules {
    pub(super) strict: bool,
    pub(super) case: style::Style,
    pub(super) arms: Option<style::Style>,
    pub(super) tag: Option<String>,
    pub(super) name: Option<syn::LitStr>,
    pub(super) check: Vec<String>,
}

pub(super) fn attrs(attrs: &[syn::Attribute]) -> impl Iterator<Item = &syn::Attribute> {
    attrs.iter().filter(|attr| attr.path().is_ident("json"))
}

pub(super) fn unknown(path: &syn::Path) -> syn::Error {
    syn::Error::new_spanned(
        &path.segments,
        format!("unsupported json attribute `{}`", quote::quote!(#path)),
    )
}

pub(super) fn call(
    names: &mut Vec<String>,
    name: String,
    at: &impl quote::ToTokens,
) -> syn::Result<()> {
    if names.contains(&name) {
        return Err(syn::Error::new_spanned(at, "duplicate json name"));
    }
    names.push(name);
    Ok(())
}

impl Rules {
    /// ```
    /// #[derive(sark::Decode)]
    /// #[json(tag = "kind", case = "camelCase", arms = "kebab-case", strict)]
    /// enum Shape { LongLine { half_width: i64 }, #[json(other)] Rest }
    /// ```
    /// ```compile_fail
    /// #[derive(sark::Decode)]
    /// #[json(validate(full_text: String), case = "camelCase")]
    /// struct User { first_name: String }
    /// ```
    pub(super) fn parse(item: &syn::DeriveInput) -> syn::Result<Self> {
        let mut rules = Self::default();
        let mut seen = Vec::new();
        for attr in attrs(&item.attrs) {
            attr.parse_nested_meta(|meta| {
                use crate::item::once;
                match once(&meta, &mut seen)?.as_str() {
                    "strict" => rules.strict = true,
                    "case" if !rules.check.is_empty() => {
                        return Err(meta.error("expected `case` in front of `validate`"));
                    }
                    "case" => rules.case = style::Style::read(&meta.value()?.parse()?)?,
                    "arms" => rules.arms = Some(style::Style::read(&meta.value()?.parse()?)?),
                    "tag" => rules.tag = Some(meta.value()?.parse::<syn::LitStr>()?.value()),
                    "name" => rules.name = Some(meta.value()?.parse()?),
                    "validate" => meta.parse_nested_meta(|entry| {
                        use syn::Token;
                        let Some(id) = entry.path.get_ident() else {
                            return Err(entry.error("expected name: String"));
                        };
                        entry.input.parse::<Token![:]>()?;
                        let ty: syn::Ident = entry.input.parse()?;
                        if ty != "String" {
                            return Err(entry.error("expected name: String"));
                        }
                        call(&mut rules.check, rules.case.spell(id), id)
                    })?,
                    _ => return Err(unknown(&meta.path)),
                }
                Ok(())
            })?;
        }
        rules.fits(&item.data, &seen)?;
        Ok(rules)
    }

    /// is every option one that this kind of type has a use for
    ///
    /// ```compile_fail
    /// #[derive(sark::Decode)]
    /// #[json(case = "camelCase")]
    /// struct Name(String);
    /// ```
    /// ```compile_fail
    /// #[derive(sark::Decode)]
    /// #[json(arms = "camelCase")]
    /// struct User { first_name: String }
    /// ```
    /// ```compile_fail
    /// #[derive(sark::Decode)]
    /// #[json(strict)]
    /// enum Kind { Small, Large }
    /// ```
    fn fits(&self, data: &syn::Data, seen: &[syn::Ident]) -> syn::Result<()> {
        use crate::item::single;
        let (known, why): (&[&str], _) = match data {
            syn::Data::Struct(data) if single(&data.fields).is_some() => (
                &[],
                "a newtype has the JSON of its field, whose type takes the options",
            ),
            syn::Data::Struct(_) => (
                &["strict", "case", "tag", "name", "validate"],
                "a struct has no arms, `case` spells its members",
            ),
            _ if self.tag.is_some() => return Ok(()),
            _ if self.arms.is_some() => (
                &["arms", "name"],
                "without `tag` there are no members, `arms` is enough",
            ),
            _ => (&["case", "name"], "without `tag` there are no members"),
        };
        match seen
            .iter()
            .find(|word| !known.iter().any(|known| word == known))
        {
            Some(word) => Err(syn::Error::new(
                word.span(),
                format!("unused `{word}`: {why}"),
            )),
            None => Ok(()),
        }
    }
}
