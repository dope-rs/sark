use crate::json::{self, read::tell, rules};

pub(super) enum Arm<'a> {
    Members(Vec<json::field::Field<'a>>),
    Record(&'a syn::Type),
    Other(Option<&'a syn::Type>),
}

pub(super) struct Case<'a> {
    pub(super) id: proc_macro2::TokenStream,
    pub(super) name: String,
    more: Vec<String>,
    pub(super) arm: Arm<'a>,
}

impl<'a> Case<'a> {
    pub(super) fn leaves(&self, leaves: &mut Vec<tell::Leaf>, code: proc_macro2::TokenStream) {
        use crate::json::read::tell::is_plain;
        for name in self.names().filter(|name| is_plain(name)) {
            leaves.push(tell::Leaf {
                text: format!("\"{name}\""),
                code: code.clone(),
            });
        }
    }

    pub(super) fn names(&self) -> impl Iterator<Item = &String> {
        let own = (!matches!(self.arm, Arm::Other(_))).then_some(&self.name);
        own.into_iter().chain(&self.more)
    }

    /// ```compile_fail
    /// #[derive(sark::Decode)]
    /// enum Kind { Small, #[json(other, name = "rest")] Rest(String) }
    /// ```
    /// ```compile_fail
    /// #[derive(sark::Decode)]
    /// struct Card { id: i64 }
    /// #[derive(sark::Decode)]
    /// #[json(tag = "kind")]
    /// enum Way { Card(#[json(name = "card")] Card) }
    /// ```
    /// ```compile_fail
    /// #[derive(sark::Decode)]
    /// struct Card { id: i64 }
    /// #[derive(sark::Decode)]
    /// #[json(tag = "kind", validate(note: String))]
    /// enum Way { Card(Card) }
    /// ```
    fn parse(
        rules: &rules::Rules,
        id: &syn::Ident,
        variant: &'a syn::Variant,
    ) -> syn::Result<Self> {
        use crate::{item::single, json::rules::attrs};
        use syn::Fields;
        let ident = &variant.ident;
        let mut names = Vec::new();
        let mut other = false;
        let mut seen = Vec::new();
        for attr in attrs(&variant.attrs) {
            attr.parse_nested_meta(|meta| {
                use crate::item::once;
                if meta.path.is_ident("name") {
                    use crate::json::rules::call;
                    use syn::LitStr;
                    let name: LitStr = meta.value()?.parse()?;
                    return call(&mut names, name.value(), &name);
                }
                if once(&meta, &mut seen)? != "other" {
                    use crate::json::rules::unknown;
                    return Err(unknown(&meta.path));
                }
                other = true;
                Ok(())
            })?;
        }
        let inner = single(&variant.fields);
        if let Some(field) = inner {
            use crate::item::stray;
            stray(&field.attrs, "json", "the arm or the type of its field")?;
        }
        let inner = inner.map(|field| &field.ty);
        if other && names.len() > usize::from(inner.is_none()) {
            return Err(syn::Error::new_spanned(
                ident,
                "unused `name`: `other` takes every word, and one with a field keeps it",
            ));
        }
        let arm = match (inner, &variant.fields) {
            (_, Fields::Unit) if other => Arm::Other(None),
            (Some(ty), _) if other => Arm::Other(Some(ty)),
            (Some(_), _) if rules.tag.is_some() && !rules.check.is_empty() => {
                return Err(syn::Error::new_spanned(
                    ident,
                    "expected no `validate` over an arm with a type of its own, which has the member itself",
                ));
            }
            (Some(ty), _) if rules.tag.is_some() => Arm::Record(ty),
            (None, Fields::Unit) => Arm::Members(Vec::new()),
            (None, fields) if rules.tag.is_some() && !other => {
                Arm::Members(json::field::Field::fields(rules, fields)?)
            }
            _ if other => {
                return Err(syn::Error::new_spanned(
                    ident,
                    "expected `Other` or `Other(String)` for json other",
                ));
            }
            _ => {
                return Err(syn::Error::new_spanned(
                    ident,
                    "expected a unit variant or json tag",
                ));
            }
        };
        let mut names = names.into_iter();
        let name = names
            .next()
            .unwrap_or_else(|| rules.arms.unwrap_or(rules.case).spell(ident));
        Ok(Self {
            id: quote::quote!(#id::#ident),
            name,
            more: names.collect(),
            arm,
        })
    }

    pub(super) fn cases(
        rules: &rules::Rules,
        id: &syn::Ident,
        data: &'a syn::DataEnum,
    ) -> syn::Result<Vec<Self>> {
        let mut cases = Vec::new();
        for variant in &data.variants {
            let case = Self::parse(rules, id, variant)?;
            if cases
                .iter()
                .any(|old: &Self| case.names().any(|name| old.names().any(|old| old == name)))
            {
                return Err(syn::Error::new_spanned(
                    &variant.ident,
                    "duplicate json name",
                ));
            }
            if matches!(case.arm, Arm::Other(_))
                && cases.iter().any(|old| matches!(old.arm, Arm::Other(_)))
            {
                return Err(syn::Error::new_spanned(
                    &variant.ident,
                    "duplicate json other",
                ));
            }
            cases.push(case);
        }
        Ok(cases)
    }
}
