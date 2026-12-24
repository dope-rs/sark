mod bounds;
mod case;
mod field;
mod read;
mod rules;
mod word;
mod write;

enum Shape<'a> {
    One(&'a syn::Type),
    Record(Vec<field::Field<'a>>),
    Cases(Vec<case::Case<'a>>),
}

fn shape<'a>(
    item: &'a syn::DeriveInput,
    rules: &rules::Rules,
    word: Option<&'a word::Word>,
) -> syn::Result<Shape<'a>> {
    use syn::{Data, Error, Fields};
    let id = &item.ident;
    match &item.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(_) => {
                let mut fields = field::Field::fields(rules, &data.fields)?;
                if let Some(word) = word {
                    if fields
                        .iter()
                        .any(|field| field.names().any(|name| *name == word.tag))
                    {
                        return Err(Error::new_spanned(id, "duplicate json member"));
                    }
                    fields.insert(0, field::Field::word(word));
                }
                Ok(Shape::Record(fields))
            }
            fields => {
                use crate::item::{single, stray};
                let field = single(fields)
                    .ok_or_else(|| Error::new_spanned(id, "expected named fields or a newtype"))?;
                stray(&field.attrs, "json", "the type of the field")?;
                Ok(Shape::One(&field.ty))
            }
        },
        Data::Enum(data) => Ok(Shape::Cases(case::Case::cases(rules, id, data)?)),
        Data::Union(_) => Err(Error::new_spanned(
            id,
            "expected a struct or enum for json, found a union",
        )),
    }
}

pub(super) fn derive(item: syn::DeriveInput, read: bool) -> syn::Result<proc_macro2::TokenStream> {
    use crate::paths;
    let root = paths::sark()?;
    let mut rules = rules::Rules::parse(&item)?;
    let word = word::Word::parse(&root, &item, &mut rules)?;
    let shape = shape(&item, &rules, word.as_ref())?;
    let id = &item.ident;
    let (_, params, _) = item.generics.split_for_impl();
    let target = quote::quote!(#id #params);
    let mut beside = proc_macro2::TokenStream::new();
    if let (Shape::Record(_), Some(word)) = (&shape, &word) {
        beside.extend(word.code.clone());
    }
    let code = if read {
        use crate::json::read::decode;
        decode::write(&item, &root, &target, &rules, shape, beside)?
    } else {
        use crate::json::write::encode;
        encode::write(&item, &root, &target, &rules, shape, beside)
    };
    Ok(if word.is_some() {
        quote::quote!(const _: () = { #code };)
    } else {
        code
    })
}
