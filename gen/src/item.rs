use syn::meta;

pub(super) fn lifetime(item: &syn::DeriveInput) -> syn::Result<syn::Lifetime> {
    use syn::{GenericParam, parse_quote};
    let mut params = item.generics.params.iter();
    match (params.next(), params.next()) {
        (None, _) => Ok(parse_quote!('__req)),
        (Some(GenericParam::Lifetime(param)), None) => Ok(param.lifetime.clone()),
        _ => Err(syn::Error::new_spanned(
            &item.generics,
            "expected at most one lifetime",
        )),
    }
}

pub(super) fn held(root: &proc_macro2::TokenStream, borrows: bool) -> proc_macro2::TokenStream {
    if borrows {
        quote::quote!(type Held = #root::head::Reads;)
    } else {
        quote::quote!(type Held = #root::head::Own<Self::Slots>;)
    }
}

pub(super) fn fields(
    item: &syn::DeriveInput,
) -> syn::Result<impl Iterator<Item = syn::Result<(&syn::Ident, &syn::Field)>>> {
    use syn::Data;
    if let Data::Struct(data) = &item.data
        && let syn::Fields::Named(fields) = &data.fields
    {
        return Ok(fields.named.iter().map(|field| {
            let key = field
                .ident
                .as_ref()
                .ok_or_else(|| syn::Error::new_spanned(field, "expected a named field"))?;
            Ok((key, field))
        }));
    }
    Err(syn::Error::new_spanned(
        &item.ident,
        "expected a struct with named fields",
    ))
}

/// the word of an option, said once
///
/// ```compile_fail
/// #[derive(sark::Decode)]
/// #[json(case = "camelCase", case = "kebab-case")]
/// struct User { first_name: String }
/// ```
pub(super) fn once(
    meta: &meta::ParseNestedMeta<'_>,
    seen: &mut Vec<syn::Ident>,
) -> syn::Result<String> {
    let word = meta.path.require_ident()?;
    if seen.contains(word) {
        return Err(meta.error(format!("expected `{word}` once")));
    }
    seen.push(word.clone());
    Ok(word.to_string())
}

/// an attribute that nobody reads where it stands
pub(super) fn stray(attrs: &[syn::Attribute], key: &str, place: &str) -> syn::Result<()> {
    match attrs.iter().find(|attr| attr.path().is_ident(key)) {
        Some(attr) => Err(syn::Error::new_spanned(
            attr,
            format!("expected #[{key}] on {place}"),
        )),
        None => Ok(()),
    }
}

pub(super) fn single(fields: &syn::Fields) -> Option<&syn::Field> {
    match fields {
        syn::Fields::Unnamed(fields) if fields.unnamed.len() == 1 => fields.unnamed.first(),
        _ => None,
    }
}

pub(super) fn traits(
    req: &proc_macro2::TokenStream,
    extra: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    quote::quote!(use #req::{Digits as _, Letters as _ #extra};)
}

pub(super) fn name(attrs: &[syn::Attribute], key: &str) -> syn::Result<Option<String>> {
    use syn::LitStr;
    let mut attrs = attrs.iter().filter(|attr| attr.path().is_ident(key));
    let Some(attr) = attrs.next() else {
        return Ok(None);
    };
    if let Some(extra) = attrs.next() {
        return Err(syn::Error::new_spanned(
            extra,
            format!("duplicate {key} name"),
        ));
    }
    Ok(Some(attr.parse_args::<LitStr>()?.value()))
}

pub(super) fn file(
    root: &proc_macro2::TokenStream,
    life: &syn::Lifetime,
    lines: &[(proc_macro2::TokenStream, proc_macro2::TokenStream)],
    silent: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let traits = traits(&quote::quote!(#root::request), quote::quote!(, #silent));
    let names = lines.iter().map(|(name, _ty)| name);
    let mut kinds = quote::quote!(());
    for (_, ty) in lines.iter().rev() {
        kinds = quote::quote!((#root::head::Slot<#ty>, #kinds));
    }
    let mut arms = proc_macro2::TokenStream::new();
    let mut place = quote::quote!(__slots);
    for (at, (_, ty)) in lines.iter().enumerate() {
        arms.extend(quote::quote! {
            #at => <#root::request::By::<#ty> as ::std::default::Default>::default()
                .put(&mut #place.0, __text),
        });
        place = quote::quote!(#place.1);
    }
    quote::quote! {
        const NAMES: #root::head::List = #root::head::List::new(&[#(#names),*]);
        type Slots = #kinds;

        #[inline(always)]
        fn file(__slots: &mut Self::Slots, __at: usize, __text: #root::request::Text<#life>) {
            #[allow(unused_imports)]
            #traits
            match __at { #arms _ => {} }
        }
    }
}
