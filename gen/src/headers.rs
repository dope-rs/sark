use crate::paths;

/// ```compile_fail
/// #[derive(sark::Headers)]
/// #[header("x-id")]
/// struct Trace { id: String }
/// ```
pub(super) fn derive(item: syn::DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    use crate::item::{fields, file, held, lifetime, stray};
    stray(&item.attrs, "header", "a field")?;
    let root = paths::sark()?;
    let req = quote::quote!(#root::request);
    let life = lifetime(&item)?;
    let id = &item.ident;
    let (head, args, _) = item.generics.split_for_impl();
    let mut read = item.generics.clone();
    let mut says = item.generics.clone();
    let mut kinds = Vec::new();
    let mut names = proc_macro2::TokenStream::new();
    let mut write = proc_macro2::TokenStream::new();
    let mut build = proc_macro2::TokenStream::new();
    let mut lines = Vec::new();
    let mut slots = quote::quote!(__slots);
    for (i, field) in fields(&item)?.enumerate() {
        use crate::item::name;
        use quote::format_ident;
        use syn::parse_quote;
        let (key, field) = field?;
        let name = if let Some(name) = name(&field.attrs, "header")? {
            name.to_ascii_lowercase()
        } else {
            use syn::ext::IdentExt as _;
            key.unraw()
                .to_string()
                .to_ascii_lowercase()
                .replace('_', "-")
        };
        let slot = format_ident!("__NAME{}", i);
        let ty = &field.ty;
        let kind = format_ident!("__M{}", i);
        read.make_where_clause()
            .predicates
            .push(parse_quote!(#ty: #req::Param<#life, #kind>));
        says.make_where_clause()
            .predicates
            .push(parse_quote!(for<'__say> #ty: #root::reply::Value));
        kinds.push(kind.clone());
        names.extend(
            quote::quote!(const #slot: #root::head::Name = #root::head::Name::answer(#name);),
        );
        write.extend(quote::quote! {
            __lines.field(const { &#root::reply::Field::new(#slot) }, &self.#key);
        });
        lines.push((quote::quote!(#slot), quote::quote!(#ty)));
        build.extend(quote::quote! {
            #key: #slots.0.take::<#life, #kind>().map_err(|cause| #req::Wrong { name: #name, cause })?,
        });
        slots = quote::quote!(#slots.1);
    }
    let file = file(&root, &life, &lines, &quote::quote!(Silent as _,));
    let held = held(&root, !item.generics.params.is_empty());
    let bounds = &read.where_clause;
    let says = &says.where_clause;
    Ok(quote::quote! {
        const _: () = {
            #names
            impl #head #root::reply::Headers for #id #args #says {
                #[inline(always)]
                fn write(&self, __lines: &mut #root::reply::Lines<'_, '_>) { #write }
            }
            impl<#life> #root::head::Fields<#life> for #id #args {
                const NUMBERS: bool = true;
                #held
                #file
            }
            impl<#life, #(#kinds),*> #req::Argument<#life, (#(#kinds,)*)> for #id #args #bounds {
                fn take(_: &#req::Request<#life>, __slots: Self::Slots) -> ::std::result::Result<Self, #root::Refusal> {
                    Ok(Self { #build })
                }
            }
        };
    })
}

pub(super) fn header(name: syn::LitStr) -> syn::Result<proc_macro2::TokenStream> {
    let root = paths::sark()?;
    let name = name.value().to_ascii_lowercase();
    Ok(quote::quote!(const { #root::head::Name::new(#name) }))
}
