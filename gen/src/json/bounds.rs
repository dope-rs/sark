use crate::json::field;

pub(super) fn used(args: &syn::Generics) -> proc_macro2::TokenStream {
    let lives = args.lifetimes().map(|life| &life.lifetime);
    let names = args.params.iter().filter_map(|param| match param {
        syn::GenericParam::Lifetime(_) => None,
        syn::GenericParam::Type(ty) => Some(&ty.ident),
        syn::GenericParam::Const(value) => Some(&value.ident),
    });
    quote::quote!('__s, #(#lives,)* #(#names,)*)
}

pub(super) fn local(own: &syn::Generics, fields: &[field::Field<'_>]) -> syn::Generics {
    let kinds = fields.iter().map(|field| field.ty);
    let kinds = quote::quote!(#(#kinds,)*);
    let mut used = syn::Generics::default();
    for param in &own.params {
        let name = match param {
            syn::GenericParam::Lifetime(param) => &param.lifetime.ident,
            syn::GenericParam::Type(param) => &param.ident,
            syn::GenericParam::Const(param) => &param.ident,
        };
        if crate::is_in(kinds.clone(), &name.to_string()) {
            used.params.push(param.clone());
        }
    }
    used
}

pub(super) fn defaults(fields: &[field::Field<'_>], args: &mut syn::Generics) {
    use crate::json::field::Missing;
    let types = fields
        .iter()
        .filter(|field| field.missing() == Missing::Default);
    let wants = types.map(|field| -> syn::WherePredicate {
        let ty = field.ty;
        syn::parse_quote!(#ty: ::std::default::Default)
    });
    args.make_where_clause().predicates.extend(wants);
}

pub(super) fn flattens(
    group: &proc_macro2::TokenStream,
    fields: &[field::Field<'_>],
    own: &syn::Generics,
    args: &mut syn::Generics,
) {
    let names: Vec<_> = own
        .type_params()
        .map(|param| param.ident.to_string())
        .collect();
    for field in fields.iter().filter(|field| field.is_flat()) {
        let ty = field.ty;
        if names
            .iter()
            .any(|name| crate::is_in(quote::quote!(#ty), name))
        {
            let want: syn::WherePredicate = syn::parse_quote!(#ty: #group);
            args.make_where_clause().predicates.push(want);
        }
    }
}

pub(super) fn reads(root: &proc_macro2::TokenStream, args: &mut syn::Generics) {
    let lives: Vec<_> = args.lifetimes().map(|life| life.lifetime.clone()).collect();
    for ty in args.type_params_mut() {
        ty.bounds.push(syn::parse_quote!(#root::Decode<'__json>));
    }
    args.params.insert(0, syn::parse_quote!('__json));
    let wants = lives
        .iter()
        .map(|life| -> syn::WherePredicate { syn::parse_quote!('__json: #life) });
    args.make_where_clause().predicates.extend(wants);
}
