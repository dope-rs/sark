use crate::{
    response::{headers, mode::Mode},
    runtime::paths::Paths,
    types,
};

pub(crate) fn build(
    paths: &Paths,
    mode: Mode,
    mut st: syn::ItemStruct,
) -> syn::Result<proc_macro2::TokenStream> {
    let ns_http = &paths.http;
    let ns_json = &paths.json;
    use syn::{Fields, Type, ext::IdentExt};
    let name = st.ident.clone();
    let declared = headers::status(&st.attrs)?;
    let fixed = headers::statics(&st.attrs)?;
    let has_req = st
        .generics
        .lifetimes()
        .any(|lifetime| lifetime.lifetime.ident.unraw() == "req");
    let has_d = st
        .generics
        .lifetimes()
        .any(|lifetime| lifetime.lifetime.ident.unraw() == "d");
    let mut shape = st.generics.clone();
    if !has_d {
        shape.params.insert(0, syn::parse2(quote::quote!('d))?);
    }
    if !has_req {
        shape.params.insert(0, syn::parse2(quote::quote!('req))?);
    }
    shape
        .make_where_clause()
        .predicates
        .push(syn::parse2(quote::quote!('d: 'req))?);
    let fields = match &mut st.fields {
        Fields::Named(fields) => &mut fields.named,
        Fields::Unnamed(fields) => {
            return Err(syn::Error::new_spanned(
                fields,
                "#[sark_gen::response] requires a struct with named fields",
            ));
        }
        Fields::Unit => {
            return Err(syn::Error::new_spanned(
                st.struct_token,
                "#[sark_gen::response] requires a struct with named fields",
            ));
        }
    };

    let mut status = None::<syn::Ident>;
    let mut body = None;
    let mut vars = Vec::new();
    for field in fields.iter() {
        let ident = field.ident.clone().ok_or_else(|| {
            syn::Error::new(proc_macro2::Span::call_site(), "named field required")
        })?;
        if ident.unraw() == "status" {
            status = Some(ident.clone());
        }
        if ident.unraw() == "body" {
            body = Some((ident.clone(), field.ty.clone()));
        }
        if let Some(header) = headers::name(&field.attrs)? {
            let ty = &field.ty;
            shape
                .make_where_clause()
                .predicates
                .push(syn::parse2(quote::quote!(#ty: #ns_http::field::AsValue))?);
            vars.push((ident.clone(), header));
        }
    }
    let symbols = types::Generics::new(st.generics.clone());
    let [response, v_status, v_fields, v_body, v_sink] =
        symbols.idents(["response", "status", "headers", "body", "sink"]);
    let status = match (status, &declared) {
        (Some(field), None) => quote::quote!(#response.#field),
        (None, Some(_)) => quote::quote!(()),
        (Some(field), Some(_)) => {
            return Err(syn::Error::new_spanned(
                field,
                "#[status(...)] conflicts with `status` field",
            ));
        }
        (None, None) => {
            return Err(syn::Error::new(
                proc_macro2::Span::call_site(),
                "#[sark_gen::response] requires `status` field or #[status(...)]",
            ));
        }
    };
    let (body, body_ty) = body.ok_or_else(|| {
        syn::Error::new(
            proc_macro2::Span::call_site(),
            "#[sark_gen::response] requires `body` field",
        )
    })?;
    let g_sink = symbols.ident("__TRANSACTION");
    let decl = symbols.ident("__DECLARATION");
    let ranges = symbols.ident("__RANGES");
    shape.params.push(syn::parse2(quote::quote!(#decl))?);
    shape.params.push(syn::parse2(
        quote::quote!(#ranges: ::core::marker::Copy + 'd),
    )?);
    let head = headers::build(paths, &name, &vars, &fixed, &response, &symbols);
    st.attrs.retain(|attr| {
        let path = attr.path();
        !path.is_ident("status") && !path.is_ident("header") && !path.is_ident("header_static")
    });
    for field in fields.iter_mut() {
        field.attrs.retain(|attr| !attr.path().is_ident("header"));
    }
    let (src_impl, ty_args, bounds) = st.generics.split_for_impl();
    let view = types::View::new(&body_ty);
    let bound = quote::quote!(#ns_http::o3::buffer::resident::bound);
    let code = if declared.is_some() {
        quote::quote!(Self)
    } else {
        quote::quote!(#ns_http::payload::response::status::Code)
    };
    let constant = declared.map(|value| {
        quote::quote! {
            impl #src_impl #ns_http::payload::response::status::Constant
                for #name #ty_args #bounds
            {
                const CODE: #ns_http::payload::response::status::Code = #value;
            }
        }
    });
    let (method, bound, kind) = match mode {
        Mode::Raw if view.is_fixed() => {
            shape
                .make_where_clause()
                .predicates
                .push(syn::parse2(quote::quote!(#body_ty: 'd))?);
            (
                quote::quote!(statics::<#code, _>),
                quote::quote!(#bound::AtMost<0>),
                quote::quote!(Static),
            )
        }
        Mode::Raw => {
            shape.make_where_clause().predicates.push(syn::parse2(
                quote::quote!(#body_ty: #ns_http::payload::response::Body<'d, #ranges>),
            )?);
            (
                quote::quote!(fixed::<#code, _, _>),
                quote::quote!(#bound::Unbounded),
                quote::quote!(Inline),
            )
        }
        Mode::Json | Mode::Exact => (
            quote::quote!(encoded::<true, #code>),
            quote::quote!(#bound::Unbounded),
            quote::quote!(Inline),
        ),
    };
    let value = quote::quote!(#response.#body);
    let init = match (mode, &body_ty) {
        (Mode::Json, _) => quote::quote!(#ns_json::writing::Body::new(#value)),
        (Mode::Raw, Type::Reference(referent))
            if view.is_slice()
                && referent
                    .lifetime
                    .as_ref()
                    .is_some_and(|lt| lt.ident == "d" || lt.ident == "static") =>
        {
            quote::quote!(#ns_http::payload::fixed::Body::new(#value))
        }
        _ => value,
    };
    let dispatch = quote::quote!(#ns_http::payload::response::dispatch);
    let target = quote::quote!(#name #ty_args);
    let split = quote::quote! {{
        let #response = self;
        (#status, #head, #init)
    }};
    let ns = quote::quote!(#ns_http::payload::response);
    let (impl_def, project, emit) = match (mode, vars.is_empty()) {
        (Mode::Json | Mode::Exact, true) => {
            let encoded = match mode {
                Mode::Json => quote::quote!(#ns_json::writing::Body<#body_ty>),
                _ => quote::quote!(#body_ty),
            };
            let required: syn::WherePredicate =
                syn::parse2(quote::quote!(#encoded: #ns::encoded::Source<true>))?;
            let mut parts = st.generics.clone();
            parts.make_where_clause().predicates.push(required.clone());
            shape.make_where_clause().predicates.push(required);
            let (params, _, clause) = parts.split_for_impl();
            let reply = quote::quote!(#ns::exact::Reply);
            (
                quote::quote! {
                    impl #params #reply for #target #clause {
                        type Status = #code;
                        type Body = #encoded;
                        fn into_parts(self) -> (
                            <Self::Status as #ns::status::Source>::Value,
                            ::core::marker::PhantomData<impl #ns::headers::Fields>,
                            Self::Body,
                        ) { #split }
                    }
                },
                quote::quote! {
                    fn into_exact(self) -> ::core::result::Result<impl #reply, Self> {
                        if <#encoded as #ns::Encode>::MAX_LEN == ::core::primitive::usize::MAX {
                            Err(self)
                        } else {
                            Ok(self)
                        }
                    }
                },
                quote::quote!(#v_sink.exact(self)),
            )
        }
        _ => (
            quote::quote!(),
            quote::quote!(),
            quote::quote! {
                let (#v_status, #v_fields, #v_body) = #split;
                #v_sink.#method(#v_status, #v_fields, #v_body)
            },
        ),
    };
    let (sh_impl, _, sh_where) = shape.split_for_impl();
    let impls = quote::quote! {
        impl #sh_impl
            #dispatch::Emit<'req, 'd, #decl, #ranges> for #target
            #sh_where
        {
            type Kind = #dispatch::Sync;
            type Stream = #dispatch::Never;
            type Bound = #bound;
            const BODY: #ns_http::payload::Kind = #ns_http::payload::Kind::#kind;
            #project

            fn consume<#g_sink>(self, #v_sink: #g_sink) -> #g_sink::Done
            where
                #g_sink: #dispatch::Transaction<'req, 'd, #dispatch::Never, #ranges>,
            {
                #emit
            }
        }
    };

    Ok(quote::quote! {
        #st

        #constant
        #impl_def
        #impls
    })
}
