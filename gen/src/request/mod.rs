use crate::{macros::tokens::local, runtime::paths::Paths};

mod binding;
mod bodies;
mod fields;
mod header;
pub(super) mod mode;
mod params;
mod query;
mod values;

use crate::types;

pub(super) fn build(
    paths: &Paths,
    mode: mode::Mode,
    mut st: syn::ItemStruct,
) -> syn::Result<proc_macro2::TokenStream> {
    let ns_core = &paths.core;
    let ns_http = &paths.http;
    use quote::{format_ident, quote};
    use syn::{Fields, ext::IdentExt, visit::Visit};

    use self::{
        bodies::{Plan, task},
        header::{prefixes, scan},
        values::FieldPlan,
    };
    let [v_auth, v_rqst, v_heads, v_entry, v_id, v_err] = [
        "__sark_authority",
        "request",
        "headers",
        "entry",
        "id",
        "error",
    ]
    .map(local);
    let mode::Mode { ordered, full } = mode;
    let name = st.ident.clone();
    let vis = st.vis.clone();
    let slot = format_ident!("{}HeaderSlot", name);
    let raw_path = format_ident!("{}ParamsRaw", name);
    let headers = format_ident!("{}Headers", name);
    let raw_head = format_ident!("{}HeadersRaw", name);
    let params = format_ident!("{}Params", name);
    let builder = format_ident!("{}TaskBuilder", name);
    let mut body = Plan::from_attrs(&st.attrs)?;
    let json = body.scope(&name);
    let module = format_ident!(
        "{}",
        crate::handler::names::encoded("__SarkRequest", &name)
            .to_string()
            .to_lowercase()
    );
    let mut imports = vec![name.clone()];
    let json_decl = json.as_ref().map(|(name, declaration)| {
        imports.push(name.clone());
        declaration
    });
    let mut symbols = types::Generics::new(st.generics.clone());
    symbols.reserve().visit_item_struct(&st);
    let marker = symbols.ident("__sark_mode");
    let [bytes_param, body_param] = symbols.idents(["__SarkBytes", "__SarkBody"]);
    let v_req = symbols.local("req");
    let v_body = symbols.local("__sark_request_body");
    let mut view_fields = Vec::new();
    let Fields::Named(named) = &mut st.fields else {
        use proc_macro2::Span;

        return Err(syn::Error::new(
            Span::call_site(),
            "#[sark_gen::request] requires a named-field struct",
        ));
    };

    let fields = fields::Fields::collect(&body_param, named, body)?;

    let has_peer = fields.peer.is_some();
    let frame = match has_peer {
        true => quote!(#ns_core::request::frame::proof::Peer),
        false => quote!(#ns_core::request::frame::proof::Maybe),
    };
    let ref_peer = if has_peer {
        Some(quote! {
            use #ns_core::request::frame::raw::Bound;
            let #v_auth = Bound::<#ns_core::request::raw::Parsed<
                #ns_core::request::Head<&'req [::core::primitive::u8], #frame>, Self,
            >>::required(#v_req).get();
        })
    } else {
        None
    };
    let own_peer = if has_peer {
        Some(quote! {
            use #ns_core::request::frame::raw::Bound;
            let #v_auth = Bound::<#ns_core::request::raw::Parsed<
                #ns_core::request::Parts<'d, #frame>, Self,
            >>::required(&#v_rqst).try_get()
                .map_err(#ns_core::route::Input::Retain)?;
        })
    } else {
        None
    };
    let peer_ty = fields.peer.as_ref().map(|(ident, ty)| {
        view_fields.push(quote!(#ident: #v_auth));
        types::retained(ty, paths)
    });
    let binding::Binding {
        declaration: headdecl,
        code: headcode,
        view: read_headers,
        kinds,
        projection,
        wire,
        capture,
    } = binding::build(
        paths,
        &vis,
        &name,
        &headers,
        &raw_head,
        &fields,
        ordered,
        &symbols,
        &mut view_fields,
    )?;
    let (raw_fields, own_head) = if kinds.is_empty() {
        (quote!(()), quote!(()))
    } else {
        imports.extend([raw_head.clone(), headers.clone()]);
        (quote!(#raw_head), quote!(#headers<'d>))
    };
    let fields::Fields {
        headers: head,
        queries,
        paths: captures,
        init: mut own_init,
        body,
        ..
    } = fields;
    own_init.extend(
        head.iter()
            .chain(&queries)
            .enumerate()
            .map(|(index, field)| {
                let name = &field.ident;
                let index = syn::Index::from(index);
                quote!(#name: #v_heads.#index)
            }),
    );

    let (hkinds, qkinds) = kinds.split_at(head.len());
    let headplan = FieldPlan::collect(
        head.iter()
            .zip(hkinds)
            .map(|(field, kind)| (&field.ident, &field.name, *kind)),
    )?;
    let admitted = head.iter().map(|field| {
        let name = syn::LitByteStr::new(field.name.value().as_bytes(), field.name.span());
        quote::quote_spanned! {name.span()=>
            const _: #ns_http::field::Name<&'static [::core::primitive::u8]> =
                #ns_http::field::literal!(#ns_http::field::Name::try_bytes(#name));
        }
    });
    let qplan = FieldPlan::collect(
        queries
            .iter()
            .zip(qkinds)
            .map(|(field, kind)| (&field.ident, &field.name, *kind)),
    )?;
    let captures = captures
        .iter()
        .map(|field| Ok((field, types::View::new(&field.ty).kind()?)))
        .collect::<syn::Result<Vec<_>>>()?;
    let identity = format_ident!("{}Identity", name);
    let mut ids: Vec<proc_macro2::Ident> = (0..head.len())
        .map(|idx| format_ident!("Header{idx}"))
        .chain((0..queries.len()).map(|idx| format_ident!("Query{idx}")))
        .collect();
    for (idx, (_, kind)) in captures.iter().enumerate() {
        match kind {
            types::ValueKind::Bytes => {}
            _ => ids.push(format_ident!("Path{idx}")),
        }
    }
    let (id_def, proof, error) = if ids.is_empty() {
        (
            proc_macro2::TokenStream::new(),
            proc_macro2::TokenStream::new(),
            quote!(::core::convert::Infallible),
        )
    } else {
        imports.push(identity.clone());
        (
            quote! {
                #[derive(::core::clone::Clone, ::core::marker::Copy, ::core::fmt::Debug, ::core::cmp::PartialEq, ::core::cmp::Eq)]
                #vis enum #identity { #( #ids, )* }
            },
            quote! {
                impl #ns_core::route::Fields for #name<'static> {
                    type Identity = #identity;
                }
            },
            quote!(#ns_core::route::Error<#identity>),
        )
    };

    let (hkind, slot_decl, slot_def, himpl) = if head.is_empty() {
        let v_slot = local("slot");
        (
            quote!(#ns_http::request::Discard),
            proc_macro2::TokenStream::new(),
            proc_macro2::TokenStream::new(),
            quote! {
                fn prefix(
                    _: &[::core::primitive::u8],
                ) -> #ns_http::request::Prefix<Self::Header> {
                    #ns_http::request::Prefix::Miss(0)
                }

                fn slice(
                    _: &[::core::primitive::u8],
                ) -> ::core::option::Option<Self::Header> {
                    ::core::option::Option::None
                }

                fn span(
                    _: #ns_http::field::metadata::map::record::Span<'_>,
                ) -> ::core::option::Option<Self::Header> {
                    ::core::option::Option::None
                }

                fn set(
                    _: &mut Self::RawHeaders,
                    #v_slot: Self::Header,
                    _: &[::core::primitive::u8],
                    _: #ns_http::request::span::Span,
                ) -> ::core::result::Result<(), Self::Error> {
                    match #v_slot {}
                }
            },
        )
    } else {
        imports.push(slot.clone());
        let (decl, def, get, spans, set, encoding) =
            headplan.slots(paths, &vis, &slot, &identity);
        let prefix = prefixes::build(paths, &headplan, &slot)?;
        let methods = scan::build(paths, &get, &spans, &set);
        (
            quote!(#slot),
            decl,
            def,
            quote! {
                #prefix
                #methods
                #encoding
            },
        )
    };
    let (qkind, qimpl) = if queries.is_empty() {
        (
            quote!(#ns_core::route::field::query::Discard),
            proc_macro2::TokenStream::new(),
        )
    } else {
        let qwire = symbols.ident("__WIRE");
        let v_name = local("name");
        let parse = if ordered {
            use query::try_ordered;
            try_ordered(paths, &qplan, &identity, &symbols)?
        } else {
            qplan.parse_query(paths, &identity)
        };
        (
            quote!(#raw_head),
            quote! {
                impl #ns_core::route::field::query::Fields<#name<'static>> for #raw_head {
                    type Input<L, V> = L;

                    fn parse_input<const MAX: ::core::primitive::usize>(
                        #v_heads: &mut Self,
                        input: &#ns_http::h1::head::line::Owned<MAX>,
                    ) -> ::core::result::Result<(), #error> {
                        <Self as #ns_core::route::field::query::Fields<#name<'static>>>::parse_line(
                            #v_heads,
                            &input.request(),
                        )
                    }
                    fn set<const #qwire: ::core::primitive::bool>(
                        #v_heads: &mut Self,
                        #v_entry: #ns_http::request::query::Entry<'_, #qwire>,
                    ) -> ::core::result::Result<(), #error> {
                        let #v_name = #v_entry.name();
                        #parse
                        ::core::result::Result::Ok(())
                    }
                }
            },
        )
    };
    let expand = params::Expansion::try_new(
        paths,
        &captures,
        &vis,
        &name,
        &params,
        &raw_path,
        &symbols,
        &mut view_fields,
    )?;
    if !captures.is_empty() {
        imports.extend([params.clone(), raw_path.clone()]);
    }
    let paramdecl = &expand.declaration;
    let paramsrc = &expand.code;
    let path_err = &expand.error;
    let p_reject = &expand.reject;
    let ref_p = &expand.view;
    fields::Fields::commit(&mut st.attrs, named);
    let storage = body.storage(paths, named, &vis, &body_param);
    let empty = named.named.is_empty().then(|| {
        quote! {
            fn empty_task<'d>() -> ::core::option::Option<Self::Ready<'d>> {
                if ::core::mem::needs_drop::<Self::Ready<'d>>()
                    || ::core::mem::needs_drop::<Self::TaskBuilder<'d>>()
                {
                    return ::core::option::Option::None;
                }
                ::core::option::Option::Some(#name::<'d> {
                    #marker: ::core::marker::PhantomData,
                })
            }
        }
    });
    let body_len = local("__sark_body_len");
    own_init.extend(body.fields(paths, local("__sark_task_body"), quote!(#body_len)));
    if !st
        .generics
        .lifetimes()
        .any(|lifetime| lifetime.lifetime.ident.unraw() == "d")
    {
        st.generics.params.insert(0, syn::parse_quote!('d));
    }
    st.generics.params.push(syn::parse_quote!(
        #bytes_param = #ns_http::request::Bytes<'d>
    ));
    let bytes_ref = quote!(&'req [::core::primitive::u8]);
    let (view_args, storage_args) = match storage {
        Some((owned, borrowed)) => {
            st.generics
                .params
                .push(syn::parse_quote!(#body_param = #owned));
            (
                quote!(#bytes_ref, #borrowed),
                quote!(#bytes_param, #body_param),
            )
        }
        None => (bytes_ref, quote!(#bytes_param)),
    };
    for field in &mut named.named {
        if let Some(bytes) = types::shared_bytes(&mut field.ty) {
            *bytes = syn::parse_quote!(#bytes_param);
        }
    }
    named.named.push(syn::parse_quote! {
        #[doc(hidden)]
        pub #marker: ::core::marker::PhantomData<
            fn(&'d (), #storage_args) -> (&'d (), #storage_args)
        >
    });
    own_init.push(quote!(#marker: ::core::marker::PhantomData));
    let (in_err, read_body) = body.project(paths, path_err, &v_body, &mut view_fields);
    let (body_ty, source) = body.task(paths);

    let (raw_ty, own_path) = if captures.is_empty() {
        (quote!(()), quote!(()))
    } else {
        (quote!(#raw_path), quote!(#params<'d>))
    };
    let pstart = &expand.start;
    let owned = if wire {
        quote! {
            let #v_rqst = #v_rqst.with_id(#v_id);
            #pstart
            let #v_heads: #own_head = #capture;
            #own_peer
        }
    } else {
        let v_params = local("params");
        quote! {
            let #v_params = ();
            let #v_heads: #own_head = #v_rqst;
        }
    };
    let task = task::Task {
        names: task::Names {
            request: &name,
            builder: &builder,
            params: &own_path,
            headers: &own_head,
        },
        authority: peer_ty.as_ref(),
        params: &expand,
        head: &owned,
        fields: &own_init,
        vis: &vis,
        length: body.length.is_some(),
    };
    let (task_decl, task_def, own, reject) = match task.build(paths, source) {
        Some(task::Output {
            declaration,
            definition,
            reject,
            ty,
            start,
        }) => {
            imports.push(builder);
            (
                declaration,
                definition,
                quote! {
                    impl #ns_core::route::Own for #name<'static> {
                        type Ready<'d> = #name<'d>;
                        type Input<'d> = #ns_core::manifold::task::request::Input<'d, Self>;
                        type TaskBuilder<'d> = #ty;
                        type Mode = #ns_core::route::Streaming;
                        type Receiver<'d> = #ns_core::body::stream::Stream<
                            #ns_core::body::flow::Construction<'d, Self::TaskBuilder<'d>>
                        >;

                        fn buffered<'d>(
                            head: <Self::Head as #ns_core::request::raw::Projection<Self>>::Data<
                                #ns_http::o3::buffer::storage::Shared
                            >,
                            id: #ns_http::request::Id<'d>,
                            body: #ns_core::body::Body<
                                #ns_http::o3::buffer::segments::Shape<
                                    #ns_http::o3::buffer::resident::Shared<'d>
                                >
                            >,
                        ) -> Self::Input<'d> {
                            #ns_core::manifold::task::request::Input::Buffered { head, id, body }
                        }

                        fn start_receive<'d>(
                            head: <Self::Head as #ns_core::request::raw::Projection<Self>>::Data<
                                #ns_http::o3::buffer::storage::Shared
                            >,
                            id: #ns_http::request::Id<'d>,
                            open: #ns_core::body::admit::Track<#ns_core::body::admit::Open>,
                        ) -> ::core::result::Result<
                            Self::Receiver<'d>, <Self as #ns_core::route::Own>::Error<'d>,
                        > {
                            let build = <Self as #ns_core::route::Own>::start_stream(head, id)?;
                            ::core::result::Result::Ok(#ns_core::body::stream::Stream::new(
                                open, #ns_core::body::flow::Construction::new(build),
                            ))
                        }

                        #empty
                        #start
                    }

                    impl<'d> ::core::convert::From<#name<'d>>
                        for #ns_core::manifold::task::request::Input<'d, #name<'static>>
                    {
                        fn from(request: #name<'d>) -> Self {
                            Self::Ready { request }
                        }
                    }
                },
                reject,
            )
        }
        None => (
            proc_macro2::TokenStream::new(),
            proc_macro2::TokenStream::new(),
            proc_macro2::TokenStream::new(),
            quote!(match #v_err {}),
        ),
    };
    Ok(quote! {
        #( #admitted )*
        #json_decl
        #st
        #headdecl
        #paramdecl
        #task_decl
        #slot_decl
        #id_def

        mod #module {
        use super::{ #( #imports, )* };

        #headcode
        #paramsrc
        #task_def
        #slot_def
        #qimpl

        impl #ns_http::request::Fields for #name<'static> {
            type Header = #hkind;
            type RawHeaders = #raw_fields;
            type Error = #error;

            const FULL: ::core::primitive::bool = #full;

            #himpl
        }

        impl #ns_core::route::Schema for #name<'static> {
            type Head = #ns_core::request::raw::#projection;
            type Query = #qkind;
            type RawParams = #raw_ty;
            type Body = #body_ty;
            type Frame = #frame;

            const AUTHORITY: ::core::primitive::bool = #has_peer;
        }
        #proof
        impl #ns_core::route::Project for #name<'static> {
            type Error<'req> = #in_err;
            fn reject<'req>(
                #v_err: <Self as #ns_core::route::Project>::Error<'req>,
            ) -> #ns_core::route::Reject {
                match #v_err {
                    #ns_core::route::Input::Params(#v_err) => #p_reject,
                    #ns_core::route::Input::Body(#v_err) => #reject,
                    #ns_core::route::Input::Retain(#v_err) => match #v_err {},
                }
            }
            type View<'req, 'd> = #name<'d, #view_args> where 'd: 'req;

            fn try_view<'req, 'head: 'req, 'body: 'req, 'd: 'body>(
                #v_req: &'req <Self::Head as #ns_core::request::raw::Projection<Self>>::Data<&'head [::core::primitive::u8]>,
                #v_body: <Self::Body as #ns_core::body::Policy>::Ready<'body, 'd>,
            ) -> ::core::result::Result<Self::View<'req, 'd>, <Self as #ns_core::route::Project>::Error<'body>> {
                #ref_p
                #read_headers
                #ref_peer
                #read_body
                ::core::result::Result::Ok(#name {
                    #(#view_fields,)*
                    #marker: ::core::marker::PhantomData,
                })
            }
        }
        #own
        }
    })
}
