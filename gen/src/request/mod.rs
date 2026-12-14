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
    use quote::{format_ident, quote};
    use syn::{Fields, ext::IdentExt, visit::Visit};

    use self::{
        bodies::{Plan, task},
        header::{prefixes, scan},
        values::FieldPlan,
    };
    let [v_auth, v_rqst, v_heads, v_id, v_err] =
        ["__sark_authority", "request", "headers", "id", "error"].map(local);
    let mode::Mode { ordered, full } = mode;
    let name = st.ident.clone();
    let vis = st.vis.clone();
    let slot = format_ident!("{}HeaderSlot", name);
    let headers = format_ident!("{}Headers", name);
    let raw_head = format_ident!("{}HeadersRaw", name);
    let params = format_ident!("{}Params", name);
    let mut body = Plan::from_attrs(&st.attrs)?;
    let json = body.scope(&name);
    let module = format_ident!(
        "{}",
        crate::handler::names::encoded("__SarkRequest", &name)
            .to_string()
            .to_lowercase()
    );
    let mut imports = vec![name.clone()];
    let json_def = json.as_ref().map(|(name, decl)| {
        imports.push(name.clone());
        decl
    });
    let mut symbols = types::Generics::new(st.generics.clone());
    symbols.reserve().visit_item_struct(&st);
    let marker = symbols.ident("__sark_mode");
    let [bytes_id, body_id] = symbols.idents(["__SarkBytes", "__SarkBody"]);
    let src_id = symbols.ident("__SarkSource");
    let value_id = symbols.ident("__SarkValue");
    let range_id = symbols.ident("__SarkRanges");
    let inline = symbols.ident("__SarkInline");
    let loan = symbols.lifetime("__value");
    let v_req = symbols.ident("req");
    let v_body = symbols.ident("__sark_request_body");
    let mut views = Vec::new();
    let Fields::Named(named) = &mut st.fields else {
        use proc_macro2::Span;

        return Err(syn::Error::new(
            Span::call_site(),
            "#[sark_gen::request] requires a named-field struct",
        ));
    };

    let fields = fields::Fields::collect(&body_id, named, body)?;

    let has_peer = fields.peer.is_some();
    let ref_peer = has_peer.then(|| quote!(let #v_auth = #v_req.peer();));
    let own_peer = has_peer
        .then(|| quote!(let #v_auth = #v_rqst.peer().map_err(#ns_core::route::Input::Retain)?;));
    let peer_ty = fields.peer.as_ref().map(|(ident, ty)| {
        views.push(quote!(#ident: #v_auth));
        types::retained(ty, paths)
    });
    let decl = fields::Declaration {
        paths,
        vis: &vis,
        schema: &name,
        symbols: &symbols,
    };
    let binding::Binding {
        declaration: headdecl,
        width,
        mut layout,
        view: head_v,
        headers: hkinds,
        queries: qkinds,
        scalar,
        capture,
    } = binding::build(&decl, &headers, &raw_head, &fields, ordered, &mut views)?;
    let count = fields.paths.len();
    let fixed = count + usize::from(has_peer);
    let proof = quote!(#ns_core::request::frame::proof);
    if has_peer {
        layout
            .get_or_insert_with(|| quote!(()))
            .extend(quote!(, #proof::Peer));
    }
    let frame = quote!(#proof::Plan<#width, #fixed, #count, #layout>);
    let no_slots = hkinds.is_empty() && qkinds.is_empty();
    let (head_raw, own_head) = if no_slots {
        (quote!(()), quote!(()))
    } else {
        imports.push(raw_head.clone());
        (quote!(#raw_head), quote!(super::#headers<'d>))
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

    let headplan = FieldPlan::collect(&head, hkinds)?;
    let admitted = head.iter().map(|field| {
        let name = syn::LitByteStr::new(field.name.value().as_bytes(), field.name.span());
        quote::quote_spanned! {name.span()=>
            const _: #ns_core::http::field::Name<&'static ::core::primitive::str> =
                #ns_core::literal!(#ns_core::http::field::Name::try_bytes(#name));
        }
    });
    let qplan = FieldPlan::collect(&queries, qkinds)?;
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

    let (slot_dec, himpl) = if head.is_empty() {
        (
            proc_macro2::TokenStream::new(),
            quote! {
                impl #ns_core::request::Unselected for #name<'static> {
                    type Storage = #head_raw;
                    type Failure = #error;
                    const RETAIN: ::core::primitive::bool = #full;
                }
            },
        )
    } else {
        imports.push(slot.clone());
        let (decl, def, get, spans, set) = headplan.slots(paths, &vis, &slot, &identity);
        let prefix = prefixes::build(paths, &headplan, &slot)?;
        let methods = scan::build(paths, &get, &spans);
        (
            decl,
            quote! {
                #def
                impl #ns_core::request::Fields for #name<'static> {
                    type Header = #slot;
                    type RawHeaders = #head_raw;
                    type Error = #error;
                    const FULL: ::core::primitive::bool = #full;

                    #prefix
                    #methods
                    #set
                }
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
        let entries = local("entries");
        let syntax = symbols.ident("__QuerySyntax");
        let cursor = quote!(#ns_core::request::query);
        let qsource = symbols.ident("__Source");
        let [op, binding] = symbols.idents(["__OP", "__Binding"]);
        let plan = quote! {
            const #op: ::core::primitive::usize,
            #binding: #ns_core::route::field::query::Plan<#op, Request = #name<'static>>
        };
        let names = qplan.entries().iter().map(|field| {
            let slot = field.slot;
            let name = syn::LitByteStr::new(&field.bytes, field.span);
            quote! {
                impl #cursor::Name<#slot> for #raw_head {
                    const BYTES: &'static [::core::primitive::u8] = #name;
                }
            }
        });
        let parse = if ordered {
            use query::try_ordered;
            try_ordered(paths, &qplan, &identity, &symbols)?
        } else {
            query::unordered(paths, &qplan, &identity)
        };
        (
            quote!(#raw_head),
            quote! {
                #(#names)*
                impl #ns_core::route::field::query::Fields<#name<'static>> for #raw_head {
                    type Input<L, V> = L;

                    fn parse_input<#plan, #qsource: #ns_core::o3::buffer::raw::Source>(
                        #v_heads: &mut Self,
                        input: &#ns_core::http::h1::head::line::Request<#qsource>,
                    ) -> ::core::result::Result<(), #error> {
                        <Self as #ns_core::route::field::query::Fields<#name<'static>>>::parse_line::<#op, #binding, _, _>(
                            #v_heads,
                            &input.request(),
                        )
                    }
                    fn read<#plan, const #qwire: ::core::primitive::bool, #syntax: #cursor::Syntax>(
                        #v_heads: &mut Self,
                        #entries: &mut #cursor::Entries<'_, #qwire, #syntax>,
                    ) -> ::core::result::Result<(), #error> {
                        while #binding::QUERY && #entries.remaining().is_some() {
                            #parse
                        }
                        ::core::result::Result::Ok(())
                    }
                }
            },
        )
    };
    let expand = params::Expansion::try_new(&decl, &captures, &params, &mut views)?;
    if !captures.is_empty() {
        imports.push(params.clone());
    }
    let paramdef = &expand.declaration;
    let raw_ty = &expand.schema;
    let path_err = &expand.error;
    let p_reject = &expand.reject;
    let ref_p = &expand.view;
    fields::Fields::commit(&mut st.attrs, named);
    let storage = body.storage(paths, named, &vis, &body_id);
    let empty = named.named.is_empty().then(|| {
        quote! {
            fn empty_task() -> ::core::option::Option<Self::Ready> {
                if ::core::mem::needs_drop::<Self::Ready>()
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
        #bytes_id = #ns_core::request::Bytes<'d>
    ));
    let bytes_v = quote!(&'req [::core::primitive::u8]);
    let (view_t, store_t) = match storage {
        Some((owned, borrowed)) => {
            st.generics
                .params
                .push(syn::parse_quote!(#body_id = #owned));
            (quote!(#bytes_v, #borrowed), quote!(#bytes_id, #body_id))
        }
        None => (bytes_v, quote!(#bytes_id)),
    };
    for field in &mut named.named {
        if let Some(bytes) = types::shared_bytes(&mut field.ty) {
            *bytes = syn::parse_quote!(#bytes_id);
        }
    }
    named.named.push(syn::parse_quote! {
        #[doc(hidden)]
        pub #marker: ::core::marker::PhantomData<
            fn(&'d (), #store_t) -> (&'d (), #store_t)
        >
    });
    own_init.push(quote!(#marker: ::core::marker::PhantomData));
    let (in_err, body_v, params_t, input_t, bounds) = body.project(
        paths,
        path_err,
        &v_body,
        [&body_id, &value_id, &range_id],
        &loan,
        &mut views,
    );
    let body_ty = body.task(paths);

    let own_path = if captures.is_empty() {
        quote!(())
    } else {
        quote!(#params<'d>)
    };
    let pstart = &expand.start;
    let (project, owned) = if let Some(capture) = capture {
        (
            quote!(Wire),
            quote! {
                let #v_rqst = #v_rqst.with_id(#v_id);
                #pstart
                let #v_heads: #own_head = #capture;
                #own_peer
            },
        )
    } else {
        let v_params = local("params");
        let project = if no_slots {
            quote!(Values<()>)
        } else {
            quote!(Values<#headers<'static>>)
        };
        (
            project,
            quote! {
                let #v_params = ();
                let #v_heads: #own_head = #v_rqst;
            },
        )
    };
    let task = task::Task {
        request: &name,
        captures: &own_path,
        headers: &own_head,
        authority: peer_ty.as_ref(),
        params: &expand,
        body: &body,
        head: &owned,
        fields: &own_init,
    };
    let (own, reject) = match task.build(paths, &inline, &range_id) {
        Some(task::Output { own, reject, ready }) => (
            quote! {
                impl<'d, #inline: Copy + 'd, #range_id: Copy + 'd>
                    #ns_core::route::Own<'d, #inline, #range_id> for #name<'static>
                {
                    type Ready = #ready;
                    #empty
                    #own
                }

            },
            reject,
        ),
        None => (proc_macro2::TokenStream::new(), quote!(match #v_err {})),
    };
    Ok(quote! {
        #( #admitted )*
        #json_def
        #st
        #headdecl
        #paramdef
        #slot_dec
        #id_def

        impl #ns_core::route::Schema for #name<'static> {
            type Head = #ns_core::request::#project;
            const SCALAR_QUERY: ::core::primitive::bool = #scalar;
            type Query = #qkind;
            #raw_ty
            type Body = #body_ty;
            type Frame = #frame;
            type View<'req, 'd, #src_id: #ns_core::request::Source + 'req, #body_id> =
                #name<'d, #view_t> where 'd: 'req;

            const AUTHORITY: ::core::primitive::bool = #has_peer;
        }

        mod #module {
        use super::{ #( #imports, )* };

        #himpl
        #qimpl
        #proof
        impl<'d, #params_t #range_id: Copy + 'd>
            #ns_core::route::Project<'d, #input_t, #range_id> for #name<'static>
        where #bounds
        {
            type Error<'req> = #in_err;
            fn reject<'req>(
                #v_err: <Self as #ns_core::route::Project<'d, #input_t, #range_id>>::Error<'req>,
            ) -> #ns_core::route::Reject {
                match #v_err {
                    #ns_core::route::Input::Params(#v_err) => #p_reject,
                    #ns_core::route::Input::Body(#v_err) => #reject,
                    #ns_core::route::Input::Retain(#v_err) => match #v_err {},
                }
            }
            fn try_view<'req, 'body: 'req, #src_id: #ns_core::request::Source + 'req>(
                #v_req: &'req <Self::Head as #ns_core::request::Projection<Self>>::Data<#src_id>,
                #v_body: #input_t,
            ) -> ::core::result::Result<
                Self::View<'req, 'd, #src_id, #input_t>,
                <Self as #ns_core::route::Project<'d, #input_t, #range_id>>::Error<'body>,
            >
            where 'd: 'body, #input_t: 'body,
            {
                #ref_p
                #head_v
                #ref_peer
                #body_v
                ::core::result::Result::Ok(#name {
                    #(#views,)*
                    #marker: ::core::marker::PhantomData,
                })
            }
        }
        #own
        }
    })
}
