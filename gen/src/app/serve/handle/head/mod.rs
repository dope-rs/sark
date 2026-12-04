use crate::{
    app::{
        route::Method,
        serve,
        spec,
    },
    runtime::paths::Paths,
};

mod names;
pub(super) mod plan;
mod target;

pub(super) use names::Names;

pub(super) struct Head {
    pub(super) names: Names,
    pub(super) plan: proc_macro2::TokenStream,
    pub(super) causes: proc_macro2::TokenStream,
    method: proc_macro2::TokenStream,
}

impl Head {
    pub(super) fn parse<M>(
        &self,
        paths: &Paths,
        spec: &spec::Spec,
        entries: &[serve::RouteSpec<'_, M>],
        planned: bool,
        native: Option<(&[proc_macro2::TokenStream], &proc_macro2::TokenStream)>,
    ) -> proc_macro2::TokenStream {
        use quote::quote;
        let symbols = &spec.state_generics;
        let core = &paths.core;
        let http = &paths.http;
        let [head, fields, plan, select] =
            symbols.locals(["__head", "__fields", "__control_plan", "__selection"]);
        let [target_r, target, path_r, peer, host] = symbols.locals([
            "__target_range",
            "__request_target",
            "__planned_target",
            "__authority_range",
            "__host_range",
        ]);
        let [iter, first, field, range] = symbols.locals([
            "__field_iter",
            "__first_regular",
            "__field",
            "__range",
        ]);
        let [
            raw,
            headers,
            length,
            path_end,
            captures,
            error,
            code,
            outcome,
        ] = symbols.locals([
            "__raw",
            "__raw_headers",
            "__content_length",
            "__path_end",
            "__captures",
            "__error",
            "__head_status",
            "__head_outcome",
        ]);
        let [
            method_b,
            method_k,
            method,
            bytes,
            proto_r,
            protocol,
            route_t,
        ] = symbols.locals([
            "__method_bytes",
            "__method_key",
            "__method",
            "__head_bytes",
            "__planned_protocol",
            "__route_protocol",
            "__target",
        ]);
        let [bad, storage, bind, schema, bad_len] = symbols.lives([
            "__head_status",
            "__head_storage",
            "__head_bind",
            "__head_schema",
            "__head_length",
        ]);
        let prepared = &self.names.prepared_ident;
        let choice = &self.names.head_route_ident;
        let policy = &self.names.head_plan;
        let cause = quote::format_ident!("{}HeadCause", spec.name);
        let env = symbols.lifetime("env");
        let fail = |missing: bool| {
            if native.is_some() {
                let status = if missing {
                    quote!(#http::payload::response::status::Code::NOT_FOUND)
                } else {
                    quote!(#http::payload::response::status::Code::BAD_REQUEST)
                };
                quote!(break #bad #status;)
            } else {
                let variant = if missing {
                    quote!(NotFound)
                } else {
                    quote!(BadRequest)
                };
                quote!(return ::core::result::Result::Err(#core::decode::HeadError::#variant);)
            }
        };
        let typed = |label: &syn::Lifetime, variant: proc_macro2::TokenStream| {
            if native.is_some() {
                quote!(break #label #error;)
            } else {
                quote!(return ::core::result::Result::Err(#core::decode::HeadError::#variant(#error));)
            }
        };
        let bad_req = fail(false);
        let missing = fail(true);
        let store_e = typed(&storage, quote!(Storage));
        let bind_e = typed(&bind, quote!(Bind));
        let len_e = if native.is_some() {
            quote!(break #bad_len #http::field::text::IntError::Overflow;)
        } else {
            quote!(return ::core::result::Result::Err(#core::decode::HeadError::ContentLength(
                #http::field::text::IntError::Overflow,
            ));)
        };
        let reject = |body: proc_macro2::TokenStream, label: &syn::Lifetime, owned: bool| {
            let Some((_, reject)) = native else {
                return body;
            };
            let release = owned.then(|| quote!(::core::mem::drop(#head);));
            quote! {
                let #error = #label: { #body };
                #release
                let #code = #http::payload::response::status::Code::BAD_REQUEST;
                let #outcome = { #reject };
                ::core::mem::drop(#error);
                return #outcome;
            }
        };
        let target_s = quote! {
            let #target_r = match match #plan.form() {
                #http::field::metadata::block::Form::Connect => #peer.clone(),
                _ => #path_r.clone(),
            } {
                ::core::option::Option::Some(#target_r) => #target_r,
                ::core::option::Option::None => { #bad_req }
            };
            let #target = match #fields.target(#target_r.clone()) {
                ::core::option::Option::Some(#target) => #target,
                ::core::option::Option::None => { #bad_req }
            };
        };
        let picked = quote::format_ident!("{}HeadPath", spec.name);
        let input = symbols.local("__head_input");
        let tagged = planned.then(|| {
            let start = symbols.local("__fields_start");
            quote! {
                #target_s
                let #start = if #plan.form() == #http::field::metadata::block::Form::Connect {
                    0
                } else {
                    #target_r.end
                };
                let #iter = match #fields.iter_from(#start) {
                    ::core::result::Result::Ok(#iter) => #iter,
                    ::core::result::Result::Err(#error) => { #store_e }
                };
            }
        });
        let split = planned.then(|| quote! {
            let (#head, #select) = #head.split_selection();
            let #select = #select.into_inner();
        });
        let arms = entries.iter().enumerate().map(|(index, item)| {
            let request = item.entry.schema(paths, spec.state.ty(), &env);
            let variant = &item.prepared;
            let fault = quote!(#core::decode::FieldError);
            let schema_e = if item.entry.request.any() {
                quote!(#core::decode::HeadError::Schema(#cause::#variant(#error)))
            } else {
                quote!(match #error {})
            };
            let query = item.entry.request.query;
            let read = if planned {
                quote!(#core::request::raw::Parsed::<_, #request>::tagged::<#query>(
                    &mut #headers, #iter, #plan.form(), &#target, #path_end,
                ))
            } else {
                quote!(#core::request::raw::Parsed::<_, #request>::named::<#query>(
                    &mut #headers, #first.into_iter().chain(#iter), &mut #host,
                    #plan.form(), &#target, #path_end,
                ))
            };
            let field_e = if native.is_some() {
                quote!(break #schema #error;)
            } else {
                quote!(return ::core::result::Result::Err(match #error {
                    #fault::BadRequest => #core::decode::HeadError::BadRequest,
                    #fault::Storage(#error) => #core::decode::HeadError::Storage(#error),
                    #fault::Slot(#error) => #core::decode::HeadError::Slot(#error),
                    #fault::Schema(#error) => #schema_e,
                });)
            };
            let params = if spec.route_plan.has_params(index) {
                quote!(<<#request as #core::route::Schema>::RawParams
                    as #core::route::Params>::from_match(#captures))
            } else {
                quote!(())
            };
            let reader = if item.entry.guards.is_empty() {
                quote!(<#request as #core::route::Schema>::Head)
            } else {
                quote!(#core::request::Wire)
            };
            let finish = match native {
                Some((leaves, _)) => {
                    let leaf = &leaves[index];
                    quote!(return { #leaf };)
                },
                None => quote!(return ::core::result::Result::Ok(#prepared::#variant(#head, #length));),
            };
            let project = quote! {{
                #tagged
                let #raw = #params;
                let mut #headers = <<#request as #http::request::Fields>::RawHeaders
                    as ::core::default::Default>::default();
                if let ::core::result::Result::Err(#error) = #read { #field_e }
                // SAFETY: the sealed decoder owns the unchanged field ranges and schema input.
                match unsafe {
                    <#reader as #core::request::raw::Compressed<#request>>::compressed(
                        #head, #path_r, #path_end, #peer, #host, #raw, #headers,
                    )
                } {
                    ::core::result::Result::Ok(#head) => #head,
                    ::core::result::Result::Err(#error) => { #bind_e }
                }
            }};
            let project = if planned && target::is_scalar(item.entry) {
                let invalid = if !item.entry.request.any() {
                    quote!(match #error {})
                } else if native.is_some() {
                    quote!(break #schema #fault::Schema(#error);)
                } else {
                    quote!(return ::core::result::Result::Err(#schema_e);)
                };
                quote! {
                    match #input {
                        ::core::ops::ControlFlow::Break(values) => {
                            match <#reader as #core::request::raw::Compressed<#request>>::from_query(values) {
                                ::core::result::Result::Ok(values) => {
                                    ::core::mem::drop(#head);
                                    values
                                }
                                ::core::result::Result::Err(#error) => { #invalid }
                            }
                        }
                        ::core::ops::ControlFlow::Continue((#path_end, #captures, #path_r)) => #project,
                    }
                }
            } else {
                project
            };
            let body = quote! {
                let #length = match #plan.content_length()
                    .map(<::core::primitive::usize as ::core::convert::TryFrom<::core::primitive::u64>>::try_from).transpose()
                {
                    ::core::result::Result::Ok(#length) => #length,
                    ::core::result::Result::Err(_) => { #len_e }
                };
                let #head = #project;
                #finish
            };
            let body = reject(body, &schema, true);
            if planned {
                let form = quote!(#http::field::metadata::block::Form);
                let expected = match item.entry.method {
                    Method::Connect if item.entry.protocol.is_some() => quote!(#form::ExtendedConnect),
                    Method::Connect => quote!(#form::Connect),
                    Method::Options => {
                        let star = item.entry.paths.0.value() == "*";
                        if item.entry.paths.1.iter().any(|path| (path.value() == "*") != star) {
                            quote!(if #path_r.as_ref().and_then(|r| #fields.as_bytes().get(r.clone())) == ::core::option::Option::Some(&b"*"[..]) { #form::Asterisk } else { #form::Path })
                        } else if star { quote!(#form::Asterisk) } else { quote!(#form::Path) }
                    }
                    _ => quote!(#form::Path),
                };
                let pattern = if target::is_scalar(item.entry) { quote!(#input) } else { quote!((#path_end, #captures, #path_r)) };
                quote! {
                    #picked::#variant(#pattern) => {
                        if #plan.form() != (#expected) {
                            #missing
                        }
                        #body
                    }
                }
            } else {
                quote!(#choice::#variant { path_end: #path_end, captures: #captures } => { #body })
            }
        });
        let select = if planned {
            quote! {
                let #peer = #select.authority;
                let #host = #select.host;
                match #select.target {
                    #(#arms,)*
                    #picked::Waiting(_) | #picked::Missing => { #missing }
                }
            }
        } else {
            let [method_n, path_n, peer_n, proto_n] = symbols.idents([
                "__SARK_METHOD",
                "__SARK_PATH",
                "__SARK_AUTHORITY",
                "__SARK_PROTOCOL",
            ]);
            let key = &self.method;
            quote! {
                const #method_n: &[::core::primitive::u8] = #http::field::head::Name::Method.wire();
                const #path_n: &[::core::primitive::u8] = #http::field::head::Name::Path.wire();
                const #peer_n: &[::core::primitive::u8] = #http::field::head::Name::Authority.wire();
                const #proto_n: &[::core::primitive::u8] = #http::field::head::Name::Protocol.wire();
                let mut #method_b = ::core::option::Option::None;
                let mut #path_r = ::core::option::Option::None;
                let mut #peer = ::core::option::Option::None;
                let mut #host = ::core::option::Option::None;
                let mut #proto_r = ::core::option::Option::None;
                let mut #iter = #fields.ranges();
                let #first = loop {
                    let (#field, #range) = match #iter.next() {
                        ::core::option::Option::Some(#field) => #field,
                        ::core::option::Option::None => break ::core::option::Option::None,
                    };
                    if #field.name.first() != ::core::option::Option::Some(&b':') {
                        break ::core::option::Option::Some((#field, #range));
                    }
                    match #field.name {
                        #method_n => #method_b = ::core::option::Option::Some(#field.value),
                        #path_n => #path_r = ::core::option::Option::Some(#range),
                        #peer_n => #peer = ::core::option::Option::Some(#range),
                        #proto_n => #proto_r = ::core::option::Option::Some(#range),
                        _ => {}
                    }
                };
                let #method_b = #http::field::metadata::map::record::Span::from_slice(
                    match #method_b {
                        ::core::option::Option::Some(#method_b) => #method_b,
                        ::core::option::Option::None => { #bad_req }
                    },
                );
                #target_s
                let #route_t: &[::core::primitive::u8] = if #plan.form()
                    == #http::field::metadata::block::Form::Connect
                {
                    b"*"
                } else {
                    #target.as_bytes()
                };
                let #bytes = #fields.as_bytes();
                let #protocol = match #proto_r.as_ref() {
                    ::core::option::Option::Some(#range) => ::core::option::Option::Some(match #bytes.get(#range.clone()) {
                        ::core::option::Option::Some(#protocol) => #protocol,
                        ::core::option::Option::None => { #bad_req }
                    }),
                    ::core::option::Option::None => ::core::option::Option::None,
                };
                #key
                let #method = match #method_k {
                    ::core::option::Option::Some(#method) => #method,
                    ::core::option::Option::None => { #missing }
                };
                if let ::core::option::Option::Some(matched) = <#policy>::select(#method, #route_t, #protocol) {
                    match matched { #(#arms,)* }
                }
                #missing
            }
        };
        let body = quote! {
            let #fields = #head.fields();
            let #plan = *#head.control();
            #select
        };
        let Some((_, reject_s)) = native else {
            return quote!(#split #body);
        };
        let body = quote! {
            let #code = #bad: { #body };
            ::core::mem::drop(#head);
            return { #reject_s };
        };
        let body = if entries.is_empty() {
            body
        } else {
            reject(body, &bad_len, true)
        };
        let body = if planned {
            reject(body, &storage, true)
        } else {
            body
        };
        let body = if entries.is_empty() {
            body
        } else {
            reject(body, &bind, false)
        };
        quote!(#split #body)
    }
}
