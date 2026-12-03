use crate::{
    app::{
        route::Method,
        serve::{self, duplex, handle::dispatch},
        spec,
    },
    runtime::paths::Paths,
};

mod names;
mod plan;

pub(super) use names::Names;

pub(super) struct Head {
    pub(super) names: Names,
    pub(super) plan: proc_macro2::TokenStream,
    pub(super) causes: proc_macro2::TokenStream,
    method: proc_macro2::TokenStream,
}

impl Head {
    pub(super) fn build<M>(
        paths: &Paths,
        spec: &spec::Spec,
        methods: &dispatch::Methods,
        entries: &[serve::RouteSpec<'_, M>],
        connect: duplex::Connect,
    ) -> Self {
        let symbols = &spec.state_generics;
        let [n_name, n_slot] = symbols.locals(["__name", "__slot"]);
        use quote::{format_ident, quote};

        let ns_core = &paths.core;
        let ns_http = &paths.http;
        let vis = &spec.vis;
        let prepared = format_ident!("{}Head", spec.name);
        let policy = format_ident!("{}Policy", spec.name);
        let choice = format_ident!("{}HeadRoute", spec.name);
        let select = format_ident!("{}HeadSelection", spec.name);
        let cause_id = format_ident!("{}HeadCause", spec.name);
        let env = symbols.lifetime("env");
        let requests: Vec<_> = entries
            .iter()
            .map(|item| item.entry.schema(paths, spec.state.ty(), &env))
            .collect();
        let params: Vec<_> = entries
            .iter()
            .enumerate()
            .map(|(index, _)| symbols.ident(&format!("__HeadRequest{index}")))
            .collect();
        let decls = (!params.is_empty()).then(|| quote!(<#( #params: #ns_core::route::Schema, )*>));
        let args = (!params.is_empty()).then(|| quote!(<#( #params, )*>));
        let policy_t = match requests.is_empty() {
            true => quote!(#policy),
            false => quote!(#policy<#( #requests, )*>),
        };
        let mut bounds = proc_macro2::TokenStream::new();
        let defs: Vec<_> = entries
            .iter()
            .enumerate()
            .map(|(index, item)| {
                let variant = &item.prepared;
                let param = &params[index];
                let captures = spec.route_plan.capture_type(paths, index);
                if spec.route_plan.has_params(index) {
                    bounds.extend(quote! {
                        <#param as #ns_core::route::Schema>::RawParams:
                            #ns_core::route::Params<Captures = #captures>,
                    });
                } else {
                    bounds.extend(quote!(#param: #ns_core::route::Schema<RawParams = ()>,));
                }
                quote! {
                    #variant {
                        path_end: ::core::primitive::usize,
                        captures: <<#param as #ns_core::route::Schema>::RawParams
                            as #ns_core::route::RawParams>::Captures,
                    },
                }
            })
            .collect();
        let mut causes_t = Vec::new();
        let mut causes_a = Vec::new();
        let causes: Vec<_> = entries
            .iter()
            .enumerate()
            .filter_map(|(index, item)| {
                let variant = &item.prepared;
                let request = &requests[index];
                item.entry.request.any().then(|| {
                    let param = symbols.ident(&format!("__Cause{index}"));
                    causes_a.push(quote!(<#request as #ns_http::request::Fields>::Error));
                    causes_t.push(param.clone());
                    quote!(#variant(#param),)
                })
            })
            .collect();
        let cause = if causes.is_empty() {
            quote!(::core::convert::Infallible)
        } else {
            quote!(#cause_id<#( #causes_a, )*>)
        };
        let cause_ty = (!causes.is_empty()).then(|| {
            quote! {
                #[doc(hidden)]
                #[derive(::core::fmt::Debug)]
                #vis enum #cause_id<#( #causes_t, )*> {
                    #( #causes )*
                }
            }
        });
        let variants: Vec<_> = entries.iter().map(|item| &item.prepared).collect();
        let heads = spec.route_plan.compile(paths, symbols, &choice, &variants);
        let dispo: Vec<proc_macro2::TokenStream> = entries
            .iter()
            .zip(&params)
            .map(|(item, request)| {
                let variant = &item.prepared;
                quote! {
                    ::core::option::Option::Some(#choice::#variant { .. }) => {
                        let ::core::option::Option::Some(#n_slot) =
                            <#request as #ns_http::request::Fields>::span(#n_name)
                        else {
                            return #ns_http::field::metadata::section::rules::Disposition::Discard;
                        };
                        let #n_slot =
                            <<#request as #ns_http::request::Fields>::Header
                                as #ns_http::request::Slot>::into_tag(#n_slot);
                        #ns_http::field::metadata::section::rules::Disposition::Tagged(
                            #ns_http::field::metadata::section::storage::Tag::user(#n_slot),
                        )
                    }
                }
            })
            .collect();
        let names = Names {
            prepared_ident: prepared,
            head_plan_ident: policy,
            head_plan: policy_t,
            head_route_ident: choice,
            head_selection_ident: select,
            cause,
        };
        let built = plan::Plan {
            spec,
            variants: &defs,
            names: &names,
            matcher: &heads,
            connect,
            arms: &dispo,
            method: &methods.head_method_key,
            requests: &params,
            declaration: decls.as_ref(),
            arguments: args.as_ref(),
            bounds: &bounds,
        }
        .build(paths);
        Self {
            names,
            plan: built,
            causes: quote!(#cause_ty),
            method: methods.head_method_key.clone(),
        }
    }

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
        let [iter, first, field, range, value, tag, slot, span] = symbols.locals([
            "__field_iter",
            "__first_regular",
            "__field",
            "__range",
            "__value",
            "__tag",
            "__slot",
            "__span",
        ]);
        let [
            raw,
            headers,
            length,
            path_end,
            captures,
            query,
            error,
            code,
            outcome,
        ] = symbols.locals([
            "__raw",
            "__raw_headers",
            "__content_length",
            "__path_end",
            "__captures",
            "__query",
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
        let [bad, storage, bad_slot, bind, schema, bad_len] = symbols.lives([
            "__head_status",
            "__head_storage",
            "__head_slot",
            "__head_bind",
            "__head_schema",
            "__head_length",
        ]);
        let prepared = &self.names.prepared_ident;
        let choice = &self.names.head_route_ident;
        let policy = &self.names.head_plan;
        let cause = quote::format_ident!("{}HeadCause", spec.name);
        let env = symbols.lifetime("env");
        let length_k = quote!(const { #http::field::head::Name::ContentLength.wire() });
        let host_id = quote!(const { #http::field::head::Name::Host.wire() });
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
        let slot_e = typed(&bad_slot, quote!(Slot));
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
        let arms = entries.iter().enumerate().map(|(index, item)| {
            let request = item.entry.schema(paths, spec.state.ty(), &env);
            let variant = &item.prepared;
            let schema_e = if !item.entry.request.any() {
                quote!(match #error {})
            } else if native.is_some() {
                quote!(break #schema #error;)
            } else {
                quote!(return ::core::result::Result::Err(#core::decode::HeadError::Schema(#cause::#variant(#error)));)
            };
            let check = |op: proc_macro2::TokenStream| {
                if native.is_some() && item.entry.request.any() {
                    quote! {
                        let #error = #op;
                        if #error.is_err() {
                            break #schema #error;
                        }
                    }
                } else {
                    quote! {
                        if let ::core::result::Result::Err(#error) = #op {
                            #schema_e
                        }
                    }
                }
            };
            let checked = check(quote!(
                <#request as #http::request::Fields>::set(&mut #headers, #slot, #value, #span)
            ));
            let set = |input: proc_macro2::TokenStream| quote! {
                let #value = #input;
                let #span = match #http::request::span::Span::checked(#range.start, #value.len()) {
                    ::core::result::Result::Ok(#span) => #span,
                    ::core::result::Result::Err(_) => { #bad_req }
                };
                #checked
            };
            let named = |name: &proc_macro2::TokenStream| {
                let set = set(quote!(#value));
                quote! {
                    if let ::core::option::Option::Some(#slot) = <#request as #http::request::Fields>::slice(#name) {
                        #set
                    }
                }
            };
            let read = if planned {
                let set_len = named(&length_k);
                let set_host = named(&host_id);
                let set = set(quote!(#value));
                quote! {
                    for #field in #iter {
                        let (#tag, #range, #value) = match #field {
                            ::core::result::Result::Ok(#field) => #field,
                            ::core::result::Result::Err(#error) => { #store_e }
                        };
                        if #tag == #http::field::metadata::section::storage::Tag::CONTENT_LENGTH {
                            #set_len
                            continue;
                        }
                        if #tag == #http::field::metadata::section::storage::Tag::AUTHORITY
                            || #tag == #http::field::metadata::section::storage::Tag::PROTOCOL
                        {
                            continue;
                        }
                        if #tag == #http::field::metadata::section::storage::Tag::HOST {
                            #set_host
                            continue;
                        }
                        let #slot = match #tag.user_slot() {
                            ::core::option::Option::Some(#slot) => #slot,
                            ::core::option::Option::None => { #bad_req }
                        };
                        let #slot = match <<#request as #http::request::Fields>::Header
                            as #http::request::Slot>::from_tag(#slot)
                        {
                            ::core::result::Result::Ok(#slot) => #slot,
                            ::core::result::Result::Err(#error) => { #slot_e }
                        };
                        #set
                    }
                }
            } else {
                let set = set(quote!(#field.value));
                quote! {
                    for (#field, #range) in #first.into_iter().chain(#iter) {
                        if #field.name == #host_id {
                            #host = ::core::option::Option::Some(#range.clone());
                        }
                        if let ::core::option::Option::Some(#slot) = <#request as #http::request::Fields>::slice(#field.name) {
                            #set
                        }
                    }
                }
            };
            let params = if spec.route_plan.has_params(index) {
                quote!(<<#request as #core::route::Schema>::RawParams
                    as #core::route::Params>::from_match(#captures))
            } else {
                quote!(())
            };
            let query = item.entry.request.query.then(|| {
                let checked = check(quote!(
                    <<#request as #core::route::Schema>::Query
                        as #core::route::field::query::Fields<#request>
                    >::parse(&mut #headers, #query)
                ));
                quote! {
                    if ::core::matches!(
                        #plan.form(),
                        #http::field::metadata::block::Form::Path
                            | #http::field::metadata::block::Form::ExtendedConnect
                    ) && let ::core::option::Option::Some(#query) = #target.after(#path_end) {
                        #checked
                    }
                }
            });
            let bytes = (!planned).then(|| quote! {
                let #head = #core::request::Head::<
                    #http::field::metadata::section::storage::Bytes, _,
                >::from(#head);
            });
            let project = item.entry.guards.is_empty().then(|| quote! {
                let #head = <<#request as #core::route::Schema>::Head
                    as #core::request::Read<#request>>::project(#head);
            });
            let finish = match native {
                Some((leaves, _)) => {
                    let leaf = &leaves[index];
                    quote!(return { #leaf };)
                },
                None => quote!(return ::core::result::Result::Ok(#prepared::#variant(#head, #length));),
            };
            let body = quote! {
                let #raw = #params;
                let mut #headers = <<#request as #http::request::Fields>::RawHeaders
                    as ::core::default::Default>::default();
                let #length = match #head.control().content_length()
                    .map(<::core::primitive::usize as ::core::convert::TryFrom<::core::primitive::u64>>::try_from).transpose()
                {
                    ::core::result::Result::Ok(#length) => #length,
                    ::core::result::Result::Err(_) => { #len_e }
                };
                #read
                #query
                // SAFETY: native iteration or the closed policy's Commit supplied
                // these ranges for this original head and its unchanged target.
                let #head = match unsafe {
                    #core::request::raw::Bind::try_head::<
                        <#request as #core::route::Schema>::Frame,
                    >(#head, #path_r, ::core::option::Option::Some(#path_end), #peer, #host)
                } {
                    ::core::result::Result::Ok(#head) => #head,
                    ::core::result::Result::Err(#error) => { #bind_e }
                };
                #bytes
                // SAFETY: this route produced both field sets from this unchanged head.
                let #head = unsafe {
                    #core::request::raw::Parsed::<_, #request>::new(#head, #raw, #headers)
                };
                #project
                #finish
            };
            let body = if item.entry.request.any() {
                reject(body, &schema, true)
            } else {
                body
            };
            if planned {
                let form = match item.entry.method {
                    Method::Connect if item.entry.protocol.is_some() => quote!(ExtendedConnect),
                    Method::Connect => quote!(Connect),
                    Method::Options if item.entry.path.value() == "*" => quote!(Asterisk),
                    _ => quote!(Path),
                };
                quote! {
                    ::core::option::Option::Some(#choice::#variant { path_end: #path_end, captures: #captures }) => {
                        let #path_end = *#path_end;
                        let #captures = *#captures;
                        if #plan.form() != #http::field::metadata::block::Form::#form {
                            #missing
                        }
                        #body
                    }
                }
            } else {
                quote!(#choice::#variant { path_end: #path_end, captures: #captures } => { #body })
            }
        });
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
        let select = if planned {
            let start = symbols.local("__fields_start");
            quote! {
                let #select = #head.selection().as_ref();
                let #path_r = #select.target.clone();
                let #peer = #select.authority.clone();
                let #host = #select.host.clone();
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
                match #select.route.as_ref() {
                    #(#arms,)*
                    ::core::option::Option::None => { #missing }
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
            return body;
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
            let body = if entries.is_empty() {
                body
            } else {
                reject(body, &bad_slot, true)
            };
            reject(body, &storage, true)
        } else {
            body
        };
        if entries.is_empty() {
            body
        } else {
            reject(body, &bind, false)
        }
    }
}
