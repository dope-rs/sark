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
        let environment = symbols.lifetime("env");
        let requests: Vec<_> = entries
            .iter()
            .map(|item| item.entry.schema(paths, spec.state.ty(), &environment))
            .collect();
        let parameters: Vec<_> = entries
            .iter()
            .enumerate()
            .map(|(index, _)| symbols.ident(&format!("__HeadRequest{index}")))
            .collect();
        let declarations =
            (!parameters.is_empty()).then(|| quote!(<#( #parameters: #ns_core::route::Schema, )*>));
        let arguments = (!parameters.is_empty()).then(|| quote!(<#( #parameters, )*>));
        let policy_type = match requests.is_empty() {
            true => quote!(#policy),
            false => quote!(#policy<#( #requests, )*>),
        };
        let mut plan_bounds = proc_macro2::TokenStream::new();
        let defs: Vec<_> = entries
            .iter()
            .enumerate()
            .map(|(index, item)| {
                let variant = &item.prepared;
                let parameter = &parameters[index];
                let captures = spec.route_plan.capture_type(paths, index);
                if spec.route_plan.has_params(index) {
                    plan_bounds.extend(quote! {
                        <#parameter as #ns_core::route::Schema>::RawParams:
                            #ns_core::route::Params<Captures = #captures>,
                    });
                } else {
                    plan_bounds
                        .extend(quote!(#parameter: #ns_core::route::Schema<RawParams = ()>,));
                }
                quote! {
                    #variant {
                        path_end: ::core::primitive::usize,
                        captures: <<#parameter as #ns_core::route::Schema>::RawParams
                            as #ns_core::route::RawParams>::Captures,
                    },
                }
            })
            .collect();
        let mut cause_parameters = Vec::new();
        let mut cause_arguments = Vec::new();
        let causes: Vec<_> = entries
            .iter()
            .enumerate()
            .filter_map(|(index, item)| {
                let variant = &item.prepared;
                let request = &requests[index];
                item.entry.request.any().then(|| {
                    let parameter = symbols.ident(&format!("__Cause{index}"));
                    cause_arguments.push(quote!(<#request as #ns_http::request::Fields>::Error));
                    cause_parameters.push(parameter.clone());
                    quote!(#variant(#parameter),)
                })
            })
            .collect();
        let cause = if causes.is_empty() {
            quote!(::core::convert::Infallible)
        } else {
            quote!(#cause_id<#( #cause_arguments, )*>)
        };
        let cause_ty = (!causes.is_empty()).then(|| {
            quote! {
                #[doc(hidden)]
                #[derive(::core::fmt::Debug)]
                #vis enum #cause_id<#( #cause_parameters, )*> {
                    #( #causes )*
                }
            }
        });
        let variants: Vec<_> = entries.iter().map(|item| &item.prepared).collect();
        let heads = spec.route_plan.compile(paths, symbols, &choice, &variants);
        let dispo: Vec<proc_macro2::TokenStream> = entries
            .iter()
            .zip(&parameters)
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
            head_plan: policy_type,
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
            requests: &parameters,
            declaration: declarations.as_ref(),
            arguments: arguments.as_ref(),
            bounds: &plan_bounds,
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
        let [target_range, target, planned_target, authority, host] = symbols.locals([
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
            method_bytes,
            method_key,
            method,
            bytes,
            protocol_range,
            protocol,
            route_target,
        ] = symbols.locals([
            "__method_bytes",
            "__method_key",
            "__method",
            "__head_bytes",
            "__planned_protocol",
            "__route_protocol",
            "__target",
        ]);
        let [bad, storage, invalid_slot, bind, schema, invalid_length] = symbols.lives([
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
        let environment = symbols.lifetime("env");
        let content_length = quote!(const { #http::field::head::Name::ContentLength.wire() });
        let host_name = quote!(const { #http::field::head::Name::Host.wire() });
        let fail_status = |not_found: bool| {
            if native.is_some() {
                let status = if not_found {
                    quote!(#http::payload::response::status::Code::NOT_FOUND)
                } else {
                    quote!(#http::payload::response::status::Code::BAD_REQUEST)
                };
                quote!(break #bad #status;)
            } else {
                let variant = if not_found {
                    quote!(NotFound)
                } else {
                    quote!(BadRequest)
                };
                quote!(return ::core::result::Result::Err(#core::decode::HeadError::#variant);)
            }
        };
        let fail_typed = |label: &syn::Lifetime, variant: proc_macro2::TokenStream| {
            if native.is_some() {
                quote!(break #label #error;)
            } else {
                quote!(return ::core::result::Result::Err(#core::decode::HeadError::#variant(#error));)
            }
        };
        let bad_request = fail_status(false);
        let not_found = fail_status(true);
        let storage_error = fail_typed(&storage, quote!(Storage));
        let slot_error = fail_typed(&invalid_slot, quote!(Slot));
        let bind_error = fail_typed(&bind, quote!(Bind));
        let length_error = if native.is_some() {
            quote!(break #invalid_length #http::field::text::IntError::Overflow;)
        } else {
            quote!(return ::core::result::Result::Err(#core::decode::HeadError::ContentLength(
                #http::field::text::IntError::Overflow,
            ));)
        };
        let reject = |body: proc_macro2::TokenStream, label: &syn::Lifetime, owned: bool| {
            let ::core::option::Option::Some((_, reject)) = native else {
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
            let request = item.entry.schema(paths, spec.state.ty(), &environment);
            let variant = &item.prepared;
            let schema_error = if !item.entry.request.any() {
                quote!(match #error {})
            } else if native.is_some() {
                quote!(break #schema #error;)
            } else {
                quote!(return ::core::result::Result::Err(#core::decode::HeadError::Schema(#cause::#variant(#error)));)
            };
            let schema_check = |operation: proc_macro2::TokenStream| {
                if native.is_some() && item.entry.request.any() {
                    quote! {
                        let #error = #operation;
                        if #error.is_err() {
                            break #schema #error;
                        }
                    }
                } else {
                    quote! {
                        if let ::core::result::Result::Err(#error) = #operation {
                            #schema_error
                        }
                    }
                }
            };
            let checked = schema_check(quote!(
                <#request as #http::request::Fields>::set(&mut #headers, #slot, #value, #span)
            ));
            let set = |input: proc_macro2::TokenStream| quote! {
                let #value = #input;
                let #span = match #http::request::span::Span::checked(#range.start, #value.len()) {
                    ::core::result::Result::Ok(#span) => #span,
                    ::core::result::Result::Err(_) => { #bad_request }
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
                let set_length = named(&content_length);
                let set_host = named(&host_name);
                let set = set(quote!(#value));
                quote! {
                    for #field in #iter {
                        let (#tag, #range, #value) = match #field {
                            ::core::result::Result::Ok(#field) => #field,
                            ::core::result::Result::Err(#error) => { #storage_error }
                        };
                        if #tag == #http::field::metadata::section::storage::Tag::CONTENT_LENGTH {
                            #set_length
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
                            ::core::option::Option::None => { #bad_request }
                        };
                        let #slot = match <<#request as #http::request::Fields>::Header
                            as #http::request::Slot>::from_tag(#slot)
                        {
                            ::core::result::Result::Ok(#slot) => #slot,
                            ::core::result::Result::Err(#error) => { #slot_error }
                        };
                        #set
                    }
                }
            } else {
                let set = set(quote!(#field.value));
                quote! {
                    for (#field, #range) in #first.into_iter().chain(#iter) {
                        if #field.name == #host_name {
                            #host = ::core::option::Option::Some(#range.clone());
                        }
                        if let ::core::option::Option::Some(#slot) = <#request as #http::request::Fields>::slice(#field.name) {
                            #set
                        }
                    }
                }
            };
            let parameters = if spec.route_plan.has_params(index) {
                quote!(<<#request as #core::route::Schema>::RawParams
                    as #core::route::Params>::from_match(#captures))
            } else {
                quote!(())
            };
            let query = item.entry.request.query.then(|| {
                let checked = schema_check(quote!(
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
                    as #core::request::raw::Read<#request>>::project(#head);
            });
            let finish = match native {
                ::core::option::Option::Some((leaves, _)) => {
                    let leaf = &leaves[index];
                    quote!(return { #leaf };)
                },
                ::core::option::Option::None => quote!(return ::core::result::Result::Ok(#prepared::#variant(#head, #length));),
            };
            let body = quote! {
                let #raw = #parameters;
                let mut #headers = <<#request as #http::request::Fields>::RawHeaders
                    as ::core::default::Default>::default();
                let #length = match #head.control().content_length()
                    .map(<::core::primitive::usize as ::core::convert::TryFrom<::core::primitive::u64>>::try_from).transpose()
                {
                    ::core::result::Result::Ok(#length) => #length,
                    ::core::result::Result::Err(_) => { #length_error }
                };
                #read
                #query
                // SAFETY: native iteration or the closed policy's Commit supplied
                // these ranges for this original head and its unchanged target.
                let #head = match unsafe {
                    #core::request::raw::Bind::try_head::<
                        <#request as #core::route::Schema>::Frame,
                    >(#head, #planned_target, ::core::option::Option::Some(#path_end), #authority, #host)
                } {
                    ::core::result::Result::Ok(#head) => #head,
                    ::core::result::Result::Err(#error) => { #bind_error }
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
                            #not_found
                        }
                        #body
                    }
                }
            } else {
                quote!(#choice::#variant { path_end: #path_end, captures: #captures } => { #body })
            }
        });
        let target_setup = quote! {
            let #target_range = match match #plan.form() {
                #http::field::metadata::block::Form::Connect => #authority.clone(),
                _ => #planned_target.clone(),
            } {
                ::core::option::Option::Some(#target_range) => #target_range,
                ::core::option::Option::None => { #bad_request }
            };
            let #target = match #fields.target(#target_range.clone()) {
                ::core::option::Option::Some(#target) => #target,
                ::core::option::Option::None => { #bad_request }
            };
        };
        let select = if planned {
            let start = symbols.local("__fields_start");
            quote! {
                let #select = #head.selection().as_ref();
                let #planned_target = #select.target.clone();
                let #authority = #select.authority.clone();
                let #host = #select.host.clone();
                #target_setup
                let #start = if #plan.form() == #http::field::metadata::block::Form::Connect {
                    0
                } else {
                    #target_range.end
                };
                let #iter = match #fields.iter_from(#start) {
                    ::core::result::Result::Ok(#iter) => #iter,
                    ::core::result::Result::Err(#error) => { #storage_error }
                };
                match #select.route.as_ref() {
                    #(#arms,)*
                    ::core::option::Option::None => { #not_found }
                }
            }
        } else {
            let [method_name, path_name, authority_name, protocol_name] = symbols.idents([
                "__SARK_METHOD",
                "__SARK_PATH",
                "__SARK_AUTHORITY",
                "__SARK_PROTOCOL",
            ]);
            let key = &self.method;
            quote! {
                const #method_name: &[::core::primitive::u8] = #http::field::head::Name::Method.wire();
                const #path_name: &[::core::primitive::u8] = #http::field::head::Name::Path.wire();
                const #authority_name: &[::core::primitive::u8] = #http::field::head::Name::Authority.wire();
                const #protocol_name: &[::core::primitive::u8] = #http::field::head::Name::Protocol.wire();
                let mut #method_bytes = ::core::option::Option::None;
                let mut #planned_target = ::core::option::Option::None;
                let mut #authority = ::core::option::Option::None;
                let mut #host = ::core::option::Option::None;
                let mut #protocol_range = ::core::option::Option::None;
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
                        #method_name => #method_bytes = ::core::option::Option::Some(#field.value),
                        #path_name => #planned_target = ::core::option::Option::Some(#range),
                        #authority_name => #authority = ::core::option::Option::Some(#range),
                        #protocol_name => #protocol_range = ::core::option::Option::Some(#range),
                        _ => {}
                    }
                };
                let #method_bytes = #http::field::metadata::map::record::Span::from_slice(
                    match #method_bytes {
                        ::core::option::Option::Some(#method_bytes) => #method_bytes,
                        ::core::option::Option::None => { #bad_request }
                    },
                );
                #target_setup
                let #route_target: &[::core::primitive::u8] = if #plan.form()
                    == #http::field::metadata::block::Form::Connect
                {
                    b"*"
                } else {
                    #target.as_bytes()
                };
                let #bytes = #fields.as_bytes();
                let #protocol = match #protocol_range.as_ref() {
                    ::core::option::Option::Some(#range) => ::core::option::Option::Some(match #bytes.get(#range.clone()) {
                        ::core::option::Option::Some(#protocol) => #protocol,
                        ::core::option::Option::None => { #bad_request }
                    }),
                    ::core::option::Option::None => ::core::option::Option::None,
                };
                #key
                let #method = match #method_key {
                    ::core::option::Option::Some(#method) => #method,
                    ::core::option::Option::None => { #not_found }
                };
                if let ::core::option::Option::Some(matched) = <#policy>::select(#method, #route_target, #protocol) {
                    match matched { #(#arms,)* }
                }
                #not_found
            }
        };
        let body = quote! {
            let #fields = #head.fields();
            let #plan = *#head.control();
            #select
        };
        let ::core::option::Option::Some((_, reject_body)) = native else {
            return body;
        };
        let body = quote! {
            let #code = #bad: { #body };
            ::core::mem::drop(#head);
            return { #reject_body };
        };
        let body = if entries.is_empty() {
            body
        } else {
            reject(body, &invalid_length, true)
        };
        let body = if planned {
            let body = if entries.is_empty() {
                body
            } else {
                reject(body, &invalid_slot, true)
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
