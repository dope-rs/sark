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
    pub(super) full_head_matcher: proc_macro2::TokenStream,
    pub(super) planned_route_arms: Vec<proc_macro2::TokenStream>,
    pub(super) plan: proc_macro2::TokenStream,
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
        let [n_authrg, n_caps] = symbols.locals(["__authority_range", "__captures"]);
        let [n_len] = symbols.locals(["__content_length"]);
        let [n_plan, n_error] = symbols.locals(["__control_plan", "__error"]);
        let [n_field, n_iter] = symbols.locals(["__field", "__field_iter"]);
        let [n_first] = symbols.locals(["__first_regular"]);
        let n_head = symbols.local("__head");
        let [n_hostrg] = symbols.locals(["__host_range"]);
        let [n_framing] = symbols.locals(["__framing"]);
        let [n_name, n_pend] = symbols.locals(["__name", "__path_end"]);
        let [n_ptarg] = symbols.locals(["__planned_target"]);
        let [n_query] = symbols.locals(["__query"]);
        let n_range = symbols.local("__range");
        let n_span = symbols.local("__span");
        let [n_raw, n_rawhdr] = symbols.locals(["__raw", "__raw_headers"]);
        let [n_reqtgt, n_slot] = symbols.locals(["__request_target", "__slot"]);
        let n_tag = symbols.local("__tag");
        let [n_value] = symbols.locals(["__value"]);
        use quote::{format_ident, quote};

        let ns_core = &paths.core;
        let ns_http = &paths.http;
        let vis = &spec.vis;
        let length = quote!(const { #ns_http::field::head::Name::ContentLength.wire() });
        let host = quote!(const { #ns_http::field::head::Name::Host.wire() });
        let prepared = format_ident!("{}Head", spec.name);
        let policy = format_ident!("{}Policy", spec.name);
        let choice = format_ident!("{}HeadRoute", spec.name);
        let select = format_ident!("{}HeadSelection", spec.name);
        let cause_id = format_ident!("{}HeadCause", spec.name);
        let environment = symbols.lifetime("env");
        let requests: Vec<_> = entries.iter().map(|item| {
            item.entry.schema(paths, spec.state.ty(), &environment)
        }).collect();
        let parameters: Vec<_> = entries.iter().enumerate().map(|(index, _)| {
            symbols.ident(&format!("__HeadRequest{index}"))
        }).collect();
        let declarations = (!parameters.is_empty())
            .then(|| quote!(<#( #parameters: #ns_core::route::Schema, )*>));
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
                    plan_bounds.extend(quote!(#parameter: #ns_core::route::Schema<RawParams = ()>,));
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
        let schema = |index: usize| {
            let item = &entries[index];
            let variant = &item.prepared;
            match item.entry.request.any() {
                true => quote! {
                    return ::core::result::Result::Err(
                        #ns_core::decode::HeadError::Schema(
                            #cause_id::#variant(#n_error),
                        ),
                    );
                },
                false => quote!(match #n_error {}),
            }
        };
        let finish = |index: usize, params: proc_macro2::TokenStream, planned: bool| {
            let item = &entries[index];
            let request = &requests[index];
            let variant = &item.prepared;
            let schema = schema(index);
            let bytes = (!planned).then(|| quote! {
                let #n_head = #ns_core::request::Head::<
                    #ns_http::field::metadata::section::storage::Bytes, _,
                >::from(#n_head);
            });
            let query = item.entry.request.query.then(|| {
                quote! {
                    if ::core::matches!(
                        #n_plan.form(),
                        #ns_http::field::metadata::block::Form::Path
                            | #ns_http::field::metadata::block::Form::ExtendedConnect
                    ) && let ::core::option::Option::Some(#n_query) = #n_reqtgt.after(#n_pend) {
                        if let ::core::result::Result::Err(#n_error) =
                            <<#request as #ns_core::route::Schema>::Query
                                as #ns_core::route::field::query::Fields<#request>
                            >::parse(&mut #n_rawhdr, #n_query)
                        {
                            #schema
                        }
                    }
                }
            });
            let project = item.entry.guards.is_empty().then(|| quote! {
                let #n_head = <<#request as #ns_core::route::Schema>::Head
                    as #ns_core::request::raw::Read<#request>>::project(#n_head);
            });
            quote! {
                #query
                // SAFETY: native iteration or the closed policy's Commit supplied
                // these ranges for this original head and its unchanged target.
                let #n_head = unsafe {
                    #ns_core::request::raw::Bind::try_head::<
                        <#request as #ns_core::route::Schema>::Frame,
                    >(
                        #n_head,
                        #n_ptarg,
                        ::core::option::Option::Some(#n_pend),
                        #n_authrg,
                        #n_hostrg,
                    )
                }
                .map_err(#ns_core::decode::HeadError::Bind)?;
                #bytes
                // SAFETY: this route produced both field sets from this unchanged head.
                let #n_head = unsafe {
                    #ns_core::request::raw::Parsed::<_, #request>::new(
                        #n_head, #params, #n_rawhdr,
                    )
                };
                #project
                return ::core::result::Result::Ok(#prepared::#variant(#n_head, #n_len));
            }
        };
        let set = |index: usize, value: proc_macro2::TokenStream| {
            let request = &requests[index];
            let schema = schema(index);
            quote! {
                let #n_value = #value;
                let #n_span = #ns_http::request::span::Span::checked(
                    #n_range.start, #n_value.len(),
                ).map_err(|_| #ns_core::decode::HeadError::BadRequest)?;
                if let ::core::result::Result::Err(#n_error) =
                    <#request as #ns_http::request::Fields>::set(
                        &mut #n_rawhdr, #n_slot, #n_value, #n_span,
                    )
                {
                    #schema
                }
            }
        };
        let prepare = |index: usize| {
            let request = &requests[index];
            let setter = set(index, quote!(#n_field.value));
            quote! {
                for (#n_field, #n_range) in
                    #n_first.into_iter().chain(#n_iter)
                {
                    if #n_field.name == #host {
                        #n_hostrg = ::core::option::Option::Some(#n_range.clone());
                    }
                    if let ::core::option::Option::Some(#n_slot) =
                        <#request as #ns_http::request::Fields>::slice(#n_field.name)
                    {
                        #setter
                    }
                }
            }
        };
        let tagged = |index: usize| {
            let request = &requests[index];
            let setter = set(index, quote!(#n_value));
            let named = |name: &proc_macro2::TokenStream| {
                quote! {
                    if let ::core::option::Option::Some(#n_slot) =
                        <#request as #ns_http::request::Fields>::slice(#name)
                    {
                        #setter
                    }
                }
            };
            let set_len = named(&length);
            let set_host = named(&host);
            quote! {
                for #n_field in #n_iter {
                    let (#n_tag, #n_range, #n_value) =
                        #n_field.map_err(#ns_core::decode::HeadError::Storage)?;
                    if #n_tag == #ns_http::field::metadata::section::storage::Tag::CONTENT_LENGTH {
                        #set_len
                        continue;
                    }
                    if #n_tag == #ns_http::field::metadata::section::storage::Tag::AUTHORITY
                        || #n_tag == #ns_http::field::metadata::section::storage::Tag::PROTOCOL
                    {
                        continue;
                    }
                    if #n_tag == #ns_http::field::metadata::section::storage::Tag::HOST {
                        #set_host
                        continue;
                    }
                    let ::core::option::Option::Some(#n_slot) = #n_tag.user_slot() else {
                        return ::core::result::Result::Err(
                            #ns_core::decode::HeadError::BadRequest,
                        );
                    };
                    let #n_slot =
                        <<#request as #ns_http::request::Fields>::Header
                            as #ns_http::request::Slot>::from_tag(#n_slot)
                            .map_err(#ns_core::decode::HeadError::Slot)?;
                    #setter
                }
            }
        };
        let arm = |index: usize, captures: proc_macro2::TokenStream, planned: bool| {
            let request = &requests[index];
            let raw = if spec.route_plan.has_params(index) {
                quote! {
                    <<#request as #ns_core::route::Schema>::RawParams
                        as #ns_core::route::Params>::from_match(
                        #captures,
                    )
                }
            } else {
                quote!(())
            };
            let finish = finish(index, quote!(#n_raw), planned);
            let body = if planned {
                tagged(index)
            } else {
                prepare(index)
            };
            quote! {
                let #n_raw = #raw;
                let mut #n_rawhdr =
                    <<#request as #ns_http::request::Fields>::RawHeaders
                        as ::core::default::Default>::default();
                let #n_len = #n_head
                    .framing()
                    .and_then(|#n_framing| #n_framing.content_length())
                    .map(<::core::primitive::usize as ::core::convert::TryFrom<
                        ::core::primitive::u64,
                    >>::try_from)
                    .transpose()
                    .map_err(|_| #ns_core::decode::HeadError::ContentLength(
                        #ns_http::field::text::IntError::Overflow,
                    ))?;
                #body
                #finish
            }
        };
        let [method, target, protocol] = symbols.locals(["__method", "__target", "__route_protocol"]);
        let full = entries.iter().enumerate().map(|(index, item)| {
            let variant = &item.prepared;
            let run = arm(index, quote!(#n_caps), false);
            quote!(#choice::#variant { path_end: #n_pend, captures: #n_caps } => { #run })
        });
        let matcher = quote! {
            if let ::core::option::Option::Some(matched) = <#policy_type>::select(#method, #target, #protocol) {
                match matched {
                    #(#full,)*
                }
            }
        };
        let arms: Vec<proc_macro2::TokenStream> = entries
            .iter()
            .enumerate()
            .map(|(index, item)| {
                let entry = item.entry;
                let variant = &item.prepared;
                let form = match entry.method {
                    Method::Connect if entry.protocol.is_some() => quote! {
                        #ns_http::field::metadata::block::Form::ExtendedConnect
                    },
                    Method::Connect => quote! {
                        #ns_http::field::metadata::block::Form::Connect
                    },
                    Method::Options if entry.path.value() == "*" => quote! {
                        #ns_http::field::metadata::block::Form::Asterisk
                    },
                    Method::Get
                    | Method::Post
                    | Method::Put
                    | Method::Patch
                    | Method::Delete
                    | Method::Head
                    | Method::Options => quote! {
                        #ns_http::field::metadata::block::Form::Path
                    },
                };
                let guard = quote! {
                    if #n_plan.form() != #form {
                        return ::core::result::Result::Err(
                            #ns_core::decode::HeadError::NotFound,
                        );
                    }
                };
                let body = arm(index, quote!(#n_caps), true);
                quote! {
                    ::core::option::Option::Some(#choice::#variant {
                        path_end: #n_pend,
                        captures: #n_caps,
                    }) => {
                        let #n_pend = *#n_pend;
                        let #n_caps = *#n_caps;
                        #guard
                        #body
                    }
                }
            })
            .collect();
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
            full_head_matcher: matcher,
            planned_route_arms: arms,
            plan: quote! {
                #cause_ty
                #built
            },
        }
    }
}
