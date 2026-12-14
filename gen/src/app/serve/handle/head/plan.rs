use crate::{
    app::{
        route,
        serve::{
            self, duplex,
            handle::{
                dispatch,
                head::{Head, Names, policy_ty, target},
            },
        },
        spec,
    },
    runtime::paths::Paths,
};

pub(in crate::app::serve::handle) fn build<M>(
    paths: &Paths,
    spec: &spec::Spec,
    methods: &dispatch::Methods,
    entries: &[serve::RouteSpec<'_, M>],
    connect: duplex::Connect,
) -> Head {
    let symbols = &spec.state_generics;
    let [
        n_name,
        n_slot,
        n_field,
        n_input,
        n_known,
        n_mbytes,
        n_mkey,
        n_proto,
        n_kept,
        n_tag,
        n_value,
        v_this,
        inputs @ ..,
    ] = symbols.idents([
        "__name",
        "__slot",
        "__field",
        "__input",
        "__known",
        "__method_bytes",
        "__method_key",
        "__protocol",
        "__retained",
        "__tag",
        "__value",
        "this",
        "__method",
        "__target",
        "__route_protocol",
        "__SARK_PATH_ONLY",
    ]);
    let [n_method, n_target, n_rproto, only] = &inputs;
    use quote::{format_ident, quote};

    let ns_core = &paths.core;
    let prepared = format_ident!("{}Head", spec.name);
    let policy = format_ident!("{}Policy", spec.name);
    let choice = format_ident!("{}HeadRoute", spec.name);
    let select = format_ident!("{}HeadSelection", spec.name);
    let cause_id = format_ident!("{}HeadCause", spec.name);
    let params: Vec<_> = (0..entries.len())
        .map(|index| symbols.ident(&format!("__HeadRequest{index}")))
        .collect();
    let decls = (!params.is_empty()).then(|| {
        quote!(<#(
        #params: #ns_core::route::Schema<Head: #ns_core::request::Read<#params>>,
    )*>)
    });
    let args = (!params.is_empty()).then(|| quote!(<#( #params, )*>));
    let path = format_ident!("{}HeadPath", spec.name);
    let (path_ty, choose, project) =
        target::plan(paths, entries, &params, (&choice, &args), (&path, &decls));
    let policy_t = policy_ty(spec, entries);
    let mut bounds = proc_macro2::TokenStream::new();
    let defs: Vec<_> = entries
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let variant = &item.prepared;
            let param = &params[index];
            let captures = spec.route_plan.capture_type(paths, index, param);
            bounds.extend(quote!(#param: #ns_core::route::Schema<RawParams = #captures>,));
            quote! {
                #variant {
                    path_end: ::core::primitive::usize,
                    captures: <#param as #ns_core::route::Schema>::RawParams,
                },
            }
        })
        .collect();
    let bindings = entries
        .iter()
        .zip(&params)
        .enumerate()
        .map(|(index, (item, param))| {
            let query = item.entry.request.query;
            quote! {
                impl #decls #ns_core::route::field::query::Plan<#index> for #policy #args {
                    type Request = #param;
                    const QUERY: ::core::primitive::bool = #query;
                }
            }
        });
    let variants: Vec<_> = entries.iter().map(|item| &item.prepared).collect();
    let matcher = spec
        .route_plan
        .compile(paths, symbols, &inputs, &choice, &variants);
    let arms = entries.iter().zip(&params).map(|(item, request)| {
        let variant = &item.prepared;
        quote! {
            #path::#variant(_) => {
                let ::core::option::Option::Some(#n_slot) =
                    <#request as #ns_core::request::Fields>::span(#n_name)
                else {
                    return #ns_core::http::field::metadata::section::rules::Disposition::Discard;
                };
                let #n_slot =
                    <<#request as #ns_core::request::Fields>::Header
                        as #ns_core::request::Slot>::into_tag(#n_slot);
                #ns_core::http::field::metadata::section::rules::Disposition::Tagged(
                    #ns_core::http::field::metadata::section::storage::Tag::user(#n_slot),
                )
            }
        }
    });
    let names = Names {
        prepared_ident: prepared,
        head_plan_ident: policy.clone(),
        head_plan: policy_t,
        head_route_ident: choice,
        head_selection_ident: select,
        cause: cause_id,
    };
    let built = {
        let requests = &params;
        let clause = (!bounds.is_empty()).then(|| quote!(where #bounds));
        let variants = &defs;
        let plan = &names.head_plan_ident;
        let route = &names.head_route_ident;
        let select = &names.head_selection_ident;
        let vis = spec.vis.item([plan, select]);
        let retain = quote! {
            false #(
                || <#requests as #ns_core::route::Schema>::AUTHORITY
            )*
        };
        let tunnel = spec.route_specs.iter().any(|entry| {
            matches!(entry.method, route::Method::Connect) && entry.protocol.is_none()
        });
        let protocol = match connect {
            duplex::Connect::Enabled => quote! {
                #ns_core::http::field::metadata::section::rules::Disposition::Tagged(
                    #ns_core::http::field::metadata::section::storage::Tag::PROTOCOL,
                )
            },
            duplex::Connect::Disabled => {
                quote!(#ns_core::http::field::metadata::section::rules::Disposition::Discard)
            }
        };
        let mutable = tunnel.then(|| quote!(mut));
        let finish = tunnel.then(|| quote!(self.connect();));
        let regular = tunnel.then(|| quote!(#v_this.connect();));
        let classic = tunnel.then(|| quote! {
            fn connect(&mut self) {
                if self.method == ::core::option::Option::Some(#ns_core::http::method::Known::Connect)
                    && ::core::matches!(self.selected.target, #path::Waiting(::core::option::Option::None))
                    && self.protocol.is_none()
                {
                    if let ::core::option::Option::Some(route) = Self::select::<true>(
                        #ns_core::http::method::Known::Connect, b"*", ::core::option::Option::None,
                    ) {
                        self.choose::<true, false, ()>(route, ::core::option::Option::None, ::core::option::Option::None);
                    }
                }
            }
        });
        let method = &methods.head_method_key;
        let mask = &methods.method_mask;
        let (key, proto) = match variants.is_empty() {
            true => (quote!(_), quote!(_)),
            false => (quote!(#n_method), quote!(#n_rproto)),
        };

        quote! {
            #path_ty
            #(#bindings)*
            enum #route #decls {
                #( #variants )*
            }

            #[doc(hidden)]
            #vis struct #plan #decls {
                method: ::core::option::Option<
                    #ns_core::http::method::Known,
                >,
                protocol: ::core::option::Option<::core::ops::Range<::core::primitive::usize>>,
                selected: #select #args,
            }

            #[doc(hidden)]
            #vis struct #select #decls {
                target: #path #args,
                authority: ::core::option::Option<::core::ops::Range<::core::primitive::usize>>,
                host: ::core::option::Option<::core::ops::Range<::core::primitive::usize>>,
            }

            impl #decls ::core::default::Default for #plan #args {
                fn default() -> Self {
                    Self {
                        method: ::core::option::Option::None,
                        protocol: ::core::option::Option::None,
                        selected: #select {
                            target: #path::Waiting(::core::option::Option::None),
                            authority: ::core::option::Option::None,
                            host: ::core::option::Option::None,
                        },
                    }
                }
            }

            impl #decls #plan #args #clause {
                fn select<const #only: ::core::primitive::bool>(
                    #key: #ns_core::http::method::Known,
                    #n_target: &[::core::primitive::u8],
                    #proto: ::core::option::Option<&[::core::primitive::u8]>,
                ) -> ::core::option::Option<#route #args> {
                    #matcher
                    ::core::option::Option::None
                }

                #classic
                #choose

                fn resolve(
                    &mut self,
                    #n_kept: &#ns_core::o3::buffer::pool::Span,
                ) -> #ns_core::http::field::metadata::block::Validation {
                    let (#n_method, #n_target, end) = match (self.method, &self.selected.target) {
                        (
                            ::core::option::Option::Some(#n_method),
                            #path::Waiting(::core::option::Option::Some((#n_target, end))),
                        ) => (#n_method, #n_target.clone(), *end),
                        _ => return #ns_core::http::field::metadata::block::Validation::Valid,
                    };
                    let #n_rproto = match self.protocol.as_ref() {
                        ::core::option::Option::Some(#n_proto) => {
                            let ::core::option::Option::Some(#n_proto) =
                                #n_kept.as_slice().get(#n_proto.clone())
                            else {
                                return #ns_core::http::field::metadata::block::Validation::Malformed;
                            };
                            ::core::option::Option::Some(#n_proto)
                        }
                        ::core::option::Option::None => ::core::option::Option::None,
                    };
                    let ::core::option::Option::Some(target) =
                        #ns_core::request::query::Entries::target(#n_kept, #n_target.clone())
                    else {
                        return #ns_core::http::field::metadata::block::Validation::Malformed;
                    };
                    let ::core::option::Option::Some((path, mut query)) = target.split_at(end) else {
                        return #ns_core::http::field::metadata::block::Validation::Malformed;
                    };
                    if let ::core::option::Option::Some(route) = Self::select::<true>(#n_method, path, #n_rproto) {
                        self.choose::<false, true, _>(
                            route, ::core::option::Option::Some(#n_target), query.as_mut(),
                        );
                    }
                    #ns_core::http::field::metadata::block::Validation::Valid
                }
            }

            impl #decls #ns_core::http::field::metadata::section::Policy for #plan #args
                #clause
            {
                type Selection = #select #args;
                type Block = #ns_core::http::field::metadata::section::storage::Fields;

                fn finish(#mutable self) -> Self::Selection {
                    #finish
                    self.selected
                }
            }

            impl #decls #ns_core::http::h1::head::line::Capture for #plan #args
                #clause
            {

                fn query<const LINE: ::core::primitive::bool>(
                    &mut self,
                    method: #ns_core::http::method::Known,
                    path: &[::core::primitive::u8],
                    query: &mut #ns_core::request::query::Entries<'_, false, #ns_core::request::query::Uri<LINE>>,
                ) {
                    if let ::core::option::Option::Some(route) = Self::select::<true>(method, path, ::core::option::Option::None) {
                        self.choose::<true, false, _>(route, ::core::option::Option::None, ::core::option::Option::Some(query));
                    } else {
                        self.selected.target = #path::Missing;
                    }
                }
            }

            impl #decls #ns_core::http::field::metadata::section::rules::Plan for #plan #args
                #clause
            {
                type Inspect = #ns_core::http::field::metadata::section::rules::Inspect;
                const SKIP_DISCARDED: ::core::primitive::bool = true;

                #project

                fn disposition(
                    #n_input: #ns_core::http::field::metadata::section::rules::Candidate<'_, Self>,
                ) -> #ns_core::http::field::metadata::section::rules::Disposition<Self::Inspect> {
                    let (#v_this, #n_name, #n_known) = #n_input.classify();
                    match #n_known {
                        #ns_core::http::field::head::Name::Method =>
                            return #ns_core::http::field::metadata::section::rules::Disposition::Inspect(
                                #ns_core::http::field::metadata::section::rules::Inspect::Method,
                            ),
                        #ns_core::http::field::head::Name::Path => {
                            return #ns_core::http::field::metadata::section::rules::Disposition::Tagged(
                                #ns_core::http::field::metadata::section::storage::Tag::PATH,
                            );
                        }
                        #ns_core::http::field::head::Name::Authority => {
                            return if #tunnel || #retain {
                                #ns_core::http::field::metadata::section::rules::Disposition::Tagged(
                                    #ns_core::http::field::metadata::section::storage::Tag::AUTHORITY,
                                )
                            } else {
                                #ns_core::http::field::metadata::section::rules::Disposition::Discard
                            };
                        }
                        #ns_core::http::field::head::Name::Protocol => {
                            return #protocol;
                        }
                        #ns_core::http::field::head::Name::Host
                            if #retain => {
                                return #ns_core::http::field::metadata::section::rules::Disposition::Tagged(
                                    #ns_core::http::field::metadata::section::storage::Tag::HOST,
                                );
                            }
                        #ns_core::http::field::head::Name::ContentLength => {
                            return #ns_core::http::field::metadata::section::rules::Disposition::Tagged(
                                #ns_core::http::field::metadata::section::storage::Tag::CONTENT_LENGTH,
                            );
                        }
                        #ns_core::http::field::head::Name::Host
                        | #ns_core::http::field::head::Name::Te
                        | #ns_core::http::field::head::Name::Regular => {}
                        _ => return #ns_core::http::field::metadata::section::rules::Disposition::Discard,
                    }
                    #regular
                    match &#v_this.selected.target {
                        #( #arms )*
                        #path::Missing | #path::Waiting(_) =>
                            #ns_core::http::field::metadata::section::rules::Disposition::Discard,
                    }
                }

                fn inspect(
                    #ns_core::http::field::metadata::section::rules::Inspect::Method: Self::Inspect,
                    #n_input: #ns_core::http::field::metadata::section::rules::Observation<
                        '_,
                        Self,
                    >,
                ) -> #ns_core::http::field::metadata::block::Validation {
                    let #n_known = #n_input.method();
                    let (
                        #v_this,
                        #n_field,
                        #n_kept,
                    ) = #n_input.into_parts();
                    #v_this.method = match #n_known {
                        ::core::option::Option::Some(#n_mkey) => ((#mask) & #n_mkey.bit() != 0).then_some(#n_mkey),
                        ::core::option::Option::None => {
                            let #n_mbytes = #n_field.value;
                            #method
                            #n_mkey
                        }
                    };
                    #v_this.resolve(#n_kept)
                }

                fn commit(
                    #n_input: #ns_core::http::field::metadata::section::rules::Commit<'_, Self>,
                ) -> #ns_core::http::field::metadata::block::Validation {
                    let (#v_this, #n_tag, #n_value, #n_kept) = #n_input.into_parts();
                    match #n_tag {
                        #ns_core::http::field::metadata::section::storage::Tag::PATH => {
                            return #v_this.resolve(#n_kept);
                        }
                        #ns_core::http::field::metadata::section::storage::Tag::AUTHORITY =>
                            #v_this.selected.authority = ::core::option::Option::Some(#n_value),
                        #ns_core::http::field::metadata::section::storage::Tag::HOST =>
                            #v_this.selected.host = ::core::option::Option::Some(#n_value),
                        #ns_core::http::field::metadata::section::storage::Tag::PROTOCOL => {
                            #v_this.protocol = ::core::option::Option::Some(#n_value);
                            return #v_this.resolve(#n_kept);
                        }
                        _ => {}
                    }
                    #ns_core::http::field::metadata::block::Validation::Valid
                }

            }
        }
    };
    Head {
        names,
        plan: built,
        method: methods.head_method_key.clone(),
    }
}
