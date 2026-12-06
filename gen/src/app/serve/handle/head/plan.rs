use crate::{
    app::{
        route,
        serve::{
            self, duplex,
            handle::{
                dispatch,
                head::{Head, Names, target},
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
    let (path_ty, choose, project) = target::plan(paths, entries, &params, &choice, &path);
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
                #path::#variant(_) => {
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
    let built = {
        let [n_field, n_input] = symbols.locals(["__field", "__input"]);
        let [n_known, n_method] = symbols.locals(["__known", "__method"]);
        let [n_mbytes] = symbols.locals(["__method_bytes"]);
        let [n_mkey, n_name] = symbols.locals(["__method_key", "__name"]);
        let [n_proto, n_kept] = symbols.locals(["__protocol", "__retained"]);
        let n_rproto = symbols.local("__route_protocol");
        let [n_tag, n_target] = symbols.locals(["__tag", "__target"]);
        let [n_value, v_this] = symbols.locals(["__value", "this"]);
        use quote::quote;

        let requests = &params;
        let clause = (!bounds.is_empty()).then(|| quote!(where #bounds));
        let variants = &defs;
        let plan = &names.head_plan_ident;
        let only = symbols.ident("__SARK_PATH_ONLY");
        let route = &names.head_route_ident;
        let select = &names.head_selection_ident;
        let matcher = heads;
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
                #ns_http::field::metadata::section::rules::Disposition::Tagged(
                    #ns_http::field::metadata::section::storage::Tag::PROTOCOL,
                )
            },
            duplex::Connect::Disabled => {
                quote!(#ns_http::field::metadata::section::rules::Disposition::Discard)
            }
        };
        let mutable = tunnel.then(|| quote!(mut));
        let finish = tunnel.then(|| quote!(self.connect();));
        let regular = tunnel.then(|| quote!(#v_this.connect();));
        let classic = tunnel.then(|| quote! {
            fn connect(&mut self) {
                if self.method == ::core::option::Option::Some(#ns_http::method::Known::Connect)
                    && ::core::matches!(self.selected.target, #path::Waiting(::core::option::Option::None))
                    && self.protocol.is_none()
                {
                    if let ::core::option::Option::Some(route) = Self::select::<true>(
                        #ns_http::method::Known::Connect, b"*", ::core::option::Option::None,
                    ) {
                        self.choose::<true>(route, ::core::option::Option::None);
                    }
                }
            }
        });
        let arms = dispo;
        let method = &methods.head_method_key;
        let (key, proto) = match variants.is_empty() {
            true => (quote!(_), quote!(_)),
            false => (quote!(#n_method), quote!(#n_rproto)),
        };

        quote! {
            #path_ty
            enum #route #decls {
                #( #variants )*
            }

            #[doc(hidden)]
            #vis struct #plan #decls {
                method: ::core::option::Option<
                    #ns_http::method::Known,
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
                #[inline(always)]
                fn select<const #only: ::core::primitive::bool>(
                    #key: #ns_http::method::Known,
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
                    #n_kept: &#ns_http::o3::buffer::pool::Span,
                ) -> #ns_http::field::metadata::block::Validation {
                    let (#n_method, #n_target) = match (self.method, &self.selected.target) {
                        (
                            ::core::option::Option::Some(#n_method),
                            #path::Waiting(::core::option::Option::Some(#n_target)),
                        ) => (#n_method, #n_target.clone()),
                        _ => return #ns_http::field::metadata::block::Validation::Valid,
                    };
                    let #n_rproto = match self.protocol.as_ref() {
                        ::core::option::Option::Some(#n_proto) => {
                            let ::core::option::Option::Some(#n_proto) =
                                #n_kept.as_slice().get(#n_proto.clone())
                            else {
                                return #ns_http::field::metadata::block::Validation::Malformed;
                            };
                            ::core::option::Option::Some(#n_proto)
                        }
                        ::core::option::Option::None => ::core::option::Option::None,
                    };
                    let ::core::option::Option::Some(target) = #ns_http::request::query::Entries::target(#n_kept, #n_target) else {
                        return #ns_http::field::metadata::block::Validation::Malformed;
                    };
                    if let ::core::option::Option::Some(route) = Self::select::<false>(#n_method, target.as_bytes(), #n_rproto) {
                        self.choose::<false>(route, ::core::option::Option::Some(&target));
                    }
                    #ns_http::field::metadata::block::Validation::Valid
                }
            }

            impl #decls #ns_http::field::metadata::section::Policy for #plan #args
                #clause
            {
                type Selection = #select #args;
                type Block = #ns_http::field::metadata::section::storage::Fields;

                fn finish(#mutable self) -> Self::Selection {
                    #finish
                    self.selected
                }
            }

            impl #decls #ns_http::field::metadata::section::rules::Plan for #plan #args
                #clause
            {
                type Inspect = #ns_http::field::metadata::section::rules::Inspect;
                const SKIP_DISCARDED: ::core::primitive::bool = true;

                #project

                fn disposition(
                    #n_input: #ns_http::field::metadata::section::rules::Candidate<'_, Self>,
                ) -> #ns_http::field::metadata::section::rules::Disposition<Self::Inspect> {
                    let (#v_this, #n_name, #n_known) = #n_input.classify();
                    match #n_known {
                        #ns_http::field::head::Name::Method =>
                            return #ns_http::field::metadata::section::rules::Disposition::Inspect(
                                #ns_http::field::metadata::section::rules::Inspect::Method,
                            ),
                        #ns_http::field::head::Name::Path => {
                            return #ns_http::field::metadata::section::rules::Disposition::Tagged(
                                #ns_http::field::metadata::section::storage::Tag::PATH,
                            );
                        }
                        #ns_http::field::head::Name::Authority => {
                            return if #tunnel || #retain {
                                #ns_http::field::metadata::section::rules::Disposition::Tagged(
                                    #ns_http::field::metadata::section::storage::Tag::AUTHORITY,
                                )
                            } else {
                                #ns_http::field::metadata::section::rules::Disposition::Discard
                            };
                        }
                        #ns_http::field::head::Name::Protocol => {
                            return #protocol;
                        }
                        #ns_http::field::head::Name::Host
                            if #retain => {
                                return #ns_http::field::metadata::section::rules::Disposition::Tagged(
                                    #ns_http::field::metadata::section::storage::Tag::HOST,
                                );
                            }
                        #ns_http::field::head::Name::ContentLength => {
                            return #ns_http::field::metadata::section::rules::Disposition::Tagged(
                                #ns_http::field::metadata::section::storage::Tag::CONTENT_LENGTH,
                            );
                        }
                        #ns_http::field::head::Name::Host
                        | #ns_http::field::head::Name::Te
                        | #ns_http::field::head::Name::Regular => {}
                        _ => return #ns_http::field::metadata::section::rules::Disposition::Discard,
                    }
                    #regular
                    match &#v_this.selected.target {
                        #( #arms )*
                        #path::Missing | #path::Waiting(_) =>
                            #ns_http::field::metadata::section::rules::Disposition::Discard,
                    }
                }

                fn inspect(
                    #ns_http::field::metadata::section::rules::Inspect::Method: Self::Inspect,
                    #n_input: #ns_http::field::metadata::section::rules::Observation<
                        '_,
                        Self,
                    >,
                ) -> #ns_http::field::metadata::block::Validation {
                    let (
                        #v_this,
                        #n_field,
                        #n_kept,
                    ) = #n_input.into_parts();
                    let #n_mbytes = #n_field.value;
                    #method
                    #v_this.method = #n_mkey;
                    #v_this.resolve(#n_kept)
                }

                fn commit(
                    #n_input: #ns_http::field::metadata::section::rules::Commit<'_, Self>,
                ) -> #ns_http::field::metadata::block::Validation {
                    let (#v_this, #n_tag, #n_value, #n_kept) = #n_input.into_parts();
                    match #n_tag {
                        #ns_http::field::metadata::section::storage::Tag::PATH => {
                            if ::core::matches!(#v_this.selected.target, #path::Waiting(_)) {
                                #v_this.selected.target = #path::Waiting(::core::option::Option::Some(#n_value));
                                return #v_this.resolve(#n_kept);
                            }
                        }
                        #ns_http::field::metadata::section::storage::Tag::AUTHORITY =>
                            #v_this.selected.authority = ::core::option::Option::Some(#n_value),
                        #ns_http::field::metadata::section::storage::Tag::HOST =>
                            #v_this.selected.host = ::core::option::Option::Some(#n_value),
                        #ns_http::field::metadata::section::storage::Tag::PROTOCOL => {
                            #v_this.protocol = ::core::option::Option::Some(#n_value);
                            return #v_this.resolve(#n_kept);
                        }
                        _ => {}
                    }
                    #ns_http::field::metadata::block::Validation::Valid
                }

            }
        }
    };
    Head {
        names,
        plan: built,
        causes: quote!(#cause_ty),
        method: methods.head_method_key.clone(),
    }
}
