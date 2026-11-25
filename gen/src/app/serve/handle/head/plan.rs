use crate::{
    app::{route, serve::duplex, spec},
    runtime::paths::Paths,
};

pub(super) struct Plan<'a> {
    pub(super) spec: &'a spec::Spec,
    pub(super) variants: &'a [proc_macro2::TokenStream],
    pub(super) names: &'a super::Names,
    pub(super) matcher: &'a proc_macro2::TokenStream,
    pub(super) connect: duplex::Connect,
    pub(super) arms: &'a [proc_macro2::TokenStream],
    pub(super) method: &'a proc_macro2::TokenStream,
    pub(super) requests: &'a [syn::Ident],
    pub(super) declaration: Option<&'a proc_macro2::TokenStream>,
    pub(super) arguments: Option<&'a proc_macro2::TokenStream>,
    pub(super) bounds: &'a proc_macro2::TokenStream,
}

impl Plan<'_> {
    pub(super) fn build(&self, paths: &Paths) -> proc_macro2::TokenStream {
        let symbols = &self.spec.state_generics;
        let [n_field, n_input] = symbols.locals(["__field", "__input"]);
        let [n_known, n_method] = symbols.locals(["__known", "__method"]);
        let [n_mbytes] = symbols.locals(["__method_bytes"]);
        let [n_mkey, n_name] = symbols.locals(["__method_key", "__name"]);
        let [n_proto, n_kept] = symbols.locals(["__protocol", "__retained"]);
        let n_rproto = symbols.local("__route_protocol");
        let [n_tag, n_target] = symbols.locals(["__tag", "__target"]);
        let [n_value, v_this] = symbols.locals(["__value", "this"]);
        use quote::quote;

        let ns_core = &paths.core;
        let ns_http = &paths.http;
        let vis = &self.spec.vis;
        let requests = self.requests;
        let declaration = self.declaration;
        let arguments = self.arguments;
        let bounds = self.bounds;
        let constraints = (!bounds.is_empty()).then(|| quote!(where #bounds));
        let variants = self.variants;
        let plan = &self.names.head_plan_ident;
        let route = &self.names.head_route_ident;
        let select = &self.names.head_selection_ident;
        let matcher = self.matcher;
        let retain = quote! {
            false #(
                || <#requests as #ns_core::route::Schema>::AUTHORITY
            )*
        };
        let connect = self.spec.route_specs.iter().any(|entry| {
            matches!(entry.method, route::Method::Connect) && entry.protocol.is_none()
        });
        let protocol = match self.connect {
            duplex::Connect::Enabled => quote! {
                #ns_http::field::metadata::section::rules::Disposition::Tagged(
                    #ns_http::field::metadata::section::storage::Tag::PROTOCOL,
                )
            },
            duplex::Connect::Disabled => {
                quote!(#ns_http::field::metadata::section::rules::Disposition::Discard)
            }
        };
        let classic = connect.then(|| quote! {
            fn connect(&mut self) {
                if self.selected.route.is_none()
                    && self.method == ::core::option::Option::Some(#ns_http::method::Known::Connect)
                    && self.selected.target.is_none()
                    && self.protocol.is_none()
                {
                    self.selected.route = Self::select(
                        #ns_http::method::Known::Connect, b"*", ::core::option::Option::None,
                    );
                }
            }
        });
        let mutable = connect.then(|| quote!(mut));
        let finish = connect.then(|| quote!(self.connect();));
        let regular = connect.then(|| quote!(#v_this.connect();));
        let arms = self.arms;
        let method = self.method;
        let (key, proto) = match variants.is_empty() {
            true => (quote!(_), quote!(_)),
            false => (quote!(#n_method), quote!(#n_rproto)),
        };

        quote! {
            enum #route #declaration {
                #( #variants )*
            }

            #[doc(hidden)]
            #vis struct #plan #declaration {
                method: ::core::option::Option<
                    #ns_http::method::Known,
                >,
                protocol: ::core::option::Option<::core::ops::Range<::core::primitive::usize>>,
                selected: #select #arguments,
            }

            #[doc(hidden)]
            #vis struct #select #declaration {
                route: ::core::option::Option<#route #arguments>,
                target: ::core::option::Option<::core::ops::Range<::core::primitive::usize>>,
                authority: ::core::option::Option<::core::ops::Range<::core::primitive::usize>>,
                host: ::core::option::Option<::core::ops::Range<::core::primitive::usize>>,
            }

            impl #declaration ::core::default::Default for #plan #arguments {
                fn default() -> Self {
                    Self {
                        method: ::core::option::Option::None,
                        protocol: ::core::option::Option::None,
                        selected: #select {
                            route: ::core::option::Option::None,
                            target: ::core::option::Option::None,
                            authority: ::core::option::Option::None,
                            host: ::core::option::Option::None,
                        },
                    }
                }
            }

            impl #declaration #plan #arguments #constraints {
                #[inline(always)]
                fn select(
                    #key: #ns_http::method::Known,
                    #n_target: &[::core::primitive::u8],
                    #proto: ::core::option::Option<&[::core::primitive::u8]>,
                ) -> ::core::option::Option<#route #arguments> {
                    #matcher
                    ::core::option::Option::None
                }

                #classic

                fn resolve(
                    &mut self,
                    #n_kept: &[::core::primitive::u8],
                ) -> #ns_http::field::metadata::block::Validation {
                    if self.selected.route.is_some() {
                        return #ns_http::field::metadata::block::Validation::Valid;
                    }
                    let (#n_method, #n_target) = match (self.method, self.selected.target.clone()) {
                        (
                            ::core::option::Option::Some(#n_method),
                            ::core::option::Option::Some(#n_target),
                        ) => (#n_method, #n_target),
                        _ => return #ns_http::field::metadata::block::Validation::Valid,
                    };
                    let #n_rproto = match self.protocol.as_ref() {
                        ::core::option::Option::Some(#n_proto) => {
                            let ::core::option::Option::Some(#n_proto) =
                                #n_kept.get(#n_proto.clone())
                            else {
                                return #ns_http::field::metadata::block::Validation::Malformed;
                            };
                            ::core::option::Option::Some(#n_proto)
                        }
                        ::core::option::Option::None => ::core::option::Option::None,
                    };
                    let ::core::option::Option::Some(#n_target) = #n_kept.get(#n_target) else {
                        return #ns_http::field::metadata::block::Validation::Malformed;
                    };
                    self.selected.route = Self::select(#n_method, #n_target, #n_rproto);
                    #ns_http::field::metadata::block::Validation::Valid
                }
            }

            impl #declaration #ns_http::field::metadata::section::Policy for #plan #arguments
                #constraints
            {
                type Selection = #select #arguments;
                type Block = #ns_http::field::metadata::section::storage::Fields;

                fn finish(#mutable self) -> Self::Selection {
                    #finish
                    self.selected
                }
            }

            impl #declaration #ns_http::field::metadata::section::rules::Plan for #plan #arguments
                #constraints
            {
                type Inspect = #ns_http::field::metadata::section::rules::Inspect;
                const SKIP_DISCARDED: ::core::primitive::bool = true;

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
                            return if #connect || #retain {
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
                    match #v_this.selected.route.as_ref() {
                        #( #arms )*
                        ::core::option::Option::None =>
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
                            #v_this.selected.target = ::core::option::Option::Some(#n_value);
                            return #v_this.resolve(#n_kept);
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
    }
}
