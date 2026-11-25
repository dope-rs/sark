use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use handle::{dispatch, head};

use crate::{
    app::{
        serve::{self, handle},
        spec,
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

mod state;

pub(in crate::app::serve) fn egress<M>(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, M>],
    request: &syn::Lifetime,
    lifetime: &syn::Lifetime,
) -> TokenStream {
    let ns_core = &paths.core;
    let ns_http = &paths.http;
    let ns_fiber = &paths.fiber;
    let state = spec.state.ty();

    let bounds = entries.iter().map(|item| {
        let route = &item.entry.route;
        match item.kind {
            spec::Kind::Fiber => quote! {
                <<#route as #ns_fiber::manifold::runtime::TaskRoute<'d, #state>>::Output
                    as #ns_http::payload::response::dispatch::Response<'d, 'd, #route>>::Bound
            },
            spec::Kind::Sync | spec::Kind::Stream => quote! {
                <<#route as #ns_core::manifold::Route<#state>>::Response<#request, #lifetime>
                    as #ns_http::payload::response::dispatch::Response<#request, #lifetime, #route>>::Bound
            },
            spec::Kind::Duplex => quote! {
                #ns_http::o3::buffer::resident::bound::AtMost<0>
            },
        }
    });
    let guards = entries
        .iter()
        .flat_map(|item| item.entry.guards.iter())
        .map(|guard| {
            quote! {
                <#guard as #ns_core::route::guard::Guard<#state>>::Egress<#lifetime>
            }
        });
    bounds.chain(guards).fold(
        quote!(#ns_http::o3::buffer::resident::bound::AtMost<0>),
        |left, right| quote!(#ns_http::o3::buffer::resident::bound::Max<#left, #right>),
    )
}

pub(super) struct Decode {
    pub(super) contract: TokenStream,
    guard: Option<TokenStream>,
    method: TokenStream,
    full: TokenStream,
    pub(super) prepared_ident: syn::Ident,
    definitions: TokenStream,
}

impl Decode {
    pub(super) fn implement(
        &self,
        paths: &Paths,
        params: &TokenStream,
        target: TokenStream,
    ) -> TokenStream {
        let core = &paths.core;
        let definitions = &self.definitions;
        let decode = &self.method;
        let full = &self.full;
        let guarded = self.guard.as_ref().map(|guard| {
            quote! {
                impl #params #core::decode::Guarded<'d> for #target { #guard }
            }
        });
        quote! {
            #definitions
            impl #params #core::decode::Decode<'d> for #target { #decode }
            impl #params #core::decode::Full<'d> for #target { #full }
            #guarded
        }
    }

    pub(super) fn build<M>(
        paths: &Paths,
        spec: &spec::Spec,
        methods: &dispatch::Methods,
        head: &head::Head,
        entries: &[serve::RouteSpec<'_, M>],
        receiver: TokenStream,
        family_items: &TokenStream,
        state_loan: &syn::Lifetime,
    ) -> Self {
        let f_state = local("state");
        let symbols = &spec.state_generics;
        let n_body = symbols.local("__body");
        let [n_authrg, n_cause] = symbols.locals(["__authority_range", "__cause"]);
        let [n_plan, n_encode] = symbols.locals(["__control_plan", "__encoder"]);
        let [n_field, n_iter] = symbols.locals(["__field", "__field_iter"]);
        let [n_fields, n_fstart] = symbols.locals(["__fields", "__fields_start"]);
        let [n_first, n_head] = symbols.locals(["__first_regular", "__head"]);
        let [n_hbytes, n_hostrg] = symbols.locals(["__head_bytes", "__host_range"]);
        let [n_method] = symbols.locals(["__method"]);
        let [n_mbytes, n_mkey] = symbols.locals(["__method_bytes", "__method_key"]);
        let [n_next] = symbols.locals(["__next"]);
        let [n_pproto] = symbols.locals(["__planned_protocol"]);
        let [n_ptarg] = symbols.locals(["__planned_target"]);
        let [n_prep] = symbols.locals(["__prepared"]);
        let [n_range, n_req] = symbols.locals(["__range", "__request"]);
        let n_reqtgt = symbols.local("__request_target");
        let [n_rproto] = symbols.locals(["__route_protocol"]);
        let [n_select, n_target] = symbols.locals(["__selection", "__target"]);
        let n_trange = symbols.local("__target_range");
        let [v_error] = symbols.locals(["error"]);
        let [n_error] = symbols.locals(["__error"]);
        let n_result = symbols.local("__outcome");
        let n_slot = symbols.local("__slot");
        let [v_len, v_head] = symbols.locals(["content_length", "head"]);
        let l_input = spec.state_generics.lifetime("req");
        let [g_e, g_f, g_g, g_t] =
            spec.state_generics.idents(["__E", "__F", "__G", "__T"]);

        let ns_core = &paths.core;
        let ns_http = &paths.http;

        let method = spec.state_generics.ident("__SARK_METHOD");
        let path = spec.state_generics.ident("__SARK_PATH");
        let auth = spec.state_generics.ident("__SARK_AUTHORITY");
        let proto = spec.state_generics.ident("__SARK_PROTOCOL");
        let prefix = spec.state_generics.ident("__SARK_PREFIX");
        let head_ty = &head.names.prepared_ident;
        let plan = &head.names.head_plan;
        let cause = &head.names.cause;
        let matcher = &head.full_head_matcher;
        let arms = &head.planned_route_arms;
        let key = &methods.head_method_key;
        let app = match &spec.state {
            spec::State::Bound(_) => quote!(#receiver.#f_state),
            spec::State::Empty(_) => quote!(#ns_core::manifold::EmptyState::REF),
        };

        let state = state::State::build(paths, spec, head, entries, family_items);
        let exec = &state.prepared;
        let exec_ident = &state.prepared_ident;
        let scope = &state.scope;
        let parameters = scope.declaration();
        let driver_parameters = spec.driver_scope(entries.iter().map(|item| item.entry)).declaration();
        let arguments = scope.application();
        let lives = &scope.lifetimes;
        let args = &scope.arguments;
        let context_bounds = spec.request_bounds(paths, entries.iter().map(|item| item.entry));
        let environment = symbols.lifetime("env");
        let phase = symbols.ident("__Phase");
        let typed_head = quote!(#head_ty #arguments);
        let request = &state.request;
        let guarded = &state.guarded;
        let guarded_routed = &state.guarded_routed;
        let guarded_methods = &state.guarded_methods;
        let state_ty = spec.state.ty();
        let error_id = format_ident!("{}ProjectError", spec.name);
        let vis = &spec.vis;
        let mut slots = TokenStream::new();
        let mut variants = TokenStream::new();
        let mut prepared_variants = TokenStream::new();
        let mut errors = TokenStream::new();
        let mut error_parameters = Vec::new();
        let mut error_arguments = Vec::new();
        let mut rejects = TokenStream::new();
        let mut never = TokenStream::new();
        let mut admits = TokenStream::new();
        let mut project = TokenStream::new();
        for (index, item) in entries.iter().enumerate() {
            let entry = item.entry;
            let route = &entry.route;
            let schema = entry.schema(paths, state_ty, &environment);
            let slot_scope = spec.request_scope(::core::iter::once(entry));
            let slot_parameters = slot_scope.declaration();
            let slot_arguments = slot_scope.application();
            let slot_bounds = spec.request_bounds(paths, ::core::iter::once(entry));
            let variant = &item.prepared;
            let slot = &item.request;
            let projected = quote! {
                <<#schema as #ns_core::route::Schema>::Head
                    as #ns_core::request::raw::Projection<#schema>>::Data<
                        #ns_http::field::metadata::section::storage::Bytes,
                    >
            };
            let parsed = if entry.guards.is_empty() {
                projected.clone()
            } else {
                quote! {
                    #ns_core::request::raw::Parsed<
                        #ns_core::request::Head<
                            #ns_http::field::metadata::section::storage::Bytes,
                            <#schema as #ns_core::route::Schema>::Frame,
                        >,
                        #schema,
                    >
                }
            };
            let length = quote!(::core::option::Option<::core::primitive::usize>);
            let duplex_length =
                (item.kind == spec::Kind::Duplex).then(|| quote!(content_length: #length,));
            let (kind, first, last) = match item.kind {
                spec::Kind::Sync => (quote!(Sync), quote!(SyncOpen), quote!(SyncFinished)),
                spec::Kind::Fiber => (quote!(Task), quote!(TaskOpen), quote!(TaskFinished)),
                spec::Kind::Stream => (quote!(Unsupported), quote!(UnsupportedOpen), quote!(UnsupportedFinished)),
                spec::Kind::Duplex => (quote!(Duplex), quote!(DuplexOpen), quote!(DuplexFinished)),
            };
            let open_variant = format_ident!("{variant}Open");
            let finished_variant = format_ident!("{variant}Finished");
            let body_index = (item.kind == spec::Kind::Sync).then(|| quote!(<Self::Body>));
            let (prepared_type, prepared) = match item.kind {
                spec::Kind::Sync | spec::Kind::Stream =>
                    (quote!(()), quote!(::core::mem::drop(self.head))),
                spec::Kind::Fiber | spec::Kind::Duplex => {
                    prepared_variants.extend(quote!(#variant(#slot #slot_arguments),));
                    (quote!(#exec), quote!(#exec_ident::#variant(self)))
                }
            };
            slots.extend(quote! {
                #[doc(hidden)]
                #vis struct #slot #slot_parameters
                where #slot_bounds
                { head: #projected, #duplex_length }
                impl #driver_parameters #ns_core::decode::state::Slot<'d, #exec> for #slot #slot_arguments
                where #context_bounds
                {
                    type Body = <#schema as #ns_core::route::Schema>::Body;
                    type Kind = #ns_core::decode::exec::#kind;
                    type Prepared = #prepared_type;
                    fn prepare(self) -> Self::Prepared { #prepared }
                    fn open<#phase: #ns_core::decode::state::Set>(
                        self, body: #phase::#first #body_index,
                    ) -> #request<#( #lives, )* #( #args, )* #phase> {
                        #request::#open_variant(self, body)
                    }
                    fn finished<#phase: #ns_core::decode::state::Set>(
                        self, body: #phase::#last #body_index,
                    ) -> #request<#( #lives, )* #( #args, )* #phase> {
                        #request::#finished_variant(self, body)
                    }
                }
            });
            variants.extend(quote!(#variant(#parsed, #length),));
            if item.kind == spec::Kind::Duplex {
                let error = symbols.ident(&format!("__Error{index}"));
                errors.extend(quote!(#variant(#error),));
                error_arguments.push(quote!(<#schema as #ns_core::route::Project>::Error<#l_input>));
                error_parameters.push(error);
                rejects.extend(quote! {
                    #error_id::#variant(#n_error) =>
                        <#schema as #ns_core::route::Project>::reject(#n_error),
                });
                never.extend(quote! {
                    Self::#variant(#n_error) => #ns_core::route::Never::never(#n_error),
                });
            }
            if let Some(guard) = handle::guard_type(&entry.guards) {
                let method = entry.method.http_token(paths);
                let open = format_ident!("{variant}Open");
                let finished = format_ident!("{variant}Finished");
                let (enter, leave) = match item.kind {
                    spec::Kind::Duplex => (quote!(duplex), quote!(duplex)),
                    spec::Kind::Sync => (
                        quote!(sync_open::<<#schema as #ns_core::route::Schema>::Body, _, _>),
                        quote!(sync_done::<<#schema as #ns_core::route::Schema>::Body, _, _>),
                    ),
                    spec::Kind::Fiber | spec::Kind::Stream => (quote!(open), quote!(finished)),
                };
                let extra = (item.kind == spec::Kind::Duplex).then(|| quote!(#v_len,));
                let length_field = (item.kind == spec::Kind::Duplex)
                    .then(|| quote!(content_length: #v_len,));
                for (phase, resolve) in [(&open, enter), (&finished, leave)] {
                    admits.extend(quote! {
                        #guarded::#phase(#v_head, #extra #n_body) => {
                            let #n_result = #ns_core::decode::dispatch::Destination
                                ::admit::<#schema, #guard, #state_ty>(
                                    #n_encode, #v_head, &#method, #app,
                                );
                            let (#v_head, #n_body) =
                                <#g_g as #ns_core::decode::state::admit::Resolve<#g_f>>::#resolve(
                                    #n_result, #n_body,
                                )?;
                            let #v_head = <<#schema as #ns_core::route::Schema>::Head
                                as #ns_core::request::raw::Read<#schema>>::project(#v_head);
                            ::core::ops::ControlFlow::Continue(#request::#phase(
                                #slot { head: #v_head, #length_field },
                                #n_body,
                            ))
                        },
                    });
                }
            }
            match item.kind {
                spec::Kind::Sync => project.extend(quote! {
                    #request::#finished_variant(#n_slot, #n_body) => {
                        #ns_core::decode::dispatch::Destination::dispatch::<#route, #state_ty>(
                            #n_encode, #n_slot.head, #n_body, #app,
                        )
                    },
                    #request::#open_variant(.., #n_body) => match #n_body {},
                }),
                spec::Kind::Fiber | spec::Kind::Stream | spec::Kind::Duplex => project.extend(quote! {
                    #request::#open_variant(.., #n_body) | #request::#finished_variant(.., #n_body) => match #n_body {},
                }),
            }
        }
        let flow = &state.definition;
        let plan_definition = &head.plan;
        let (error_ty, error_def, reject) = if errors.is_empty() {
            (
                quote!(::core::convert::Infallible),
                TokenStream::new(),
                quote!(match #v_error {}),
            )
        } else {
            (
                quote!(#error_id<#( #error_arguments, )*>),
                quote! {
                    #[doc(hidden)]
                    #vis enum #error_id<#( #error_parameters, )*> {
                        #errors
                    }
                    impl<#( #error_parameters: #ns_core::route::Never, )*>
                        #ns_core::route::Never for #error_id<#( #error_parameters, )*>
                    {
                        fn never<#g_t>(self) -> #g_t {
                            match self { #never }
                        }
                    }
                },
                quote!(match #v_error { #rejects }),
            )
        };
        let prepared_definition = (!prepared_variants.is_empty()).then(|| quote! {
            #[doc(hidden)]
            #vis enum #exec_ident #parameters
            where #context_bounds
            { #prepared_variants }
        });
        let definitions = quote! {
            #plan_definition
            #slots
            #[doc(hidden)]
            #vis enum #head_ty #parameters
            where #context_bounds
            { #variants }
            #prepared_definition
            #flow
            #error_def
        };
        let target = quote! {
            let #n_trange = match #n_plan.form() {
                #ns_http::field::metadata::block::Form::Connect => #n_authrg.clone(),
                _ => #n_ptarg.clone(),
            }.ok_or(#ns_core::decode::HeadError::BadRequest)?;
            let #n_reqtgt = #n_fields.target(#n_trange.clone())
                .ok_or(#ns_core::decode::HeadError::BadRequest)?;
        };
        let full = quote! {
            const #method: &[::core::primitive::u8] = #ns_http::field::head::Name::Method.wire();
            const #path: &[::core::primitive::u8] = #ns_http::field::head::Name::Path.wire();
            const #auth: &[::core::primitive::u8] = #ns_http::field::head::Name::Authority.wire();
            const #proto: &[::core::primitive::u8] = #ns_http::field::head::Name::Protocol.wire();
            let mut #n_mbytes = ::core::option::Option::None;
            let mut #n_ptarg = ::core::option::Option::None;
            let mut #n_authrg = ::core::option::Option::None;
            let mut #n_hostrg = ::core::option::Option::None;
            let mut #n_pproto = ::core::option::Option::None;
            let mut #n_iter = #n_fields.ranges();
            let #n_first = loop {
                let (#n_field, #n_range) = match #n_iter.next() {
                    ::core::option::Option::Some(#n_next) => #n_next,
                    ::core::option::Option::None => {
                        break ::core::option::Option::None;
                    }
                };
                if #n_field.name.first() != ::core::option::Option::Some(&b':') {
                    break ::core::option::Option::Some((#n_field, #n_range));
                }
                match #n_field.name {
                    #method => #n_mbytes = ::core::option::Option::Some(#n_field.value),
                    #path => #n_ptarg = ::core::option::Option::Some(#n_range),
                    #auth => #n_authrg = ::core::option::Option::Some(#n_range),
                    #proto => #n_pproto = ::core::option::Option::Some(#n_range),
                    _ => {}
                }
            };
            let #n_mbytes = #ns_http::field::metadata::map::record::Span::from_slice(
                #n_mbytes.ok_or(#ns_core::decode::HeadError::BadRequest)?,
            );
            #target
            let #n_target: &[::core::primitive::u8] = if #n_plan.form()
                == #ns_http::field::metadata::block::Form::Connect
            {
                b"*"
            } else {
                #n_reqtgt.as_bytes()
            };
            let #n_hbytes = #n_fields.as_bytes();
            let #n_rproto = #n_pproto.as_ref().map(|#n_range| {
                #n_hbytes.get(#n_range.clone())
                    .ok_or(#ns_core::decode::HeadError::BadRequest)
            }).transpose()?;
            #key
            let #n_method = #n_mkey.ok_or(#ns_core::decode::HeadError::NotFound)?;
            #matcher
            ::core::result::Result::Err(#ns_core::decode::HeadError::NotFound)
        };
        let selected = quote! {
            #target
            let #n_fstart = if #n_plan.form()
                == #ns_http::field::metadata::block::Form::Connect
            {
                0
            } else {
                #n_trange.end
            };
            let #n_iter = match #n_fields.iter_from(#n_fstart) {
                ::core::result::Result::Ok(#n_fields) => #n_fields,
                ::core::result::Result::Err(#n_cause) => {
                    return ::core::result::Result::Err(
                        #ns_core::decode::HeadError::Storage(#n_cause),
                    );
                }
            };
            match #n_select.route.as_ref() {
                #( #arms, )*
                ::core::option::Option::None => {
                    ::core::result::Result::Err(#ns_core::decode::HeadError::NotFound)
                }
            }
        };
        let bound = egress(paths, spec, entries, state_loan,
            &syn::Lifetime::new("'d", proc_macro2::Span::call_site()));
        let (guard, guards) = if !admits.is_empty() {
            (
                Some(quote! {
                    #[inline(always)]
                    fn try_admit<
                        #g_e: #ns_core::decode::dispatch::Destination<'d>,
                        #g_f: #ns_core::decode::state::admit::Bodies,
                        #g_g: #ns_core::decode::state::admit::Resolve<#g_f>,
                    >(
                        &self,
                        #n_req: #ns_core::decode::request::Guarded<Self::Guarded<#g_f>>,
                        #n_encode: #g_e,
                    ) -> #ns_core::decode::Admission<'d, Self, #g_e, #g_f, #g_g> {
                        match #n_req.into_state() {
                            #admits
                        }
                    }
                }),
                quote!(+ #ns_core::decode::Guarded<'d>),
            )
        } else {
            (None, TokenStream::new())
        };
        let contract = quote! {
            for<#l_input> #ns_core::decode::Decode<
                'd,
                Head = #typed_head,
                Guarded<#ns_core::decode::state::Routed> = #guarded_routed,
                Prepared = #exec,
                Plan = #plan,
                Cause = #cause,
                Error<#l_input> = #error_ty,
                Egress = #bound,
            >
            #guards
            + #ns_core::decode::Full<'d>
        };
        let full = quote! {
            #[inline(always)]
            fn try_prefixed<const #prefix: ::core::primitive::usize>(
                &self,
                #n_head: #ns_http::field::metadata::section::state::RetainedHead<
                    #ns_http::field::metadata::packed::Decoded<#ns_http::o3::buffer::pool::Span, #prefix>,
                    #ns_http::field::metadata::section::state::Selected<
                        #ns_http::field::metadata::section::rules::RetainRaw<#prefix>,
                    >,
                >,
            ) -> ::core::result::Result<Self::Head, #ns_core::decode::HeadError<Self::Cause>> {
                let #n_fields = #n_head.fields();
                let #n_plan = *#n_head.control();
                #full
            }
        };
        let tokens = quote! {
            type Head = #typed_head;
            type Prepared = #exec;
            #guarded_methods
            type Plan = #plan;
            type Cause = #cause;
            type Error<#l_input> = #error_ty;
            type Egress = #bound;

            fn reject<#l_input>(#v_error: Self::Error<#l_input>) -> #ns_core::route::Reject {
                #reject
            }

            #[inline(always)]
            fn try_full(
                &self,
                #n_head: #ns_http::field::metadata::section::state::RetainedHead<
                    #ns_http::field::metadata::packed::Decoded,
                    #ns_http::field::metadata::section::state::Selected<
                        #ns_http::field::metadata::section::rules::RetainRaw,
                    >,
                >,
            ) -> ::core::result::Result<
                Self::Head,
                #ns_core::decode::HeadError<Self::Cause>,
            > {
                #ns_core::decode::Full::try_prefixed::<0>(self, #n_head)
            }

            #[inline(always)]
            fn try_head(
                &self,
                #n_head: #ns_http::field::metadata::section::state::RetainedHead<
                    <#plan as #ns_http::field::metadata::section::Policy>::Block,
                    #ns_http::field::metadata::section::state::Selected<#plan>,
                >,
            ) -> ::core::result::Result<
                Self::Head,
                #ns_core::decode::HeadError<Self::Cause>,
            > {
                let #n_fields = #n_head.fields();
                let #n_plan = *#n_head.control();
                let #n_select = #n_head.selection().as_ref();
                let #n_ptarg = #n_select.target.clone();
                let #n_authrg = #n_select.authority.clone();
                let #n_hostrg = #n_select.host.clone();
                #selected
            }

            #[inline(always)]
            fn try_dispatch<#g_e: #ns_core::decode::dispatch::Destination<'d>>(
                &self,
                #n_prep: #ns_core::decode::state::Ready<'d, Self::Prepared>,
                #n_encode: #g_e,
            ) -> ::core::result::Result<#g_e::Output, #g_e::Failure> {
                match #n_prep {
                    #project
                }
            }

        };
        Self {
            contract,
            guard,
            method: tokens,
            full,
            prepared_ident: state.prepared_ident,
            definitions,
        }
    }
}
