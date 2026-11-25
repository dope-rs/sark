use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{inputs, serve::handle},
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(in crate::app::serve::handle) struct Body {
    pub(in crate::app::serve::handle) definition: TokenStream,
    pub(in crate::app::serve::handle) runtime: TokenStream,
    pub(in crate::app::serve::handle) family: TokenStream,
}

pub(in crate::app::serve::handle) fn build(paths: &Paths, ctx: &handle::Context<'_, '_, '_>) -> Body {
    let ns_core = &paths.core;
    let ns_fiber = &paths.fiber;
    let ns_http = &paths.http;
    let spec = ctx.plan.spec;
    let vis = &spec.vis;
    let symbols = &spec.state_generics;
    let state = spec.state.ty();
    let [f_core, f_ids, f_makers] = ["core", "ids", "task_producers"].map(local);
    let [f_state, f_time, f_quotas] = ["state", "timer", "quotas"].map(local);
    let [n_build, n_error, n_insert] = symbols.locals(["__build", "__error", "__insert"]);
    let [n_make, n_req, n_task, n_id] = symbols.locals(["__producer", "__request", "__task", "__sark_id"]);
    let [n_target, n_owner, n_parent] = symbols.locals(["__target", "__owner", "__parent"]);
    let [v_this, v_build, v_error] = symbols.locals(["this", "builder", "error"]);
    let [v_loan, v_parent, v_field] = symbols.locals(["loan", "parent", "field"]);
    let [v_ready, v_mode, v_event] = symbols.locals(["ready", "mode", "event"]);
    let [v_ledger, v_budget, v_input] = symbols.locals(["ledger", "budget", "input"]);
    let [v_request, v_connection, v_obs] = symbols.locals(["request_limit", "connection_limit", "observer"]);
    let v_release = symbols.local("release");
    let [g_d, g_o, g_e, g_c, g_s, g_obs] =
        symbols.idents(["__Data", "__Origin", "__Evidence", "__Connection", "__Stream", "__Observer"]);
    let l_loan = symbols.lifetime("__loan");

    let ident = quote::format_ident!("{}TaskBody", spec.name);
    let push_id = quote::format_ident!("{}TaskPush", spec.name);
    let step_id = quote::format_ident!("{}TaskStep", spec.name);
    let fibers = ctx.exec.fibers();
    let mut variants = Vec::new();
    let mut native = Vec::new();
    let mut push_variants = Vec::new();
    let mut push_types = Vec::new();
    let mut step_types = Vec::new();
    let mut reject_push = TokenStream::new();
    let mut observe_push = TokenStream::new();
    let mut reject_step = TokenStream::new();
    let mut max_body = TokenStream::new();
    let mut end = TokenStream::new();
    let mut pushes = TokenStream::new();
    let mut steps = TokenStream::new();
    let mut admits = TokenStream::new();
    let mut releases = TokenStream::new();
    let mut drops = TokenStream::new();
    let mut built = TokenStream::new();
    let mut slots = TokenStream::new();
    let entries = ctx.plan.entries.iter().map(|item| item.entry);
    let (_, prepared) = spec.prepared(entries.clone());
    let parameters = spec.driver_scope(entries.clone()).declaration();
    let context_bounds = spec.request_bounds(paths, entries);
    let [v_head, v_storage, v_boundary, v_sequence] =
        symbols.locals(["head", "storage", "boundary", "sequence"]);
    let g_storage = symbols.ident("__Storage");

    for (item, fiber) in fibers {
        let route = item.route();
        let var = item.prepared();
        let request = quote!(<#route as #ns_fiber::manifold::runtime::TaskRoute<'d, #state>>::Request);
        let own = quote!(<#request as #ns_core::route::Own>);
        let mode = quote!(<#own::Mode as #ns_core::route::Mode>);
        let builder = quote!(#own::TaskBuilder<'d>);
        let receiver = quote!(#ns_core::body::stream::Stream<#ns_core::body::flow::Construction<'d, #builder>>);
        let build = quote!(<#receiver as #ns_core::body::Build<'d>>);
        let slot = item.request();
        let slot_arguments = spec.request_scope(core::iter::once(item.route.entry)).application();
        let seed = if matches!(fiber.body, inputs::Body::Discarded) {
            quote! {
                ::core::mem::drop(#v_storage);
                match #v_build.finish_seed(#v_boundary) {
                    ::core::result::Result::Ok(()) => ::core::result::Result::Ok(#v_mode),
                    ::core::result::Result::Err(#v_error) =>
                        ::core::result::Result::Err(#ns_core::body::buffered::Transition::Body(#v_error)),
                }
            }
        } else {
            quote! {
                match #v_build.try_seed(#v_storage, #v_boundary) {
                    ::core::result::Result::Ok(()) => ::core::result::Result::Ok(#v_mode),
                    ::core::result::Result::Err(#ns_core::body::buffered::Transition::Body(#v_error)) =>
                        ::core::result::Result::Err(#ns_core::body::buffered::Transition::Body(#v_error)),
                    ::core::result::Result::Err(#ns_core::body::buffered::Transition::Build(#v_error)) =>
                        ::core::result::Result::Err(#ns_core::body::buffered::Transition::Build(
                            #push_id::#var(#v_mode.into_native(#v_error)),
                        )),
                }
            }
        };
        slots.extend(quote! {
            impl #parameters #ns_core::decode::state::TaskSlot<'d, #prepared>
                for #slot #slot_arguments
            where
                #context_bounds
            {
                type Request = #request;

                fn start(
                    self,
                    #v_sequence: &<<#prepared as #ns_core::decode::request::Prepared<'d>>::Family
                        as #ns_core::decode::state::Family<'d, #prepared>>::Sequence,
                ) -> Result<
                    (#ns_http::request::Id<'d>, #builder),
                    #ns_core::decode::dispatch::Error<
                        ::core::convert::Infallible, ::core::convert::Infallible,
                        #ns_core::route::Reject,
                    >,
                > {
                    let #n_id = match #v_sequence.try_next() {
                        ::core::result::Result::Ok(#n_id) => #n_id,
                        ::core::result::Result::Err(#v_error) =>
                            return ::core::result::Result::Err(
                                #ns_core::decode::dispatch::Error::Sequence(#v_error),
                            ),
                    };
                    let Self { head: #v_head } = self;
                    let #v_head = <<#request as #ns_core::route::Schema>::Head
                        as #ns_core::request::raw::Projection<#request>>::retain(#v_head);
                    match #own::start_stream(#v_head, #n_id) {
                        ::core::result::Result::Ok(#v_build) =>
                            ::core::result::Result::Ok((#n_id, #v_build)),
                        ::core::result::Result::Err(#v_error) =>
                            ::core::result::Result::Err(#ns_core::decode::dispatch::Error::Invalid(
                                #own::reject(#v_error),
                            )),
                    }
                }

                fn native(
                    #n_id: #ns_http::request::Id<'d>,
                    #v_build: #mode::Native<#receiver>,
                ) -> <<#prepared as #ns_core::decode::request::Prepared<'d>>::Family
                    as #ns_core::decode::state::Family<'d, #prepared>>::Native
                {
                    #ident::#var { id: #n_id, body: #v_build }
                }

                fn seed<#g_storage>(
                    #v_mode: #own::Mode,
                    #v_build: &mut #receiver,
                    #v_storage: Option<#g_storage>,
                    #v_boundary: #ns_core::manifold::stream::Boundary,
                ) -> Result<
                    #own::Mode,
                    #ns_core::body::buffered::Transition<
                        <<#prepared as #ns_core::decode::request::Prepared<'d>>::Family
                            as #ns_core::decode::state::Family<'d, #prepared>>::PushError>,
                >
                where
                    #g_storage: #ns_core::body::buffered::Store<'d,
                        Output = #ns_core::o3::buffer::segments::Shape<
                            #ns_core::o3::buffer::resident::Shared<'d>>>,
                {
                    use #ns_core::route::Mode as _;
                    #seed
                }
            }
        });
        let step_error = quote!(#mode::Native<<#builder as #ns_core::route::TaskBuild<'d>>::StepError>);
        variants.push(var);
        native.push(quote!(#mode::Native<#receiver>));

        step_types.push(step_error);
        reject_step.extend(quote! {
            #step_id::#var(#v_error) =>
                <#builder as #ns_core::route::TaskBuild<'d>>::reject(#mode::from_native(#v_error)),
        });
        max_body.extend(quote! {
            #ident::#var { body: #v_build, .. } => {
                let (_, #v_build) = #mode::native_mut(#v_build);
                #build::max_body(#v_build)
            },
        });
        end.extend(quote! {
            #ident::#var { body: #v_build, .. } => {
                let (_, #v_build) = #mode::native_mut(#v_build);
                #build::try_end(#v_build)
            },
        });

        if matches!(fiber.body, inputs::Body::Discarded) {
            pushes.extend(quote! {
                #ident::#var { body: #v_build, .. } => {
                    let (_, #v_build) = #mode::native_mut(#v_build);
                    match #build::try_discard(
                        #v_build, <#g_d as #ns_core::body::receive::Data<'d>>::len(&#v_input),
                    ) {
                        ::core::result::Result::Ok(()) =>
                            #ns_core::body::stream::Push::Discarded(#v_input),
                        ::core::result::Result::Err(#v_error) =>
                            #ns_core::body::stream::Push::Refused { input: #v_input, error: #v_error },
                    }
                },
            });
        } else {
            let error = quote!(<#builder as #ns_core::route::Push<'d>>::Error);
            push_variants.push(var);
            push_types.push(quote!(#mode::Native<#error>));

            reject_push.extend(quote! {
                #push_id::#var(#v_error) =>
                    <#builder as #ns_core::route::Push<'d>>::reject_push(#mode::from_native(#v_error)),
            });
            observe_push.extend(quote! {
                #push_id::#var(#v_error) => {
                    let (_, #v_error) = #mode::native_mut(#v_error);
                    <#builder as #ns_core::route::Push<'d>>::observe(#v_error, #v_obs);
                },
            });
            pushes.extend(quote! {
                #ident::#var { body: #v_build, .. } => {
                    let (#v_mode, #v_build) = #mode::native_mut(#v_build);
                    let #v_field = ::core::ptr::NonNull::from(#v_build);
                    let mut #v_build = unsafe { #v_loan.reborrow().project(#v_field) };
                    match <#receiver as #ns_core::body::Push<'d, #g_d>>::try_push(
                        &mut #v_build, #v_ledger, #v_event, #v_input, #v_request, #v_connection,
                    ) {
                        #ns_core::body::stream::Push::Accepted =>
                            #ns_core::body::stream::Push::Accepted,
                        #ns_core::body::stream::Push::Discarded(#v_input) => match #v_input {},
                        #ns_core::body::stream::Push::Refused { input: #v_input, error: #v_error } =>
                            #ns_core::body::stream::Push::Refused { input: #v_input, error: #v_error },
                        #ns_core::body::stream::Push::Failed(#v_error) =>
                            #ns_core::body::stream::Push::Failed(#v_error),
                        #ns_core::body::stream::Push::Rejected(#v_error) =>
                            #ns_core::body::stream::Push::Rejected(
                                #push_id::#var(#v_mode.into_native(#v_error)),
                            ),
                    }
                },
            });
        }
        steps.extend(quote! {
            #ident::#var { body: #v_build, .. } => {
                let (#v_mode, #v_build) = #mode::native_mut(#v_build);
                let #v_field = ::core::ptr::NonNull::from(#v_build);
                let #v_build = unsafe { #v_loan.project(#v_field) };
                match #build::try_step(#v_build, #v_ledger, #v_event, #v_budget) {
                    #ns_core::body::stream::Drive::NeedInput => #ns_core::body::stream::Drive::NeedInput,
                    #ns_core::body::stream::Drive::Pending => #ns_core::body::stream::Drive::Pending,
                    #ns_core::body::stream::Drive::Ready(#v_ready) =>
                        #ns_core::body::stream::Drive::Ready(unsafe { #v_ready.project(#v_parent) }),
                    #ns_core::body::stream::Drive::Rejected { loan: #v_loan, error: #v_error } =>
                        #ns_core::body::stream::Drive::Rejected {
                            loan: unsafe { #v_loan.project(#v_parent) }, error: #v_error,
                        },
                    #ns_core::body::stream::Drive::Failed { loan: #v_loan, error: #v_error } => {
                        let #v_error = match #v_error {
                            #ns_core::body::flow::Error::LengthMismatch =>
                                #ns_core::body::flow::Error::LengthMismatch,
                            #ns_core::body::flow::Error::Credit(#v_error) =>
                                #ns_core::body::flow::Error::Credit(#v_error),
                            #ns_core::body::flow::Error::Build(#v_error) =>
                                #ns_core::body::flow::Error::Build(
                                    #step_id::#var(#v_mode.into_native(#v_error)),
                                ),
                            #ns_core::body::flow::Error::Release { build: #v_error, error: #v_release } =>
                                #ns_core::body::flow::Error::Release {
                                    build: #step_id::#var(#v_mode.into_native(#v_error)),
                                    error: #v_release,
                                },
                        };
                        #ns_core::body::stream::Drive::Failed {
                            loan: unsafe { #v_loan.project(#v_parent) }, error: #v_error,
                        }
                    }
                }
            },
        });
        admits.extend(quote! {
            #ident::#var { body: #v_build, .. } => {
                let (_, #v_build) = #mode::native_mut(#v_build);
                let #v_field = ::core::ptr::NonNull::from(#v_build);
                let #v_ready = unsafe { #v_ready.project(#v_field) };
                match #build::try_admit(#v_ready, #v_ledger, #v_event) {
                    ::core::result::Result::Ok(#v_ready) =>
                        ::core::result::Result::Ok(unsafe { #v_ready.project(#v_parent) }),
                    ::core::result::Result::Err((#v_loan, #v_event, #v_error)) =>
                        ::core::result::Result::Err((
                            unsafe { #v_loan.project(#v_parent) }, #v_event, #v_error,
                        )),
                }
            },
        });
        releases.extend(quote! {
            #ident::#var { body: #v_build, .. } => {
                let (_, #v_build) = #mode::native_mut(#v_build);
                let #v_field = ::core::ptr::NonNull::from(#v_build);
                #ns_core::body::stream::Stream::into_release(unsafe { #v_loan.project(#v_field) })
            },
        });
        drops.extend(quote! {
            #ident::#var { body: #v_build, .. } => {
                let (_, #v_build) = #mode::native_mut(#v_build);
                let #v_field = ::core::ptr::NonNull::from(#v_build);
                #build::drop_ready(unsafe { #v_ready.project(#v_field) });
            },
        });

        let field = syn::Index::from(fiber.slot);
        let flat = crate::app::serve::flat::name(spec, true);
        let kind = item.phase("Future");
        let rejected = quote! {
            let (_, #v_build) = #mode::native_mut(#v_build);
            let #v_field = ::core::ptr::NonNull::from(#v_build);
            #build::drop_ready(unsafe { #v_ready.project(#v_field) });
        };
        let admission = item.scheduled_admission(paths, symbols, fiber, rejected);
        let debit = fiber.quota.map(|index| quote!(#v_this.#f_quotas[#index] -= 1;));
        built.extend(quote! {
            #ident::#var { id: #n_id, body: #v_build } => {
                let #n_id = *#n_id;
                #admission
                let (_, #v_build) = #mode::native_mut(#v_build);
                let #v_field = ::core::ptr::NonNull::from(#v_build);
                let #n_req = #build::into_output(unsafe { #v_ready.project(#v_field) });
                let #n_make = #v_this.#f_makers.#field;
                let #n_task = #n_make((
                    #n_req.into(),
                    *#v_this.#f_state,
                    *#v_this.#f_time,
                ));
                let #n_task = #n_insert.insert((#flat::#kind { future: #n_task, id: #n_id }, #n_target));
                #debit
                ::core::result::Result::Ok(#n_task)
            },
        });
    }
    let never = quote!(::core::convert::Infallible);
    let has = !fibers.is_empty();
    let ty = if has { quote!(#ident<'d, #(#native),*>) } else { never.clone() };
    let push_ty = if push_types.is_empty() { never.clone() } else { quote!(#push_id<#(#push_types),*>) };
    let step_ty = if has { quote!(#step_id<#(#step_types),*>) } else { never.clone() };
    let body_def = has.then(|| quote! {
        #vis enum #ident<'d, #(#variants),*> {
            #(#variants { id: #ns_http::request::Id<'d>, body: #variants },)*
        }
        #[derive(::core::fmt::Debug)]
        #vis enum #step_id<#(#variants),*> { #(#variants(#variants),)* }
    });
    let push_def = (!push_types.is_empty()).then(|| quote! {
        #vis enum #push_id<#(#push_variants),*> { #(#push_variants(#push_variants),)* }
    });
    let sequence = if has {
        quote!(&self.#f_core.#f_ids)
    } else {
        quote!(&())
    };
    let observe = if push_types.is_empty() {
        quote!(match *#v_error {})
    } else {
        quote!(match #v_error { #observe_push })
    };
    let borrowed = |arms: TokenStream| {
        if has {
            quote!(match unsafe { &mut *#v_parent.as_ptr() } { #arms })
        } else {
            quote!(match *unsafe { &mut *#v_parent.as_ptr() } {})
        }
    };
    let max_body = if has { quote!(match #n_build { #max_body }) } else { quote!(match *#n_build {}) };
    let end = if has { quote!(match #n_build { #end }) } else { quote!(match *#n_build {}) };
    let pushes = borrowed(pushes);
    let steps = borrowed(steps);
    let admits = borrowed(admits);
    let releases = borrowed(releases);
    let drops = borrowed(drops);
    let built = borrowed(built);
    let project_app = has.then(|| quote! {
        let mut #v_this = self.project().#f_core.project();
    });
    let family_sequence = if has {
        quote!(#ns_http::request::Seq<'d>)
    } else {
        quote!(())
    };
    Body {
        family: family(&family_sequence, &ty, &push_ty),
        definition: quote!(#body_def #push_def #slots),
        runtime: quote! {
            type Build = #ty;
            type PushError = #push_ty;
            type StepError = #step_ty;

            fn sequence(&self) -> &<<Self::Prepared as #ns_core::decode::request::Prepared<'d>>::Family
                as #ns_core::decode::state::Family<'d, Self::Prepared>>::Sequence {
                #sequence
            }

            fn reject_step(#n_error: Self::StepError) -> #ns_core::route::Reject {
                match #n_error { #reject_step }
            }

            fn reject_push(#n_error: Self::PushError) -> #ns_core::route::Reject {
                match #n_error { #reject_push }
            }

            fn observe_push<#g_c: Copy, #g_s: Copy, #g_obs: #ns_core::life::Observer<#g_c, #g_s>>(
                #v_error: &mut Self::PushError,
                #v_obs: &mut #g_obs,
            ) {
                #observe
            }

            fn max_body(#n_build: &mut Self::Build) -> usize { #max_body }
            fn try_end(#n_build: &mut Self::Build) -> Result<(), #ns_core::body::Error> { #end }

            fn try_push<#g_d, #g_o, #g_e>(
                #v_loan: &mut #ns_core::body::credit::Loan<&mut Self::Build, #g_o>,
                #v_ledger: &mut #ns_core::body::credit::raw::Ledger<'_, #g_o>,
                #v_event: &mut #g_e,
                #v_input: #g_d,
                #v_request: #ns_core::body::credit::Limits,
                #v_connection: #ns_core::body::credit::Limits,
            ) -> #ns_core::body::stream::Push<#g_d, Self::PushError, #g_d>
            where
                #g_o: #ns_core::body::credit::Origin,
                #g_e: #ns_core::body::credit::Evidence,
                #g_d: #ns_core::body::receive::Data<'d,
                    Storage: #ns_core::body::buffered::Store<'d,
                        Output = #ns_core::o3::buffer::segments::Shape<
                            #ns_core::o3::buffer::resident::Shared<'d>>>>,
            {
                use #ns_core::route::Mode as _;
                let #v_parent = #v_loan.as_mut_ptr();
                #pushes
            }

            fn try_step<#l_loan, #g_o: #ns_core::body::credit::Origin, #g_e: #ns_core::body::credit::Evidence>(
                mut #v_loan: #ns_core::body::credit::Loan<&#l_loan mut Self::Build, #g_o>,
                #v_ledger: &mut #ns_core::body::credit::raw::Ledger<'_, #g_o>,
                #v_event: &mut #g_e,
                #v_budget: ::core::num::NonZero<usize>,
            ) -> #ns_core::body::stream::Drive<
                #ns_core::body::credit::Loan<&#l_loan mut Self::Build, #g_o>, Self::StepError,
            >
            where
                Self: #l_loan,
            {
                use #ns_core::route::Mode as _;
                let #v_parent = #v_loan.as_mut_ptr();
                #steps
            }

            fn try_admit<#l_loan, #g_o: #ns_core::body::credit::Origin, #g_e: #ns_core::body::credit::Evidence>(
                mut #v_ready: #ns_core::body::Ready<
                    #ns_core::body::credit::Loan<&#l_loan mut Self::Build, #g_o>>,
                #v_ledger: &mut #ns_core::body::credit::raw::Ledger<'_, #g_o>,
                #v_event: #g_e,
            ) -> Result<
                #ns_core::body::Ready<&#l_loan mut Self::Build, true>,
                (#ns_core::body::credit::Loan<&#l_loan mut Self::Build, #g_o>, #g_e, #ns_core::body::Error),
            >
            where
                Self: #l_loan,
            {
                let #v_parent = #v_ready.as_mut_ptr();
                #admits
            }

            fn release<#g_o: #ns_core::body::credit::Origin>(
                mut #v_loan: #ns_core::body::credit::Loan<
                    #ns_core::o3::mem::slot::Occupied<'_, Self::Build>, #g_o>,
            ) -> #ns_core::body::credit::Release<#g_o> {
                let #v_parent = #v_loan.as_mut_ptr();
                #releases
            }

            fn drop_ready(
                mut #v_ready: #ns_core::body::Ready<
                    #ns_core::o3::mem::slot::Occupied<'_, Self::Build>, true>,
            ) {
                let #v_parent = #v_ready.as_mut_ptr();
                #drops
            }

            fn try_built(
                self: ::core::pin::Pin<&mut Self>,
                mut #v_ready: #ns_core::body::Ready<
                    #ns_core::o3::mem::slot::Occupied<'_, Self::Build>, true>,
                #n_target: Self::Target,
                #n_owner: #ns_fiber::dope::core::driver::schedule::ready::task::owner::Owner<Self::Target>,
                #n_parent: #ns_fiber::dope::core::driver::schedule::ready::Target<'d>,
            ) -> Result<Self::Task, #ns_core::manifold::task::Error<Self::Admission>> {
                let #n_parent = #ns_fiber::context::wake::RootWaker::from(#n_parent);
                #project_app
                let #v_parent = #v_ready.as_mut_ptr();
                #built
            }
        },
    }
}

pub(in crate::app::serve::handle) fn family(
    sequence: &TokenStream,
    native: &TokenStream,
    push_error: &TokenStream,
) -> TokenStream {
    quote! {
        type Sequence = #sequence;
        type Native = #native;
        type PushError = #push_error;
    }
}
