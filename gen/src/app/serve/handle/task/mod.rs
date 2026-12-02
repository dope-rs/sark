use crate::{
    app::serve::{
        duplex::Connect,
        flat,
        handle::{self, decode, dispatch, head, tasks},
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) mod body;
pub(super) use body::Body;
pub(super) mod h2;
mod route;

pub(super) fn build(
    paths: &Paths,
    ctx: &handle::Context<'_, '_, '_>,
    disp: &dispatch::Dispatch,
    parser: &head::Head,
    tasks: &tasks::Tasks,
    body: &Body,
    h2_queued: &flat::Flat,
    h3_queued: &flat::Flat,
) -> syn::Result<proc_macro2::TokenStream> {
    let [f_core, f_tasks] = ["core", "tasks"].map(local);
    let symbols = &ctx.plan.spec.state_generics;
    let n_error = symbols.local("__error");
    let n_owner = symbols.local("__owner");
    let n_scope = symbols.local("__scope");
    let v_error = symbols.local("error");
    let g_target = ctx.plan.spec.state_generics.ident("__C");
    use quote::quote;

    let ns_core = &paths.core;
    let ns_fiber = &paths.fiber;
    let ns_http = &paths.http;

    let spec = ctx.plan.spec;
    let name = &ctx.name;
    let def = &disp.shape.generic_def;
    let pdef = &disp.shape.protocol_generic_def;
    let args = &disp.shape.generic_use;
    let mux = &disp.shape.multiplexed_generic_use;
    let bdef = &body.definition;
    let duplex = &ctx.plan.duplex;
    let raw = duplex.ty(paths, true);
    let constructor_bounds = spec.request_bounds(
        paths,
        spec.route_specs
            .iter()
            .filter(|entry| !matches!(entry.mode, crate::app::spec::Mode::Sync)),
    );
    let constructor_futures = &ctx.exec.slab_bounds;
    let constructors = duplex.constructors(
        paths,
        def,
        &quote!(#name #args),
        &quote!(#constructor_bounds #(#constructor_futures)*),
        true,
    );
    let application_bounds = quote! {
        #constructor_bounds
        #(#constructor_futures)*
        #raw: #ns_core::duplex::Session<'d>,
    };
    let metadata_bounds = spec.decode_bounds(paths);
    let ext = match duplex.connect() {
        Connect::Enabled => quote!(#ns_http::field::metadata::block::Connect::Enabled),
        Connect::Disabled => quote!(#ns_http::field::metadata::block::Connect::Disabled),
    };
    let never = quote!(::core::convert::Infallible);
    let work = &tasks.task_work_body;
    let probe = &tasks.try_wake_body;
    let fibers = ctx.exec.queued().next().is_some();
    let failure = if fibers {
        quote!(#ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::Error<#g_target>)
    } else {
        quote!(#never)
    };
    let reject = if fibers {
        quote! {
            match #n_error {
                #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::Error::Task(
                    #ns_fiber::dope::core::driver::schedule::ready::task::Error::Capacity { .. },
                ) => #ns_core::route::Reject::Unavailable,
                #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::Error::Task(
                    #ns_fiber::dope::core::driver::schedule::ready::task::Error::ParentStale
                    | #ns_fiber::dope::core::driver::schedule::ready::task::Error::WakeHopCeiling { .. },
                )
                | #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::Error::Owner(
                    #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::OwnerError::Foreign { .. }
                    | #ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::OwnerError::Stale { .. },
                ) => #ns_core::route::Reject::Internal,
            }
        }
    } else {
        quote!(match *#n_error {})
    };
    let plan_definition = &parser.plan;
    let plan = &parser.names.head_plan;
    let egress = decode::egress(
        paths,
        spec,
        &ctx.plan.entries,
        &syn::Lifetime::new("'d", proc_macro2::Span::call_site()),
    );
    let [reg, retire] = [quote!(register), quote!(try_retire)].map(|method| {
        if fibers {
            quote! {
                self.project_ref()
                    .#f_core
                    .project_ref()
                    .#f_tasks
                    .as_pin_ref()
                    .owners()
                    .#method(#n_owner)
                    .map_err(|#v_error| #v_error.cause())
            }
        } else {
            quote!(::core::result::Result::Ok(()))
        }
    });
    let (own, ret) = if fibers {
        (
            quote!(#ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::OwnerCause),
            quote!(#ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::RetireCause),
        )
    } else {
        (
            quote!(::core::convert::Infallible),
            quote!(::core::convert::Infallible),
        )
    };
    let (sarg, oarg) = if fibers {
        (quote!(#n_scope), quote!(#n_owner))
    } else {
        (quote!(_), quote!(_))
    };
    let controls = quote! {
            fn rejection(
                #n_error: &#ns_core::manifold::task::Error<Self::Admission>,
            ) -> #ns_core::route::Reject {
                match #n_error {
                    #ns_core::manifold::task::Error::Admission(#n_error) => { #reject }
                    #ns_core::manifold::task::Error::Sequence(_) => {
                        #ns_core::route::Reject::Unavailable
                    }
                    #ns_core::manifold::task::Error::Unsupported => {
                        #ns_core::route::Reject::Internal
                    }
                }
            }

            fn register(
                self: ::core::pin::Pin<&Self>,
                #oarg: #ns_fiber::dope::core::driver::schedule::ready::task::owner::Owner<
                    Self::Target,
                >,
            ) -> ::core::result::Result<(), Self::OwnerCause> {
                #reg
            }

            fn try_retire(
                self: ::core::pin::Pin<&Self>,
                #oarg: #ns_fiber::dope::core::driver::schedule::ready::task::owner::Owner<
                    Self::Target,
                >,
            ) -> ::core::result::Result<(), Self::RetireCause> {
                #retire
            }

            fn has_work(
                self: ::core::pin::Pin<&Self>,
                #sarg: #ns_fiber::dope::core::driver::schedule::ready::task::owner::Scope<
                    Self::Target,
                >,
            ) -> ::core::primitive::bool {
                #work
            }

            fn wake(
                self: ::core::pin::Pin<&mut Self>,
                #sarg: #ns_fiber::dope::core::driver::schedule::ready::task::owner::Scope<
                    Self::Target,
                >,
            ) -> bool {
                #probe
            }

    };
    let native = native(
        paths, ctx, disp, parser, tasks, body, &controls, h2_queued, h3_queued,
    )?;
    Ok(quote! {
        #bdef
        #plan_definition

        #constructors

        impl #def #ns_core::duplex::Application<'d> for #name #args
        where
            #application_bounds
        {
            type Duplex = #raw;
            const CONNECT: #ns_http::field::metadata::block::Connect = #ext;

        }

        impl #pdef #ns_core::manifold::task::app::Spec<'d>
            for #name #mux
        where
            #application_bounds
            #metadata_bounds
        {
            type Plan = #plan;
            type Egress = #egress;
            type Target = #g_target;
            type Admission = #failure;
            type OwnerCause = #own;
            type RetireCause = #ret;
        }
        #native
    })
}

fn native(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    dispatch: &dispatch::Dispatch,
    parser: &head::Head,
    tasks: &tasks::Tasks,
    body: &Body,
    controls: &proc_macro2::TokenStream,
    h2_queued: &flat::Flat,
    h3_queued: &flat::Flat,
) -> syn::Result<proc_macro2::TokenStream> {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let http = &paths.http;
    let name = &context.name;
    let core_name = &context.core_ident;
    let shape = &dispatch.shape;
    let bounds = &shape.base_bounds;
    let env = names.lifetime("env");
    let brand = names.lifetime("brand");
    let full_task = &context.exec.fiber;
    let [id, wire, mode, report, fields] = names.idents(["__ID", "__W", "__M", "__P", "__F"]);
    let turn = names.lifetime("__turn");
    let [native, work, driver, conns, life, build, parent] = names.locals([
        "__native", "__work", "__driver", "__conns", "__life", "__build", "__parent",
    ]);
    let mutable = context.exec.queued().next().is_some().then(|| quote!(mut));
    let h2 = paths
        .h2()
        .map(|h2| -> syn::Result<proc_macro2::TokenStream> {
            let (task_bounds, producer_bounds) = context.exec.task_bounds(
                paths,
                context.plan.spec,
                &body::Protocol::H2.inline(),
                &quote!(::core::convert::Infallible),
                true,
            );
            let invoke_bounds = context.plan.spec.invoke_bounds(
                paths,
                context
                    .plan
                    .spec
                    .route_specs
                    .iter()
                    .filter(|entry| !entry.upgrade),
                &body::Protocol::H2.inline(),
                &quote!(::core::convert::Infallible),
                false,
            );
            let incoming = &body.h2;
            let graph = if context
                .plan
                .entries
                .iter()
                .any(|entry| !entry.entry.guards.is_empty())
            {
                quote!(#h2::server::task::works::GuardedGraph)
            } else {
                quote!(#h2::server::task::works::PlainGraph)
            };
            let parameters = shape.native_parameters(quote! {
                #id: #fiber::Identity + 'd,
                #wire: #fiber::dope::manifold::network::wire::Spec + #env,
            });
            let arguments = shape.core.with_native(
                quote!(#fiber::manifold::runtime::Prepared<#h2::server::Target<'d, #id>>),
                &id,
                &wire,
                &h2_queued.ty,
            );
            let request = quote!(#name<#core_name #arguments, #core::life::mode::Disabled, ()>);
            let queued_type = if context.exec.queued().next().is_some() {
                h2_queued.ty.clone()
            } else {
                quote!(::core::convert::Infallible)
            };
            let actual_bounds = quote!(#bounds #task_bounds #producer_bounds #invoke_bounds);
            let selected = if context.exec.queued().next().is_some() {
                let methods = tasks::h2(paths, context, h2_queued, &request);
                quote! {
                    unsafe impl #parameters #h2::server::task::Queued<'d, #id, #request>
                        for #queued_type
                    where #actual_bounds {
                        #methods
                    }
                }
            } else {
                proc_macro2::TokenStream::new()
            };
            let task = names.local("__task");
            let this = names.local("this");
            let [f_core, f_tasks, f_quotas] = ["core", "tasks", "quotas"].map(local);
            let has_tasks = context.exec.queued().next().is_some();
            let quotas = if context.exec.queued().any(|task| task.capacity().is_some()) {
                quote!(#this.#f_quotas)
            } else {
                quote!(&mut [])
            };
            let (drive, cancel) = if has_tasks {
                (
                    quote! {
                        let #this = self.project().#f_core.project();
                        #native.drive::<#queued_type>(#this.#f_tasks, #quotas, #work, #driver)
                    },
                    quote! {
                        let #this = self.project().#f_core.project();
                        unsafe {
                            #h2::server::task::cancel(#this.#f_tasks, #quotas, #task)
                        }
                    },
                )
            } else {
                let never = names.local("__never");
                (
                    quote!((#core::manifold::server::drain::Progress::default(), false)),
                    quote! { match #task.task() {
                        #full_task::__Never(#never, _) => match *#never {},
                    } },
                )
            };
            let lifecycle = h2::task(
                paths,
                context,
                parser,
                h2,
                &parameters,
                &request,
                &actual_bounds,
            )?;
            Ok(quote! {
                impl #parameters #h2::server::task::RequestTypes<'d> for #request
                where #actual_bounds {
                    type Incoming = #incoming;
                }
                impl #parameters #h2::server::task::Worker<'d, #id> for #request
                where #actual_bounds {
                    type Task = #full_task<#brand, 'd, #id>;
                    type Work = #graph;
                    #controls
                    fn cancel(
                        self: ::core::pin::Pin<&mut Self>,
                        #task: #h2::server::task::RemovedTask<'_, Self::Task>,
                    ) -> bool { #cancel }
                    fn drive_tasks<#turn, #mode, #report, #fields>(
                        self: ::core::pin::Pin<&mut Self>,
                        #native: &mut #h2::server::task::Completion<
                            '_, 'd, #id, Self::Task, Self, #mode, #report, #fields,
                        >,
                        #work: #fiber::dope::core::driver::schedule::app::Work<#turn, 'd>,
                        #driver: &mut #fiber::dope::core::driver::Local<'d>,
                    ) -> (#core::manifold::server::drain::Progress, bool)
                    where
                        #mode: #h2::server::task::Transitions<
                            #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                        >,
                        #report: #h2::server::app::Response<
                            #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                        >,
                        #fields: #http::field::metadata::section::rules::Policy,
                    { #drive }
                }
                #selected
                #lifecycle
            })
        })
        .transpose()?;
    let h3 = paths.h3().map(|h3| {
        let (task_bounds, producer_bounds) = context.exec.task_bounds(
            paths,
            context.plan.spec,
            &body::Protocol::H3.inline(),
            &quote!(::core::convert::Infallible),
            true,
        );
        let invoke_bounds = context.plan.spec.invoke_bounds(
            paths,
            context
                .plan
                .spec
                .route_specs
                .iter()
                .filter(|entry| !entry.upgrade),
            &body::Protocol::H3.inline(),
            &quote!(::core::convert::Infallible),
            false,
        );
        let incoming = &body.h3;
        let id = names.ident("__H3_ID");
        let [observer, rotation, deadline, bytes, auth] = names.idents([
            "__Observer",
            "__Lifetime",
            "__Deadline",
            "__Buffer",
            "__Auth",
        ]);
        let scope = names.lifetime("__scope");
        let parameters = shape.native_parameters(quote!(const #id: u8,));
        let arguments = shape.core.with_native(
            quote!(#fiber::manifold::runtime::Prepared<#h3::manifold::server::Handle<'d, #id>>),
            quote!(#fiber::dope::core::driver::route::KeyTag<#id>),
            quote!(#fiber::dope::manifold::network::wire::Identity),
            &h3_queued.ty,
        );
        let drive = &tasks.h3_drive_body;
        let selected = &tasks.h3_selected;
        let resume = &tasks.resume_body;
        let cancel = &tasks.cancel_one_body;
        let task = names.local("__task");
        let begin = route::h3_begin(paths, context, parser, h3);
        let push = route::h3_push(paths, context, h3);
        let poll = route::h3_poll(paths, context, h3, &h3_queued.name);
        let finish = route::h3_finish(paths, context, h3);
        let connection = quote!(#h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #id>);
        quote! {
            impl #parameters #h3::manifold::server::Application<'d, #id>
                for #name<#core_name #arguments, #core::life::mode::Disabled, ()>
            where #bounds #task_bounds #producer_bounds #invoke_bounds {
                type Task = #full_task<#brand, 'd, #fiber::dope::core::driver::route::KeyTag<#id>>;
                type Incoming = #incoming;
                #selected
                #controls
                fn resume(
                    self: ::core::pin::Pin<&mut Self>,
                    #task: &Self::Task,
                ) -> bool { #resume }
                fn cancel(self: ::core::pin::Pin<&mut Self>, #task: Self::Task) { #cancel }
                #begin
                #push
                #poll
                #finish
                fn drive_tasks<
                    #scope, #turn, #observer, #rotation, #deadline, #bytes, #auth,
                >(
                    #mutable self: ::core::pin::Pin<&mut Self>,
                    #conns: #h3::quic::runtime::mux::router::Set<
                        #scope, 'd, #auth,
                        #h3::manifold::server::Session<
                            'd, Self, #id, #rotation, #deadline::State, #observer::Retention,
                        >,
                        #id, #bytes,
                    >,
                    #life: &mut #observer,
                    #build: bool,
                    #parent: #fiber::dope::core::driver::schedule::ready::Target<'d>,
                    #work: #fiber::dope::core::driver::schedule::app::Work<#turn, 'd>,
                    #driver: &mut #fiber::dope::core::driver::Local<'d>,
                ) -> #core::o3::mem::quota::Admission<
                    #fiber::dope::core::driver::schedule::app::step::Flow,
                >
                where
                    #observer: #core::life::Mode<#connection, #h3::quic::wire::stream::Id>
                        + #h3::manifold::server::failure::Sink<#connection>,
                    #observer::Retention: #h3::quic::stream::release::Mode,
                    #rotation: #h3::manifold::server::rotation::Policy<'d>,
                    #deadline: #h3::manifold::server::deadline::Policy<'d>,
                    #bytes: #h3::quic::stream::Retain<'d>,
                    #auth: #h3::quic::runtime::mux::auth::Mode<
                        'd, #id, Identity = #h3::quic::conn::id::Driver<'d>,
                    >,
                { #drive }
            }
        }
    });
    Ok(quote!(#h2 #h3))
}
