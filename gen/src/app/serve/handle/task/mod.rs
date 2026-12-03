use crate::{
    app::serve::{
        duplex::Connect,
        flat,
        handle::{self, decode, dispatch, head, task::body::Body, tasks},
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) mod body;
pub(super) mod h2;
mod route;

pub(super) fn build(
    paths: &Paths,
    ctx: &handle::Context<'_, '_, '_>,
    disp: &dispatch::Dispatch,
    parser: &head::Head,
    tasks: &tasks::Tasks,
    body: &Body,
    h2_queue: &flat::Flat,
    h3_queue: &flat::Flat,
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
    let ctor_b = spec.requests(
        paths,
        spec.route_specs
            .iter()
            .filter(|entry| !matches!(entry.mode, crate::app::spec::Mode::Sync)),
    );
    let ctor_f = &ctx.exec.slab_bounds;
    let ctors = duplex.constructors(
        paths,
        def,
        &quote!(#name #args),
        &quote!(#ctor_b #(#ctor_f)*),
        true,
    );
    let app_b = quote! {
        #ctor_b
        #(#ctor_f)*
        #raw: #ns_core::duplex::Session<'d>,
    };
    let meta_b = spec.decode(paths);
    let ext = match duplex.connect() {
        Connect::Enabled => quote!(#ns_http::field::metadata::block::Connect::Enabled),
        Connect::Disabled => quote!(#ns_http::field::metadata::block::Connect::Disabled),
    };
    let never = quote!(::core::convert::Infallible);
    let work = &tasks.task_work_body;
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
    let plan_def = &parser.plan;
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

    };
    let native = native(
        paths, ctx, disp, parser, tasks, body, &controls, h2_queue, h3_queue,
    )?;
    Ok(quote! {
        #bdef
        #plan_def

        #ctors

        impl #def #ns_core::duplex::Application<'d> for #name #args
        where
            #app_b
        {
            type Duplex = #raw;
            const CONNECT: #ns_http::field::metadata::block::Connect = #ext;

        }

        impl #pdef #ns_core::manifold::task::app::Spec<'d>
            for #name #mux
        where
            #app_b
            #meta_b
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
    h2_queue: &flat::Flat,
    h3_queue: &flat::Flat,
) -> syn::Result<proc_macro2::TokenStream> {
    use quote::quote;
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let http = &paths.http;
    let name = &context.name;
    let core_id = &context.core_ident;
    let shape = &dispatch.shape;
    let bounds = &shape.base_bounds;
    let env = names.lifetime("env");
    let brand = names.lifetime("brand");
    let full = &context.exec.fiber;
    let [id, wire, mode, report, fields] = names.idents(["__ID", "__W", "__M", "__P", "__F"]);
    let turn = names.lifetime("__turn");
    let [
        native,
        work,
        driver,
        conns,
        life,
        build,
        parent,
        requests,
        registry,
        index,
        limits,
    ] = names.locals([
        "__native",
        "__work",
        "__driver",
        "__conns",
        "__life",
        "__build",
        "__parent",
        "__requests",
        "__registry",
        "__index",
        "__limits",
    ]);
    let mutable = context.exec.queued().next().is_some().then(|| quote!(mut));
    let h2 = paths
        .h2()
        .map(|h2| -> syn::Result<proc_macro2::TokenStream> {
            let (task_b, prod_b) = context.exec.task_bounds(
                paths,
                context.plan.spec,
                &quote!(::core::convert::Infallible),
                &quote!(::core::convert::Infallible),
            );
            let invoke_b = context.plan.spec.invocations(
                paths,
                context
                    .plan
                    .spec
                    .route_specs
                    .iter()
                    .filter(|entry| !entry.mode.is_upgrade()),
                &quote!(::core::convert::Infallible),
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
            let params = shape.parameters(quote! {
                #id: #fiber::Identity + 'd,
                #wire: #fiber::dope::manifold::network::wire::Spec + #env,
            });
            let call_a = shape.core.with_native(
                quote!(#fiber::manifold::runtime::Prepared<#h2::server::Target<'d, #id>>),
                &id,
                &wire,
                &h2_queue.ty,
            );
            let ctor = quote!(#name<#core_id #call_a, #core::life::mode::Disabled, ()>);
            let request = quote!(#core_id #call_a);
            let queue_t = if context.exec.queued().next().is_some() {
                h2_queue.ty.clone()
            } else {
                quote!(::core::convert::Infallible)
            };
            let actual_b = quote!(#bounds #task_b #prod_b #invoke_b);
            let selected = if context.exec.queued().next().is_some() {
                let methods = tasks::h2(paths, context, h2_queue, incoming);
                quote! {
                    unsafe impl #params #h2::server::task::raw::Queued<'d, #id, #request>
                        for #queue_t
                    where #actual_b {
                        #methods
                    }
                }
            } else {
                proc_macro2::TokenStream::new()
            };
            let task = names.local("__task");
            let [call, observe] = names.locals(["__call", "__observe"]);
            let this = names.local("this");
            let [f_tasks, f_quotas] = ["tasks", "quotas"].map(local);
            let active = context.exec.queued().next().is_some();
            let carrier = names.local("__connection");
            let [capacity, stream, owner, cause] =
                names.locals(["__capacity", "__stream", "__owner", "__cause"]);
            let removed = names.lifetime("__removed");
            let (idx_type, reg_type, new_idx, new_reg, count, take, close) =
                if active {
                    (
                        quote!(#core::o3::depot::map::direct::Table<#h2::stream::Key, #full<#brand, 'd, #id>>),
                        quote!(#h2::server::task::registry::Table),
                        quote!(#core::o3::depot::map::direct::Table::try_new(#capacity)),
                        quote!(#h2::server::task::registry::Table::new(#capacity)),
                        quote!(#index.len()),
                        quote!(#registry.take_stream(#index, #stream)),
                        quote!(#registry.close(self.as_mut(), #index, #requests, #owner, #observe);),
                    )
                } else {
                    (
                        quote!(()),
                        quote!(()),
                        quote!(::core::result::Result::Ok(())),
                        quote!(()),
                        quote!(0),
                        quote!(::core::option::Option::None),
                        proc_macro2::TokenStream::new(),
                    )
                };
            let quotas = if context.exec.queued().any(|task| task.capacity().is_some()) {
                quote!(#this.#f_quotas)
            } else {
                quote!(&mut [])
            };
            let (drive, cancel) = if active {
                (
                    quote! {
                        let #this = self.project();
                        #native.drive::<Self, #fields, #queue_t>(
                            #this.#f_tasks, #quotas, #requests, #registry, #index,
                            #driver, #carrier, #limits,
                        )
                    },
                    quote! {
                        let #this = self.project();
                        unsafe {
                            #task.cancel(#this.#f_tasks, #quotas, #call, #observe)
                        }
                    },
                )
            } else {
                (
                    quote!((#core::manifold::server::drain::Progress::default(), false)),
                    quote! { match *#task.task() {} },
                )
            };
            let plan = &parser.names.head_plan;
            let egress = decode::egress(
                paths, context.plan.spec, &context.plan.entries,
                &syn::Lifetime::new("'d", proc_macro2::Span::call_site()),
            );
            let target = quote!(#h2::server::Target<'d, #id>);
            let scope = names.local("__scope");
            let error = names.local("__error");
            let task_t = if active {
                quote!(#full<#brand, 'd, #id>)
            } else {
                quote!(::core::convert::Infallible)
            };
            let (own, ret) = if active {
                (
                    quote!(#fiber::dope::core::executor::task::storage::fixed::schedule::queue::OwnerCause),
                    quote!(#fiber::dope::core::executor::task::storage::fixed::schedule::queue::RetireCause),
                )
            } else {
                (quote!(::core::convert::Infallible), quote!(::core::convert::Infallible))
            };
            let [register, retire] = [quote!(register), quote!(try_retire)].map(|method| {
                if active {
                    quote!(self.project_ref().#f_tasks.as_pin_ref().owners().#method(#owner).map_err(|#error| #error.cause()))
                } else {
                    quote!(::core::result::Result::Ok(()))
                }
            });
            let (has, awake) = if active {
                (
                    quote!(match self.project_ref().#f_tasks.as_pin_ref().owners().readiness(#scope) {
                        #fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Idle => false,
                        #fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Ready
                        | #fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Pending => true,
                    }),
                    quote!(self.project().#f_tasks.as_mut().scope().as_mut().try_wake(#scope)),
                )
            } else {
                (
                    quote!(false),
                    quote!(#fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Idle),
                )
            };
            let oarg = if active { quote!(#owner) } else { quote!(_) };
            let sarg = if active { quote!(#scope) } else { quote!(_) };
            let effects = quote! {
                fn register(self: ::core::pin::Pin<&Self>, #oarg: #fiber::dope::core::driver::schedule::ready::task::owner::Owner<#target>) -> Result<(), Self::OwnerCause> { #register }
                fn try_retire(self: ::core::pin::Pin<&Self>, #oarg: #fiber::dope::core::driver::schedule::ready::task::owner::Owner<#target>) -> Result<(), Self::RetireCause> { #retire }
                fn has_work(self: ::core::pin::Pin<&Self>, #sarg: #fiber::dope::core::driver::schedule::ready::task::owner::Scope<#target>) -> bool { #has }
                fn wake(self: ::core::pin::Pin<&mut Self>, #sarg: #fiber::dope::core::driver::schedule::ready::task::owner::Scope<#target>) -> #fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake { #awake }
            };
            let (life_op, rows) = h2::task(paths, context, parser, h2, &h2_queue.ty, &ctor)?;
            let app = h2::application(paths, context, h2);
            Ok(quote! {
                #app
                impl #params #h2::server::task::raw::Worker<'d, #id> for #request
                where #actual_b {
                    type Task = #task_t;
                    type Plan = #plan;
                    type Egress = #egress;
                    type OwnerCause = #own;
                    type RetireCause = #ret;
                    type Work = #graph;

                    fn index(
                        #capacity: #core::o3::depot::capacity::Count,
                    ) -> ::core::result::Result<Self::Index, #core::o3::alloc::Error> {
                        #new_idx
                    }

                    fn registry(
                        #capacity: ::core::num::NonZero<u32>,
                    ) -> Self::Registry {
                        #new_reg
                    }

                    fn task_count(#index: &Self::Index) -> usize {
                        #count
                    }

                    fn take_task<#removed>(
                        #registry: &#removed mut Self::Registry,
                        #index: &mut Self::Index,
                        #stream: #h2::stream::Key,
                    ) -> ::core::option::Option<#h2::server::task::raw::Removed<#removed, Self::Task>> {
                        #take
                    }

                    fn close_tasks<#mode>(
                        #mutable self: ::core::pin::Pin<&mut Self>,
                        #registry: &mut Self::Registry,
                        #index: &mut Self::Index,
                        #requests: &mut #h2::server::task::raw::Requests<Self::Incoming, 9>,
                        #owner: #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                        #observe: &mut #mode,
                    )
                    where
                        #mode: #core::life::Mode<
                            #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                            #h2::stream::Key,
                        >,
                    {
                        #close
                        if let ::core::result::Result::Err(#cause) =
                            <Self as #h2::server::task::raw::Worker<'d, #id>>::try_retire(
                                self.as_ref(),
                                #fiber::dope::core::driver::schedule::ready::task::owner::Owner::from(#owner),
                            )
                        {
                            #core::life::Mode::diagnostic(#observe, &#cause);
                        }
                    }
                    #effects
                    fn cancel<#mode>(
                        self: ::core::pin::Pin<&mut Self>,
                        #task: #h2::server::task::raw::Removed<'_, Self::Task>,
                        #call: #core::life::exchange::Id<
                            #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                            #h2::stream::Key,
                        >,
                        #observe: &mut #mode,
                    )
                    where #mode: #core::life::Mode<
                        #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                        #h2::stream::Key,
                    > { #cancel }
                    fn drive_tasks<#turn, #mode, #report, #fields>(
                        self: ::core::pin::Pin<&mut Self>,
                        #native: &mut #h2::server::task::raw::Turn<
                            '_, #turn, 'd,
                            #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                            #mode, #report,
                        >,
                        #carrier: &mut #h2::conn::machine::Connection<
                            'd, #h2::ServerRole, #fields,
                            #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                        >,
                        #requests: &mut #h2::server::task::raw::Requests<Self::Incoming, 9>,
                        #registry: &mut Self::Registry,
                        #index: &mut Self::Index,
                        #limits: &#h2::server::Config,
                        #driver: &mut #fiber::dope::core::driver::Local<'d>,
                    ) -> (#core::manifold::server::drain::Progress, bool)
                    where
                        #mode: #core::life::Mode<#fiber::dope::manifold::network::listener::conn::Id<'d, #id>, #h2::stream::Key, Observer: #h2::server::task::timers::Transitions>,
                        #report: #h2::server::app::Response<#core::life::exchange::Id<
                            #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                            #h2::stream::Key,
                        >>,
                        #fields: #http::field::metadata::section::rules::Policy,
                    { #drive }
                    #life_op
                }
                unsafe impl #params #h2::server::task::raw::RowSelect<'d, #id, 9>
                    for #request
                where #actual_b {
                    type Incoming = #incoming;
                    type Evidence = #h2::conn::event::Retirement;
                    type Index = #idx_type;
                    type Registry = #reg_type;
                    #rows
                }
                #selected
            })
        })
        .transpose()?;
    let h3 = paths.h3().map(|h3| {
        let (task_b, prod_b) = context.exec.task_bounds(
            paths,
            context.plan.spec,
            &quote!(()),
            &quote!(::core::convert::Infallible),
        );
        let invoke_b = context.plan.spec.invocations(
            paths,
            context
                .plan
                .spec
                .route_specs
                .iter()
                .filter(|entry| !entry.mode.is_upgrade()),
            &quote!(()),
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
        let params = shape.parameters(quote!(const #id: u8,));
        let call_a = shape.core.with_native(
            quote!(#fiber::manifold::runtime::Prepared<#h3::manifold::server::Handle<'d, #id>>),
            quote!(#fiber::dope::core::driver::route::KeyTag<#id>),
            quote!(#fiber::dope::manifold::network::wire::Identity),
            &h3_queue.ty,
        );
        let request = quote!(#name<#core_id #call_a, #core::life::mode::Disabled, ()>);
        let actual_b = quote!(#bounds #task_b #prod_b #invoke_b);
        let drive = &tasks.h3_drive_body;
        let selected = &tasks.h3_selected;
        let resume = &tasks.resume_body;
        let cancel = &tasks.cancel_one_body;
        let task = names.local("__task");
        let begin = route::h3_begin(paths, context, parser, h3);
        let push = route::h3_push(paths, context, h3);
        let poll = route::h3_poll(paths, context, h3, &h3_queue.name);
        let finish = route::h3_finish(paths, context, h3);
        let conn = quote!(#h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #id>);
        quote! {
            impl #params #h3::manifold::server::raw::Application<'d, #id> for #request
            where #actual_b {
                type Task = #full<#brand, 'd, #fiber::dope::core::driver::route::KeyTag<#id>>;
                type Incoming = #incoming;
                #selected
                #controls
                fn resume(
                    self: ::core::pin::Pin<&mut Self>,
                    #task: &Self::Task,
                ) -> ::core::ops::ControlFlow<()> { #resume }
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
                    #observer: #core::life::Mode<#conn, #h3::quic::wire::stream::Id>
                        + #h3::manifold::server::failure::Sink<#conn>,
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
