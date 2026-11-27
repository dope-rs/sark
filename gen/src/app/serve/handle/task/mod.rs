use crate::{
    app::serve::{
        duplex::Connect,
        handle::{self, decode, dispatch, tasks},
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) mod body;
pub(super) use body::Body;
mod finish;
pub(super) mod h2;
mod route;

pub(super) fn build(
    paths: &Paths,
    ctx: &handle::Context<'_, '_, '_>,
    disp: &dispatch::Dispatch,
    decode: &decode::Decode,
    tasks: &tasks::Tasks,
    body: &Body,
) -> proc_macro2::TokenStream {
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
    let base = &disp.shape.base_bounds;
    let def = &disp.shape.generic_def;
    let pdef = &disp.shape.protocol_generic_def;
    let args = &disp.shape.generic_use;
    let mux = &disp.shape.multiplexed_generic_use;
    let bdef = &body.definition;
    let duplex = &ctx.plan.duplex;
    let raw = duplex.ty(paths, true);
    let ext = match duplex.connect() {
        Connect::Enabled => quote!(#ns_http::field::metadata::block::Connect::Enabled),
        Connect::Disabled => quote!(#ns_http::field::metadata::block::Connect::Disabled),
    };
    let never = quote!(::core::convert::Infallible);
    let work = &tasks.task_work_body;
    let probe = &tasks.try_wake_body;
    let fibers = !ctx.exec.fibers().is_empty();
    let fixed_fibers: Vec<_> = ctx
        .exec
        .fibers()
        .iter()
        .copied()
        .filter(|(_, fiber)| !fiber.stream)
        .collect();
    let ident = quote::format_ident!("__{}Fixed", spec.name);
    let (fixed_def, fixed) = paths
        .h2()
        .map(|_| finish::define(paths, spec, &fixed_fibers, &ident))
        .unwrap_or_default();
    let failure = if fibers {
        quote!(#ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Error<#g_target>)
    } else {
        quote!(#never)
    };
    let reject = if fibers {
        quote! {
            match #n_error {
                #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Error::Task(
                    #ns_fiber::dope::core::driver::schedule::ready::task::Error::Capacity { .. },
                ) => #ns_core::route::Reject::Unavailable,
                #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Error::Task(
                    #ns_fiber::dope::core::driver::schedule::ready::task::Error::ParentStale
                    | #ns_fiber::dope::core::driver::schedule::ready::task::Error::WakeHopCeiling { .. },
                )
                | #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::Error::Owner(
                    #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::OwnerError::Foreign { .. }
                    | #ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::OwnerError::Stale { .. },
                ) => #ns_core::route::Reject::Internal,
            }
        }
    } else {
        quote!(match *#n_error {})
    };
    let decode_bounds = spec.decode_bounds(paths);
    let decoder = decode.implement(paths, def, quote!(#name #args where #decode_bounds));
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
            quote!(#ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::OwnerCause),
            quote!(#ns_fiber::dope_fiber::task::storage::fixed::schedule::queue::RetireCause),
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
    let native = native(paths, ctx, disp, decode, tasks, body, &fixed, &controls);
    quote! {
        #fixed_def
        #bdef
        #decoder

        impl #def #ns_core::duplex::Application<'d> for #name #args
        where
            #base
        {
            type Duplex = #raw;
            const CONNECT: #ns_http::field::metadata::block::Connect = #ext;

        }

        impl #pdef #ns_core::manifold::task::app::Spec<'d>
            for #name #mux
        where
            #base
        {
            type Target = #g_target;
            type Admission = #failure;
            type OwnerCause = #own;
            type RetireCause = #ret;
        }
        #native
    }
}

fn native(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    dispatch: &dispatch::Dispatch,
    decode: &decode::Decode,
    tasks: &tasks::Tasks,
    body: &Body,
    fixed: &proc_macro2::TokenStream,
    controls: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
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
    let [id, wire, mode, report, fields, select] =
        names.idents(["__ID", "__W", "__M", "__P", "__F", "__Service"]);
    let [turn, loan] = names.lives(["__turn", "__loan"]);
    let [native, work, driver, conns, life, build, parent] = names.locals([
        "__native", "__work", "__driver", "__conns", "__life", "__build", "__parent",
    ]);
    let mutable = (!context.exec.fibers().is_empty()).then(|| quote!(mut));
    let h2 = paths.h2().map(|h2| {
        let incoming = &body.h2;
        let graph = if context
            .plan
            .entries
            .iter()
            .any(|item| !item.entry.guards.is_empty())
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
        );
        let drive = &tasks.h2_drive_body;
        let consume = &tasks.h2_consume_body;
        let resume = &tasks.h2_resume_body;
        let cancel = &tasks.h2_cancel_body;
        let task_type = if context.exec.fibers().is_empty() {
            (*full_task).clone()
        } else {
            quote::format_ident!("{}H2Task", context.plan.spec.name)
        };
        let task = names.local("__task");
        let destination = names.local("__destination");
        let head = names.lifetime("__head");
        let lifecycle = h2::task(paths, context, &decode.head_ident, h2);
        quote! {
            impl #parameters #h2::server::task::Application<'d, #id>
                for #name<#core_name #arguments, #core::life::mode::Disabled, ()>
            where #bounds {
                type Task = #task_type<#brand, 'd, #id>;
                type Incoming = #incoming;
                type Fixed = #fixed;
                type Work = #graph;
                #controls
                #lifecycle
                fn resume(
                    self: ::core::pin::Pin<&mut Self>,
                    #task: #h2::server::task::TaskEntry<'_, Self::Task>,
                ) -> #core::manifold::task::response::Access<()> { #resume }
                fn cancel(
                    self: ::core::pin::Pin<&mut Self>,
                    #task: #h2::server::task::RemovedTask<'_, Self::Task>,
                ) -> bool { #cancel }
                fn consume_head<#loan, #head, #mode, #fields>(
                    self: ::core::pin::Pin<&mut Self>,
                    #task: #h2::server::task::TaskEntry<'_, Self::Task>,
                    #destination: #h2::server::task::Encoder<
                        #loan, #head, 'd, #fields, #h2::conn::event::Retirement,
                        #mode, (), (),
                        #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                    >,
                ) -> #core::manifold::task::response::Access<
                    ::core::result::Result<
                        (
                            #h2::server::task::Staged<
                                #loan, 'd, #fields, #h2::conn::event::Retirement,
                            >,
                            #core::o3::mem::slot::Occupied<
                                #head, #h2::server::task::ResponseHead<'d>,
                            >,
                        ),
                        (#h2::conn::Error, #h2::stream::Key),
                    >,
                >
                where
                    #mode: #h2::server::task::Transitions<
                        #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                    >,
                    #fields: #http::field::metadata::section::rules::Policy,
                { #consume }
                fn drive_tasks<#loan, #turn, #mode, #report, #fields, #select>(
                    #mutable self: ::core::pin::Pin<&mut Self>,
                    mut #native: #h2::server::task::Completion<
                        #loan, 'd, #id, Self, #mode, #report, #fields,
                    >,
                    #work: #fiber::dope::core::driver::schedule::app::Work<#turn, 'd>,
                    #driver: &mut #fiber::dope::core::driver::Local<'d>,
                ) -> #core::manifold::server::drain::Progress
                where
                    #mode: #h2::server::task::Transitions<
                        #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                    >,
                    #report: #h2::server::app::Response<
                        #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
                    >,
                    #fields: #http::field::metadata::section::rules::Policy,
                    #select: #h2::server::task::service::Select<'d, Self, Fields = #fields>,
                { #drive }
            }
        }
    });
    let h3 = paths.h3().map(|h3| {
        let incoming = &body.h3;
        let id = names.ident("__H3_ID");
        let [observer, rotation, deadline, policy, bytes, connections] = names.idents([
            "__Observer",
            "__Lifetime",
            "__Deadline",
            "__Packet",
            "__Buffer",
            "__Connections",
        ]);
        let parameters = shape.native_parameters(quote!(const #id: u8,));
        let arguments = shape.core.with_native(
            quote!(#fiber::manifold::runtime::Prepared<#h3::manifold::server::Handle<'d, #id>>),
            quote!(#fiber::dope::core::driver::route::KeyTag<#id>),
            quote!(#fiber::dope::manifold::network::wire::Identity),
        );
        let drive = &tasks.h3_drive_body;
        let consume = &tasks.consume_body;
        let resume = &tasks.resume_body;
        let cancel = &tasks.cancel_one_body;
        let task = names.local("__task");
        let destination = names.local("__destination");
        let out = names.lifetime("__out");
        let begin = route::h3_begin(paths, context, &decode.head_ident, h3);
        let push = route::h3_push(paths, context, h3);
        let poll = route::h3_poll(paths, context, h3);
        let finish = route::h3_finish(paths, context, h3);
        let connection = quote!(#h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #id>);
        quote! {
            impl #parameters #h3::manifold::server::Application<'d, #id>
                for #name<#core_name #arguments, #core::life::mode::Disabled, ()>
            where #bounds {
                type Task = #full_task<#brand, 'd, #fiber::dope::core::driver::route::KeyTag<#id>>;
                type Incoming = #incoming;
                #controls
                fn resume(
                    self: ::core::pin::Pin<&mut Self>,
                    #task: &Self::Task,
                ) -> #core::manifold::task::response::Access<()> { #resume }
                fn cancel(self: ::core::pin::Pin<&mut Self>, #task: Self::Task) { #cancel }
                #begin
                #push
                #poll
                #finish
                fn consume_head<#loan, #out, #observer>(
                    self: ::core::pin::Pin<&mut Self>,
                    #task: &Self::Task,
                    #destination: #h3::manifold::encoder::Encoder<
                        #loan, 'd, Self::Plan,
                        #core::o3::mem::slot::Occupied<
                            #out, #h3::manifold::encoder::Initial<
                                #observer::Retention,
                                ::core::mem::MaybeUninit<#h3::conn::io::replies::Pending<'d>>,
                            >,
                        >,
                        (), (), #observer, #connection,
                    >,
                ) -> #core::manifold::task::response::Access<
                    ::core::result::Result<
                        #core::o3::mem::slot::Occupied<
                            #out, #h3::manifold::encoder::Pending<'d, #observer::Retention>,
                        >,
                        #h3::conn::Error,
                    >,
                >
                where
                    #observer: #core::life::Mode<#connection, #h3::quic::wire::stream::Id>,
                    #observer::Retention: #h3::quic::stream::release::Mode,
                { #consume }
                fn drive_tasks<
                    #turn, #observer, #rotation, #deadline, #policy, #bytes, #connections,
                >(
                    #mutable self: ::core::pin::Pin<&mut Self>,
                    #conns: #connections,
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
                    #h3::manifold::server::Handler<
                        'd, Self, #observer, #rotation, #deadline, #policy,
                    >: #h3::quic::runtime::mux::handler::Handler<
                        'd, #id, #bytes,
                        #h3::quic::conn::id::Driver<'d>,
                        Connection = #h3::manifold::server::Session<
                            'd, Self, #id, #rotation, #deadline::State, #observer::Retention,
                        >,
                    >,
                    #connections: #h3::quic::runtime::mux::app::Set<
                        'd,
                        #h3::manifold::server::Handler<
                            'd, Self, #observer, #rotation, #deadline, #policy,
                        >,
                        #id, #bytes,
                        #h3::quic::conn::id::Driver<'d>,
                    >,
                { #drive }
            }
        }
    });
    quote!(#h2 #h3)
}
