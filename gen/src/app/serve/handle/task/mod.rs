use crate::{
    app::serve::{
        bounds::Schema,
        duplex::Connect,
        flat,
        handle::{
            self, decode, dispatch, head,
            task::{body::Body, h2::worker},
            tasks,
        },
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) mod body;
pub(super) mod h2;
mod ingress;
mod route;

fn handler(paths: &Paths, core: &syn::Ident, slot: usize) -> proc_macro2::TokenStream {
    let runtime = &paths.core;
    let [makers, state, timer] = ["task_producers", "state", "timer"].map(local);
    let slot = syn::Index::from(slot);
    quote::quote!(#runtime::manifold::task::Handler { make: &#core.#makers.#slot, state: #core.#state, timer: #core.#timer })
}

pub(super) fn build(
    ctx: &handle::Context<'_, '_, '_>,
    disp: &dispatch::Dispatch,
    parser: &head::Head,
    body: &Body,
    h2_queue: &flat::Flat,
    h3_queue: &flat::Flat,
) -> syn::Result<proc_macro2::TokenStream> {
    let paths = ctx.paths;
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
    let Schema {
        requests, heads, ..
    } = &ctx.plan.schema;
    let ext = match duplex.connect() {
        Connect::Enabled => quote!(#ns_http::field::metadata::block::Connect::Enabled),
        Connect::Disabled => quote!(#ns_http::field::metadata::block::Connect::Disabled),
    };
    let never = quote!(::core::convert::Infallible);
    let fibers = ctx.exec.queued().next().is_some();
    let failure = if fibers {
        quote!(#ns_fiber::dope::core::executor::task::storage::fixed::schedule::queue::Error<#g_target>)
    } else {
        quote!(#never)
    };
    let plan_def = &parser.plan;
    let plan = &parser.names.head_plan;
    let egress = decode::egress(
        paths,
        spec,
        &ctx.plan.entries,
        &syn::Lifetime::new("'d", proc_macro2::Span::call_site()),
    );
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
    let (h2_def, native) = worker::build(paths, ctx, disp, parser, h2_queue)?;
    let quic = h3(ctx, disp, parser, body, h3_queue, fibers);
    Ok(quote! {
        #h2_def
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
            #requests #heads
        {
            type Plan = #plan;
            type Egress = #egress;
            type Target = #g_target;
            type Admission = #failure;
            type OwnerCause = #own;
            type RetireCause = #ret;
        }
        #native
        #quic
    })
}

fn h3(
    context: &handle::Context<'_, '_, '_>,
    dispatch: &dispatch::Dispatch,
    parser: &head::Head,
    body: &Body,
    h3_queue: &flat::Flat,
    fibers: bool,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let paths = context.paths;
    let Some((h3, calls)) = &context.h3 else {
        return proc_macro2::TokenStream::new();
    };
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let name = &context.name;
    let core_id = &context.core_ident;
    let shape = &dispatch.shape;
    let base = &shape.base_bounds;
    let brand = names.lifetime("brand");
    let full = &context.exec.fiber;
    let turn = names.lifetime("__turn");
    let [f_core, f_tasks] = ["core", "tasks"].map(local);
    let [n_owner, n_scope, v_error] = names.idents(["__owner", "__scope", "error"]);
    let work = if fibers {
        quote!(!matches!(
            self.project_ref().#f_core.project_ref().#f_tasks.as_pin_ref().owners().readiness(#n_scope),
            #fiber::dope::core::executor::task::storage::fixed::schedule::queue::Wake::Idle
        ))
    } else {
        quote!(false)
    };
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
    let (sarg, oarg) = if fibers {
        (quote!(#n_scope), quote!(#n_owner))
    } else {
        (quote!(_), quote!(_))
    };
    let controls = quote! {
            fn register(
                self: ::core::pin::Pin<&Self>,
                #oarg: #fiber::dope::core::driver::schedule::ready::task::owner::Owner<
                    Self::Target,
                >,
            ) -> ::core::result::Result<(), Self::OwnerCause> {
                #reg
            }

            fn try_retire(
                self: ::core::pin::Pin<&Self>,
                #oarg: #fiber::dope::core::driver::schedule::ready::task::owner::Owner<
                    Self::Target,
                >,
            ) -> ::core::result::Result<(), Self::RetireCause> {
                #retire
            }

            fn has_work(
                self: ::core::pin::Pin<&Self>,
                #sarg: #fiber::dope::core::driver::schedule::ready::task::owner::Scope<
                    Self::Target,
                >,
            ) -> ::core::primitive::bool {
                #work
            }

    };
    let [work, driver, conns, life, parent] =
        names.idents(["__work", "__driver", "__conns", "__life", "__parent"]);

    let routes = &calls.routes;
    let makers = &calls.makers;
    let (incoming, release) = &body.h3;
    let [origin, id, lane, rotation, auth] =
        names.idents(["__Origin", "__H3_ID", "__X", "__Lifetime", "__Auth"]);
    let [loan, scope] = names.lives(["__loan", "__scope"]);
    let params = shape.parameters(quote!(const #id: u8,));
    let call_a = shape.core.with_native(
        quote!(#fiber::manifold::runtime::Prepared<#h3::manifold::server::Handle<'d, #id>>),
        quote!(#fiber::dope::core::driver::route::KeyTag<#id>),
        quote!(#fiber::dope::manifold::network::wire::Identity),
        &h3_queue.ty,
    );
    let request = quote!(#name<#core_id #call_a, #core::life::mode::Disabled, ()>);
    let actual_b = quote!(#base #routes #makers);
    let tasks::Tasks {
        drive,
        resume,
        cancel,
    } = tasks::Tasks::build(context, h3_queue, h3, fibers);
    let (queued, mutable) = if fibers {
        (h3_queue.ty.clone(), Some(quote!(mut)))
    } else {
        (quote!(::core::convert::Infallible), None)
    };
    let task = names.ident("__task");
    let begin = ingress::build(paths, context, parser, h3);
    let push = route::h3_push(paths, context, h3);
    let poll = route::h3_poll(paths, context, h3, &h3_queue.name);
    let finish = route::h3_finish(paths, context, h3);
    let http = &paths.http;
    let [
        root,
        ledger,
        buffers,
        native,
        head,
        boundary,
        source,
        budget,
    ] = names.idents([
        "__root",
        "__ledger",
        "__buffers",
        "__native",
        "__head",
        "__boundary",
        "__source",
        "__budget",
    ]);
    let inputs = quote!(#loan, #scope, #origin, #lane);
    let plan = quote!(#lane: #h3::manifold::server::lane::Plan<'d, #id, App = Self>,);
    let retain = quote!(#lane::Recv: #h3::dope_quic::stream::Retain<'d>,);
    let bounds = quote! {
        Self: #loan,
        #origin: #core::body::credit::Origin,
        #plan
    };
    let receiver = quote!(mut #root: #h3::manifold::server::raw::Receiver<
            #loan, 'd, #lane, #origin, #id
        >);
    let ledger = quote!(#ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>);
    let buffers = quote!(#buffers: &#h3::manifold::server::raw::Buffers<'d>);
    let native = quote!(#native: &mut #h3::manifold::server::task::ingress::head::Head<
            '_, #scope, 'd, #lane, #id,
        >);
    quote! {
        impl #params #h3::manifold::server::raw::Application<'d, #id> for #request
        where #actual_b {
            type Task = #full<#brand, 'd, #fiber::dope::core::driver::route::KeyTag<#id>>;
            type Incoming = #incoming;
            type Queued = #queued;
            fn release<#origin: #core::body::credit::Origin>(
                input: #core::body::credit::raw::Loan<#core::o3::mem::slot::Occupied<'_, Self::Incoming>, #origin>,
            ) -> #core::body::credit::Release<#origin> { #release }
            #controls
            fn resume(
                self: ::core::pin::Pin<&mut Self>,
                #task: &Self::Task,
            ) -> ::core::ops::ControlFlow<()> { #resume }
            fn discard_task(self: ::core::pin::Pin<&mut Self>, #task: Self::Task) -> ::core::ops::ControlFlow<()> { #cancel }
            fn h3_begin<#inputs>(
                &self,
                #head: #http::field::metadata::section::state::decode::Head<Self::Plan>,
                #root: #h3::manifold::server::raw::Input<
                    #loan, 'd, #lane, #origin, #id, true,
                >,
                #ledger,
                #buffers,
                #native,
                #boundary: #core::manifold::stream::Boundary,
            ) where #bounds { #begin }
            fn push_input<#inputs,>(
                &self,
                #receiver,
                #ledger,
                #native,
                #source: #h3::manifold::server::raw::Data<'d>,
                #buffers,
            ) where #bounds #retain { #push }
            fn poll_input<#inputs,>(
                #mutable self: ::core::pin::Pin<&mut Self>,
                #receiver,
                #ledger,
                #native,
                #budget: ::core::num::NonZero<usize>,
                #parent: #fiber::dope::core::driver::schedule::ready::Target<'d>,
            ) -> ::core::ops::ControlFlow<(), Option<#h3::manifold::requests::Id>>
            where #bounds { #poll }
            fn finish_input<#inputs,>(
                &self,
                #receiver,
                #ledger,
                #native,
            ) where #bounds { #finish }
            fn drive_tasks<
                #scope, #turn, #lane, #rotation, #auth,
            >(
                #mutable self: ::core::pin::Pin<&mut Self>,
                #conns: #h3::dope_quic::runtime::mux::router::Set<
                    #scope, 'd, #auth,
                    #h3::manifold::server::Session<
                        'd, Self, #id, #rotation, #lane::Timers, #lane::Retention,
                    >,
                    #id, #lane::Recv,
                >,
                #life: &mut #lane::Mode,
                #parent: ::core::option::Option<#fiber::dope::core::driver::schedule::ready::Target<'d>>,
                #work: #fiber::dope::core::driver::schedule::app::Work<#turn, 'd>,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #core::o3::mem::quota::Admission<
                #fiber::dope::core::driver::schedule::app::step::Flow,
            >
            where
                #plan
                #retain
                #rotation: #h3::manifold::server::rotation::Policy<'d>,
                #auth: #h3::dope_quic::runtime::mux::auth::Mode<
                    'd, #id, Identity = #h3::dope_quic::conn::id::Driver<'d>,
                >,
            { #drive }
        }
    }
}
