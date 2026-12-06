use crate::{
    app::serve::{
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
    tasks: &tasks::Tasks,
    body: &Body,
    h2_queue: &flat::Flat,
    h3_queue: &flat::Flat,
) -> syn::Result<proc_macro2::TokenStream> {
    let paths = ctx.paths;
    let [f_core, f_tasks] = ["core", "tasks"].map(local);
    let symbols = &ctx.plan.spec.state_generics;
    let n_owner = symbols.ident("__owner");
    let n_scope = symbols.ident("__scope");
    let v_error = symbols.ident("error");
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
    let (h2_def, native) = worker::build(paths, ctx, disp, parser, h2_queue)?;
    let quic = h3(ctx, disp, parser, tasks, body, &controls, h3_queue);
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
        #quic
    })
}

fn h3(
    context: &handle::Context<'_, '_, '_>,
    dispatch: &dispatch::Dispatch,
    parser: &head::Head,
    tasks: &tasks::Tasks,
    body: &Body,
    controls: &proc_macro2::TokenStream,
    h3_queue: &flat::Flat,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let paths = context.paths;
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
    let [work, driver, conns, life, parent] =
        names.idents(["__work", "__driver", "__conns", "__life", "__parent"]);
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
        let (incoming, release) = &body.h3;
        let [origin, id, observer, rotation, deadline, bytes, auth] = names.idents([
            "__Origin",
            "__H3_ID",
            "__Observer",
            "__Lifetime",
            "__Deadline",
            "__Buffer",
            "__Auth",
        ]);
        let [loan, scope] = names.lives(["__loan", "__scope"]);
        let params = shape.parameters(quote!(const #id: u8,));
        let call_a = shape.core.with_native(
            quote!(#fiber::manifold::runtime::Prepared<#h3::manifold::server::Handle<'d, #id>>),
            quote!(#fiber::dope::core::driver::route::KeyTag<#id>),
            quote!(#fiber::dope::manifold::network::wire::Identity),
            &h3_queue.ty,
        );
        let request = quote!(#name<#core_id #call_a, #core::life::mode::Disabled, ()>);
        let actual_b = quote!(#base #task_b #prod_b #invoke_b);
        let drive = &tasks.h3_drive_body;
        let (queued, mutable) = if context.exec.queued().next().is_some() {
            (h3_queue.ty.clone(), Some(quote!(mut)))
        } else {
            (quote!(::core::convert::Infallible), None)
        };
        let resume = &tasks.resume_body;
        let cancel = &tasks.cancel_one_body;
        let task = names.ident("__task");
        let begin = ingress::build(paths, context, parser, h3);
        let push = route::h3_push(paths, context, h3);
        let poll = route::h3_poll(paths, context, h3, &h3_queue.name);
        let finish = route::h3_finish(paths, context, h3);
        let conn = quote!(#h3::dope_quic::conn::id::Handle<#h3::dope_quic::conn::id::Driver<'d>, #id>);
        let http = &paths.http;
        let [root, ledger, buffers, native, head, boundary, source, budget] = names.idents([
            "__root", "__ledger", "__buffers", "__native", "__head", "__boundary", "__source",
            "__budget",
        ]);
        let inputs = quote!(#loan, #scope, #origin, #observer, #deadline, #bytes);
        let bounds = quote! {
            Self: #loan,
            #origin: #core::body::credit::Origin,
            #observer: #core::life::Mode<#conn, #h3::dope_quic::wire::stream::Id,>
                + #h3::manifold::server::failure::Sink<#conn,>,
            #observer::Retention: #h3::dope_quic::stream::release::Mode,
            #deadline: #h3::manifold::server::deadline::State<'d>,
        };
        let recv = quote!(#bounds #bytes: #h3::dope_quic::stream::Recv,);
        let receiver = quote!(mut #root: #h3::manifold::server::raw::Receiver<
            #loan, 'd, Self, #observer::Retention, #origin, #id
        >);
        let ledger = quote!(#ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>);
        let buffers = quote!(#buffers: &#h3::manifold::server::raw::Buffers<'d>);
        let native = quote!(#native: &mut #h3::manifold::server::task::ingress::head::Head<
            '_, #scope, 'd, Self, #observer, #deadline, #bytes, #id,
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
                        #loan, 'd, Self, #observer::Retention, #origin, #id, true,
                    >,
                    #ledger,
                    #buffers,
                    #native,
                    #boundary: #core::manifold::stream::Boundary,
                ) where #recv { #begin }
                fn push_input<#inputs,>(
                    &self,
                    #receiver,
                    #ledger,
                    #native,
                    #source: #h3::manifold::server::raw::Data<'d>,
                    #buffers,
                ) where #bounds #bytes: #h3::dope_quic::stream::Retain<'d>, { #push }
                fn poll_input<#inputs,>(
                    #mutable self: ::core::pin::Pin<&mut Self>,
                    #receiver,
                    #ledger,
                    #native,
                    #budget: ::core::num::NonZero<usize>,
                    #parent: #fiber::dope::core::driver::schedule::ready::Target<'d>,
                ) -> ::core::ops::ControlFlow<(), Option<#h3::manifold::requests::Id>>
                where #recv { #poll }
                fn finish_input<#inputs,>(
                    &self,
                    #receiver,
                    #ledger,
                    #native,
                ) where #recv { #finish }
                fn drive_tasks<
                    #scope, #turn, #observer, #rotation, #deadline, #bytes, #auth,
                >(
                    #mutable self: ::core::pin::Pin<&mut Self>,
                    #conns: #h3::dope_quic::runtime::mux::router::Set<
                        #scope, 'd, #auth,
                        #h3::manifold::server::Session<
                            'd, Self, #id, #rotation, #deadline, #observer::Retention,
                        >,
                        #id, #bytes,
                    >,
                    #life: &mut #observer,
                    #parent: ::core::option::Option<#fiber::dope::core::driver::schedule::ready::Target<'d>>,
                    #work: #fiber::dope::core::driver::schedule::app::Work<#turn, 'd>,
                    #driver: &mut #fiber::dope::core::driver::Local<'d>,
                ) -> #core::o3::mem::quota::Admission<
                    #fiber::dope::core::driver::schedule::app::step::Flow,
                >
                where
                    #observer: #core::life::Mode<#conn, #h3::dope_quic::wire::stream::Id>
                        + #h3::manifold::server::failure::Sink<#conn>,
                    #observer::Retention: #h3::dope_quic::stream::release::Mode,
                    #rotation: #h3::manifold::server::rotation::Policy<'d>,
                    #deadline: #h3::manifold::server::deadline::State<'d>,
                    #bytes: #h3::dope_quic::stream::Retain<'d>,
                    #auth: #h3::dope_quic::runtime::mux::auth::Mode<
                        'd, #id, Identity = #h3::dope_quic::conn::id::Driver<'d>,
                    >,
                { #drive }
            }
        }
    });
    quote!(#h3)
}
