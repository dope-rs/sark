use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::serve::{
        duplex, flat,
        handle::{self, dispatch::Dispatch, head::Names},
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

mod chunk;
mod input;
pub(super) mod task;

pub(super) fn build(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    plan: &handle::H1Plan<'_, '_>,
    dispatch: &Dispatch,
    selected: &Names,
    direct: &flat::Flat,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let [now, deadline, exchange, charge] = names.locals(["now", "deadline", "exchange", "charge"]);
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let listener = quote!(#fiber::dope::manifold::network::listener);
    let events = quote!(#listener::handler::events);
    let spec = context.plan.spec;
    let state_ty = spec.state.ty();
    let name = &context.name;
    let raw_name = &context.core_ident;
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
    let [env, brand, clock_lt, wire_lt] = names.lives(["env", "brand", "clock", "__wire"]);
    let lives = &names.lifetimes;
    let defs = &names.parameters;
    let tasks = &dispatch.shape.core.tasks;
    let base = &dispatch.shape.base_bounds;
    let storage = &plan.state.bounds;
    let items = context.exec.stream_reqs(paths, spec);
    let params = |clock: bool| {
        let clock = clock.then_some(&clock_lt);
        let clock = clock.as_slice();
        quote! {
            #brand: #env,
            #env,
            #(#lives: #env,)*
            #(#clock,)*
            'd: #env #(+ #clock)*,
            #(#defs,)*
            #identity: #fiber::Identity,
            #wire: #fiber::dope::manifold::network::wire::Spec + 'd,
            #mode,
            #tasks
        }
    };
    let app_defs = params(true);
    let raw_defs = params(false);
    let raw_args = dispatch
        .shape
        .core
        .with(quote!(#fiber::manifold::runtime::Direct), quote!(()));
    let stamp = &plan.stamp;
    let app_ty = quote!(#name<#raw_name #raw_args, #mode, #stamp>);
    let raw_ty = quote!(#raw_name #raw_args);
    let id_type = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #identity>);
    let session = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::Session);
    let tag = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::TransportTag);
    let capture = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::Response);
    let bound = &plan.egress_bound;
    let output = plan.output(paths);
    let frame = plan.frame(paths);
    let exec = quote!(
        #fiber::dope::manifold::network::conn::egress::exec::Guaranteed<#bound>
    );
    let enabled = matches!(plan.source.duplex.state(), duplex::State::Enabled);
    let source = plan.source.duplex.state().input_type(paths);
    let switch = if enabled {
        let duplex = plan.source.duplex.ty(paths, false);
        quote!(#h1::switch::Enabled<#core::duplex::machine::Machine<'d, #duplex>>)
    } else {
        quote!(#h1::switch::Disabled)
    };
    let activity = if !plan.has_tasks() {
        quote!(())
    } else {
        let key =
            quote!(#fiber::dope::core::executor::task::storage::fixed::Id<#brand, 'd, #identity>);
        if plan.streaming {
            let active = &plan.state.active;
            let pending = task::pending_type(paths, context, plan);
            quote!(#active<#key, #pending>)
        } else {
            quote!(Option<#key>)
        }
    };
    let req_ty = &plan.state.ty;
    let conn = quote!(
        #h1::session::Conn<'d, #req_ty, #activity, #session, #switch>
    );
    let native = quote!(
        #fiber::dope::manifold::network::listener::conn::Ctx<
            '_, '_, 'd, #identity, #wire, #output, #tag, #exec
        >
    );
    let ctx_ref = quote!(
        #fiber::dope::manifold::network::listener::conn::Ref<'_, #wire_lt, 'd, #identity, #wire>
    );
    let (task_req, prod_req) = context
        .exec
        .task_bounds(paths, spec, &quote!(()), &quote!(()));
    let invoke = spec.invocations(
        paths,
        spec.route_specs.iter(),
        &quote!(()),
        &quote!(()),
        true,
    );
    let bounds = quote! {
        #invoke
        #task_req #prod_req
        #base
        #storage
        #(#items)*
        #mode: #core::life::sequence::Mode<#id_type, TransportTag: 'd>
            + #h1::server::deadline::Mode<'d, #identity>,
    };
    let bindings = chunk::bindings(paths, context, plan, direct, &raw_defs, &raw_ty, &bounds);
    let [
        state,
        ctx,
        driver,
        this,
        date,
        app,
        id,
        cause,
        body,
        out_tag,
        outcome,
    ] = names.locals([
        "app_state",
        "ctx",
        "driver",
        "this",
        "date",
        "app",
        "id",
        "cause",
        "body",
        "transport_tag",
        "disposition",
    ]);
    let [f_core, f_stamp, f_life, f_state] = ["core", "stamp", "lifecycle", "state"].map(local);
    let request = &plan.state.name;
    let initial = plan.connection(paths, quote!(#request::Empty));
    let clockref = if enabled {
        quote!(&#date.0)
    } else {
        quote!(&*#date)
    };
    let scratch = if plan.upgrade {
        quote!([&mut #date.2])
    } else {
        quote!([])
    };
    let slots = usize::from(plan.upgrade);
    let notify = |activate: bool| {
        quote! {
            let #this = self.as_mut().project();
            let #date = #this.#f_stamp;
            #state.notify::<#activate, #slots, #identity, #wire, _, _>(
                #this.#f_core, #this.#f_life, #clockref, &mut #ctx, #driver, #scratch,
            );
        }
    };
    let send = notify(false);
    let send = if enabled {
        let [drained, wake] = names.locals(["drained", "wake_target"]);
        quote! {
            if !<_ as #h1::switch::Engine<'d>>::is_http(&#state.transitions) {
                let #wake = #ctx.control().wake_target();
                #ctx = match #ctx.try_drain() {
                    Ok(mut #drained) => {
                        if matches!(
                            #state.drained(&mut #drained),
                            #core::duplex::machine::Progress::Turn
                        ) {
                            #wake.wake();
                        }
                        return;
                    }
                    Err(#ctx) => #ctx,
                };
            }
            #send
        }
    } else {
        send
    };
    let activate = notify(true);
    let project = plan.upgrade.then(|| {
        quote! {
            let #this = self.as_mut().project();
            let #date = #this.#f_stamp;
        }
    });
    let pending = names.local("pending");
    let blocked =
        enabled.then(|| quote!(<_ as #h1::switch::Engine<'d>>::is_blocked(&#state.transitions) ||));
    let methods = &dispatch.methods.method_mask;
    let [req_body, routed, stored] = chunk::build(paths, context, plan, selected, direct);
    let cancel = chunk::cancel(paths, context, plan);
    let request = names.local("request");
    let req = names.local("__request_state");
    let [input_lt, cur_lt, fresh_lt, out_lt, ctx_lt, ctx_wire] = names.lives([
        "__input",
        "__cursor",
        "__fresh",
        "__output",
        "__native",
        "__native_wire",
    ]);
    let [turn, life, clock, native_v, input, line] =
        names.locals(["turn", "lifecycle", "clock", "native", "input", "line"]);
    let empty = quote!(#http::o3::mem::slot::Occupied<
        #out_lt,
        #fiber::dope::manifold::network::listener::conn::write::raw::Output<
            #ctx_lt, #ctx_wire, 'd, #identity, #wire, #output, #tag, #exec,
            #fiber::dope::manifold::network::conn::egress::reserve::Capacity<{
                #fiber::dope::manifold::network::listener::conn::write::HEADER_CAPACITY
            }>,
            <#exec as #fiber::dope::manifold::network::conn::egress::exec::Mode>::Bound,
        >,
    >);
    let result = quote!(::core::ops::ControlFlow<
        ::core::result::Result<
            ::core::result::Result<#h1::session::Flow,
                #fiber::dope::manifold::network::conn::egress::Failure>,
            #h1::pump::Reject,
        >, #empty,
    >);
    let arguments = quote! {
        #req: &mut #req_ty,
        #turn: &mut #h1::session::raw::Turn<
            '_, 'd, #activity, #session, #switch, #capture,
        >,
        #life: &mut #mode,
        #clock: &#h1::server::date::Clock,
        #id: #id_type,
        #native_v: #empty,
    };
    let routes = quote! {
        fn dispatch<#out_lt, #ctx_lt, #ctx_wire>(
            self: ::core::pin::Pin<&mut Self>,
            #input: &mut #h1::Cursor<'_, '_>,
            #arguments
        ) -> #result
        where 'd: #ctx_lt + #ctx_wire
        { let #req = ::core::ptr::from_mut(#req); #req_body }
        fn route<#input_lt, #cur_lt, #fresh_lt, #out_lt, #ctx_lt, #ctx_wire>(
            self: ::core::pin::Pin<&mut Self>,
            #line: #http::h1::head::line::Request<
                &#input_lt mut #h1::Cursor<#cur_lt, #fresh_lt>,
            >,
            #arguments
        ) -> #result
        where 'd: #ctx_lt + #ctx_wire
        { let #req = ::core::ptr::from_mut(#req); #routed }
        fn route_stored<#out_lt, #ctx_lt, #ctx_wire>(
            self: ::core::pin::Pin<&mut Self>,
            #line: #http::h1::head::line::Request<
                #core::o3::buffer::bytes::window::Snapshot<{
                    #h1::wire::recv::BODY_CAPACITY
                }>,
            >,
            #input: &mut #h1::Cursor<'_, '_>,
            #arguments
        ) -> #result
        where 'd: #ctx_lt + #ctx_wire
        { let #req = ::core::ptr::from_mut(#req); #stored }
    };
    let task_api = task::methods(paths, context, plan, direct, &native);
    let native = quote!(
        #fiber::dope::manifold::network::listener::conn::Ctx<
            '_, #wire_lt, 'd, #identity, #wire, #output, #tag, #exec
        >
    );
    let (recv_api, recv_def) = input::receive(
        paths, context, plan, &app_defs, &app_ty, &bounds, &native, &tag,
    );
    let new_defs = &dispatch.shape.core_generic_def;
    let new_req = spec.requests(paths, spec.route_specs.iter());
    let futures = &context.exec.slab_bounds;
    let store_ty = names.ident("__P");
    let queue_ty = names.ident("__Queued");
    let new_args = dispatch.shape.core.with(&store_ty, &queue_ty);
    let ctors = plan.source.duplex.constructors(
        paths,
        new_defs,
        &quote!(#raw_name #new_args),
        &quote!(#new_req #(#futures)*),
        false,
    );
    let audit = input::audit(paths, context, plan);
    let application = quote!(
        for #app_ty where #bounds 'd: #wire_lt,
        #state_ty: #h1::server::listener::failure::Policy<#wire>,
    );
    quote! {
        #ctors
        #bindings

        impl<#raw_defs> #h1::session::raw::Dispatch<'d, #identity, #wire, #mode>
            for #raw_ty where #bounds
        {
            type Request = #req_ty;
            type Activity = #activity;
            type Switch = #switch;
            type Frame = #frame;
            type Mode = #exec;
            const METHODS: u8 = #methods;
            #routes
            #task_api
            fn cancel_input(#request: &mut Self::Request, #life: &mut #mode) {
                #cancel
            }
            #audit
        }

        impl<#wire_lt, #app_defs> #listener::handler::Application<#wire_lt, 'd, #identity>
            #application
        {
            type Conn = #conn;
            type Build = ::core::convert::Infallible;
            type Wire = #wire;
            type WireFailure = Self;
            type Activity = #events::Enabled;
            type Closing = #events::Enabled;
            type Egress = #output;
            type EgressTag = #tag;
            type EgressMode = #exec;
            type Input = #source;
            const NOTIFY: bool = true;

            fn connection(
                self: ::core::pin::Pin<&Self>, _: &#fiber::dope::core::driver::Seed, _: Option<&::std::net::IpAddr>,
            ) -> Result<Self::Conn, Self::Build> { Ok(#initial) }

            fn accept(
                self: ::core::pin::Pin<&mut Self>, _: &mut Self::Conn, #ctx: #native,
            ) -> #fiber::dope::manifold::app::receive::Outcome {
                let #this = self.project();
                let #id = #ctx.id();
                #this.#f_life.observe(#core::life::Event::SessionOpened(#id));
                #this.#f_life.observe(#core::life::Event::SessionEstablished(#id));
                #fiber::dope::manifold::app::receive::Outcome::Continue
            }

            fn timeout(
                self: ::core::pin::Pin<&mut Self>, _: &mut Self::Conn,
                #ctx: #native, #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #listener::handler::Timeout<'d> {
                let #this = self.project();
                let #now = #driver.driver_ref().clock().now();
                #this.#f_life.timeout(#ctx.id(), #now).resolve(#this.#f_life, #now)
            }

            fn drain(
                mut self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #listener::handler::Drain {
                #project
                #state.drain(&mut #ctx, #driver, #scratch)
            }

            fn close_gate(
                self: ::core::pin::Pin<&Self>, #state: &Self::Conn, _: #ctx_ref,
            ) -> #fiber::dope::manifold::network::conn::slot::types::CloseGate {
                #state.close_gate()
            }

            fn is_blocked(
                self: ::core::pin::Pin<&Self>, #state: &Self::Conn, _: #ctx_ref,
                #pending: #fiber::dope::manifold::network::conn::egress::Pending,
            ) -> bool {
                #blocked
                matches!(#pending, #fiber::dope::manifold::network::conn::egress::Pending::Present)
                    && !#state.can_receive()
            }

            fn released(
                self: ::core::pin::Pin<&mut Self>, #id: #id_type,
                #body: #http::o3::mem::slot::Occupied<'_, Self::Egress>,
                #out_tag: Self::EgressTag, #outcome: #listener::handler::Disposition,
            ) {
                let #this = self.project();
                ::core::mem::drop(#body);
                if let Some((#exchange, #charge)) = #this.#f_life.transport(#id, #out_tag) {
                    let #outcome = match #outcome {
                        #listener::handler::Disposition::Sent => #http::owner::cause::Transport::Sent,
                        #listener::handler::Disposition::Closed => #http::owner::cause::Transport::Closed,
                    };
                    #this.#f_life.release(#exchange, #charge, #outcome);
                }
            }

            #recv_api
        }

        impl<#wire_lt, #app_defs> #events::Activity<#wire_lt, 'd, #identity, Self>
            #application
        {
            fn wake(
                mut self: ::core::pin::Pin<&mut Self>, #state: &mut #conn, mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>, #cause: #events::Wake,
            ) {
                match #cause {
                    #events::Wake::Activate => { #activate }
                    #events::Wake::Sent => { #send }
                    #events::Wake::Discarded => {
                        let #this = self.as_mut().project();
                        let #id = #ctx.id();
                        let #now = #this.#f_life.begin(#driver.driver_ref().clock().now());
                        let #deadline = #this.#f_life.finish(
                            #id, #now, #h1::server::deadline::Head::Ready,
                            #h1::server::deadline::Body::None,
                        );
                        if let Err(#cause) = #deadline.try_apply(&mut #ctx, #now) {
                            #ctx.reject(#listener::conn::Failure::Deadline(#cause));
                        }
                    }
                    #events::Wake::Eof(_) => {
                        #project
                        #state.eof(&mut #ctx, #driver, #scratch);
                    }
                }
            }
        }

        impl<#wire_lt, #app_defs> #events::Closing<#wire_lt, 'd, #identity, Self>
            #application
        {
            fn closing(
                mut self: ::core::pin::Pin<&mut Self>, #state: &mut #conn,
                #cause: #events::End<'_, 'd, #identity>,
            ) {
                match #cause {
                    #events::End::Closing(#id) => {
                        let #this = self.as_mut().project();
                        #state.close::<#identity, #wire, _, _>(#this.#f_core, #this.#f_life, #id);
                    }
                    #events::End::Retired(#ctx) => {
                        let #this = self.project();
                        #state.retired::<#identity, #wire, _, #raw_ty>(#this.#f_life, #ctx);
                    }
                }
            }
        }

        impl<#wire_lt, #app_defs> #listener::handler::failures::Policy<
            #wire_lt, 'd, Self, #identity,
        > #application
        {
            fn open_failed(
                #app: ::core::pin::Pin<&mut Self>,
                #cause: #listener::handler::failures::Open<#wire_lt, #wire>,
            ) {
                if let #listener::handler::failures::Open::Wire(#cause) = #cause {
                    let #this = #app.project().#f_core.project();
                    #h1::server::listener::failure::Policy::open_failed(
                        *#this.#f_state, #cause,
                    );
                }
            }

            fn wire_failed(
                #app: ::core::pin::Pin<&mut Self>, _: &mut #conn,
                #ctx: #native,
                #cause: #fiber::dope::manifold::network::wire::terminal::Error<#wire_lt, #wire>,
            ) {
                let #this = #app.project().#f_core.project();
                #h1::server::listener::failure::Policy::wire_failed(
                    *#this.#f_state, #ctx.id(), #cause,
                );
            }
        }

        #recv_def
    }
}
