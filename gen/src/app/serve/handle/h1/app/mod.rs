use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::serve::{
        duplex, flat,
        handle::{
            self,
            dispatch::Dispatch,
            h1::{plan, route},
            head::Names,
            task::body::{Phase, Stage},
        },
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

mod chunk;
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
    let params = |clock: bool, life: bool| {
        let clock = clock.then_some(&clock_lt);
        let clock = clock.as_slice();
        let modes = life.then_some(&mode);
        let modes = modes.as_slice();
        quote! {
            #brand: #env,
            #env,
            #(#lives: #env,)*
            #(#clock,)*
            'd: #env #(+ #clock)*,
            #(#defs,)*
            #identity: #fiber::Identity,
            #wire: #fiber::dope::manifold::network::wire::Spec + 'd,
            #(#modes,)*
            #tasks
        }
    };
    let app_defs = params(true, true);
    let raw_defs = params(false, true);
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
        #fiber::dope::manifold::network::connection::egress::exec::Guaranteed<#bound>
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
    let recv_req = quote! {
        #invoke
        #task_req #prod_req
        #base
        #storage
        #(#items)*
    };
    let bounds = quote! {
        #recv_req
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
        error,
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
        "error",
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
            let #date = #this.#f_stamp.get_mut();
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
                let #wake = #ctx.wake_target();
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
            let #date = #this.#f_stamp.get_mut();
        }
    });
    let eof = quote! {
        #project
        #state.eof(&mut #ctx, #driver, #scratch);
    };
    let drain = quote! {
        #project
        #state.drain(&mut #ctx, #driver, #scratch)
    };
    let close = quote! {
        let #this = self.as_mut().project();
        #state.close::<#identity, #wire, _, _>(#this.#f_core, #this.#f_life, #id);
    };
    let pending = names.local("pending");
    let blocked = enabled.then(|| {
        quote!(<_ as #h1::switch::Engine<'d>>::is_blocked(&#state.transitions) ||)
    });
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
        #fiber::dope::manifold::network::listener::conn::write::Output<
            #ctx_lt, #ctx_wire, 'd, #identity, #wire, #output, #tag, #exec,
            #fiber::dope::manifold::network::connection::egress::reserve::Capacity<{
                #fiber::dope::manifold::network::listener::conn::write::HEADER_CAPACITY
            }>,
            <#exec as #fiber::dope::manifold::network::connection::egress::exec::Mode>::Bound,
            ::core::mem::MaybeUninit<#fiber::dope::net::link::egress::Charge>,
            false,
        >,
    >);
    let result = quote!(::core::ops::ControlFlow<
        ::core::result::Result<
            ::core::result::Result<#h1::session::Flow,
                #fiber::dope::manifold::network::listener::conn::write::body::Failure>,
            #h1::pump::Reject,
        >, #empty,
    >);
    let entry = quote! {
        fn dispatch<#out_lt, #ctx_lt, #ctx_wire>(
            self: ::core::pin::Pin<&mut Self>,
            #input: &mut #h1::Cursor<'_, '_>,
            #req: &mut #req_ty,
            #turn: &mut #h1::session::raw::Turn<
                '_, 'd, #activity, #session, #switch, #capture,
            >,
            #life: &mut #mode,
            #clock: &#h1::server::date::Clock,
            #id: #id_type,
            #native_v: #empty,
        ) -> #result
        where 'd: #ctx_lt + #ctx_wire
    };
    let route_fn = quote! {
        fn route<#input_lt, #cur_lt, #fresh_lt, #out_lt, #ctx_lt, #ctx_wire>(
            self: ::core::pin::Pin<&mut Self>,
            #line: #http::h1::head::line::Request<
                &#input_lt mut #h1::Cursor<#cur_lt, #fresh_lt>,
            >,
            #req: &mut #req_ty,
            #turn: &mut #h1::session::raw::Turn<
                '_, 'd, #activity, #session, #switch, #capture,
            >,
            #life: &mut #mode,
            #clock: &#h1::server::date::Clock,
            #id: #id_type,
            #native_v: #empty,
        ) -> #result
        where 'd: #ctx_lt + #ctx_wire
    };
    let saved_fn = quote! {
        fn route_stored<#out_lt, #ctx_lt, #ctx_wire>(
            self: ::core::pin::Pin<&mut Self>,
            #line: #http::h1::head::line::Request<
                #core::o3::buffer::bytes::window::Snapshot<{
                    #h1::wire::recv::BODY_CAPACITY
                }>,
            >,
            #input: &mut #h1::Cursor<'_, '_>,
            #req: &mut #req_ty,
            #turn: &mut #h1::session::raw::Turn<
                '_, 'd, #activity, #session, #switch, #capture,
            >,
            #life: &mut #mode,
            #clock: &#h1::server::date::Clock,
            #id: #id_type,
            #native_v: #empty,
        ) -> #result
        where 'd: #ctx_lt + #ctx_wire
    };
    let task_api = task::methods(paths, context, plan, direct, &native);
    let native = quote!(
        #fiber::dope::manifold::network::listener::conn::Ctx<
            '_, #wire_lt, 'd, #identity, #wire, #output, #tag, #exec
        >
    );
    let (recv_api, recv_def) = self::input(
        paths, context, plan, &app_defs, &app_ty, &bounds, &native, &tag, &exec,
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
    let audit = audit(paths, context, plan);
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
            #entry { let #req = ::core::ptr::from_mut(#req); #req_body }
            #route_fn { let #req = ::core::ptr::from_mut(#req); #routed }
            #saved_fn { let #req = ::core::ptr::from_mut(#req); #stored }
            #task_api
            fn cancel_input(#request: &mut Self::Request, #life: &mut #mode) {
                #cancel
            }
            #audit
        }

        impl<#wire_lt, #app_defs> #listener::handler::Application<#wire_lt, 'd, #identity>
            for #app_ty
        where #bounds 'd: #wire_lt,
            #state_ty: #h1::server::listener::failure::Policy<#wire>,
        {
            type Conn = #conn;
            type Build = ::core::convert::Infallible;
            type Wire = #wire;
            type WireFailure = Self;
            type Egress = #output;
            type EgressTag = #tag;
            type EgressMode = #exec;
            type Input = #source;
            const NOTIFY: bool = true;

            fn connection(
                self: ::core::pin::Pin<&Self>, _: &#fiber::dope::core::random::Seed,
            ) -> Result<Self::Conn, Self::Build> { Ok(#initial) }

            fn build_failed(self: ::core::pin::Pin<&mut Self>, #error: Self::Build) {
                match #error {}
            }

            fn accept(
                self: ::core::pin::Pin<&mut Self>, _: &mut Self::Conn, #ctx: #native,
            ) -> #fiber::dope::manifold::app::receive::Outcome {
                let #this = self.project();
                let #id = #ctx.id();
                #this.#f_life.observe(#core::life::Event::SessionOpened(#id));
                #this.#f_life.observe(#core::life::Event::SessionEstablished(#id));
                #fiber::dope::manifold::app::receive::Outcome::Continue
            }

            fn discarded(
                mut self: ::core::pin::Pin<&mut Self>, _: &mut Self::Conn,
                mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) {
                let #this = self.as_mut().project();
                let #id = #ctx.id();
                let #now = #this.#f_life.begin(#driver.driver_ref().clock().now());
                let #deadline = #this.#f_life.finish(
                    #id, #now, #h1::server::deadline::Head::Ready,
                    #h1::server::deadline::Body::None,
                );
                if let Err(#cause) = #deadline.try_apply(&mut #ctx, #now) {
                    #ctx.reject_deadline(#cause);
                }
            }

            fn timeout(
                self: ::core::pin::Pin<&mut Self>, _: &mut Self::Conn,
                #ctx: #native, #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #listener::handler::Timeout<'d> {
                let #this = self.project();
                let #now = #driver.driver_ref().clock().now();
                #this.#f_life.timeout(#ctx.id(), #now).resolve(#this.#f_life, #now)
            }

            fn activate(
                mut self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) {
                #activate
            }

            fn eof(
                mut self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                mut #ctx: #native, _: #fiber::dope::manifold::app::receive::End,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) { #eof }

            fn drain(
                mut self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #listener::handler::Drain { #drain }

            fn close_gate(
                self: ::core::pin::Pin<&Self>, #state: &Self::Conn, _: #ctx_ref,
            ) -> #fiber::dope::manifold::network::connection::slot::types::CloseGate {
                #state.close_gate()
            }

            fn is_blocked(
                self: ::core::pin::Pin<&Self>, #state: &Self::Conn, _: #ctx_ref,
                #pending: #fiber::dope::manifold::network::connection::egress::Pending,
            ) -> bool {
                #blocked
                matches!(#pending, #fiber::dope::manifold::network::connection::egress::Pending::Present)
                    && !#state.can_receive()
            }

            fn close(
                mut self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn, #id: #id_type,
            ) {
                #close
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

            fn send(
                mut self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) {
                #send
            }

            fn retired(
                self: ::core::pin::Pin<&mut Self>,
                #state: &mut #conn,
                #ctx: #listener::conn::Retired<'_, 'd, #identity>,
            ) {
                let #this = self.project();
                #state.retired::<#identity, #wire, _, #raw_ty>(#this.#f_life, #ctx);
            }

            #recv_api
        }

        impl<#wire_lt, #app_defs> #listener::handler::failures::Policy<
            #wire_lt, 'd, Self, #identity,
        > for #app_ty
        where #bounds 'd: #wire_lt,
            #state_ty: #h1::server::listener::failure::Policy<#wire>,
        {
            fn open_failed(
                #app: ::core::pin::Pin<&mut Self>,
                #cause: #fiber::dope::manifold::network::wire::open::Error<#wire_lt, #wire>,
            ) {
                let #this = #app.project().#f_core.project();
                #h1::server::listener::failure::Policy::open_failed(
                    *#this.#f_state, #cause,
                );
            }

            fn wire_failed(
                #app: ::core::pin::Pin<&mut Self>, _: &mut #conn,
                #ctx: #listener::conn::Ctx<
                    '_, #wire_lt, 'd, #identity, #wire, #output, #tag, #exec,
                >,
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

fn input(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    plan: &handle::H1Plan<'_, '_>,
    defs: &TokenStream,
    app_ty: &TokenStream,
    bounds: &TokenStream,
    native: &TokenStream,
    tag: &TokenStream,
    exec: &TokenStream,
) -> (TokenStream, TokenStream) {
    let names = &context.plan.spec.state_generics;
    let state_ty = context.plan.spec.state.ty();
    let h1 = &paths.h1;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let identity = names.ident("__ID");
    let wire = names.ident("__W");
    let retained = names.ident("__Retained");
    let [scope_lt, wire_lt] = names.lives(["__scope", "__wire"]);
    let [
        state,
        ctx,
        driver,
        this,
        date,
        input,
        head,
        bytes,
        tail,
        flow,
        buffer,
    ] = names.locals([
        "app_state",
        "ctx",
        "driver",
        "this",
        "date",
        "input",
        "head",
        "__bytes",
        "__tail",
        "__flow",
        "__scratch",
    ]);
    let [f_core, f_life, f_stamp] = ["core", "lifecycle", "stamp"].map(local);
    let enabled = matches!(plan.source.duplex.state(), duplex::State::Enabled);
    let output = plan.output(paths);
    let ctx_type = quote! {
        #fiber::dope::manifold::network::listener::conn::Ctx<
            '_, #wire_lt, 'd, #identity, #wire, #output, #tag, #exec
        >
    };
    let receive = quote!(#fiber::dope::manifold::app::receive);
    let scoped = quote!(#fiber::dope::manifold::network::wire::receive::scoped);
    let clockref = if enabled {
        quote!(&#date.0)
    } else {
        quote!(&*#date)
    };
    let scratch = if plan.upgrade {
        quote!([&mut #date.2])
    } else if enabled {
        quote!([&mut #buffer])
    } else {
        quote!([])
    };
    let storage =
        (enabled && !plan.upgrade).then(|| quote!(let mut #buffer = ::std::vec::Vec::new();));
    let recv_fn = if enabled {
        quote! {
            fn retention(&self) -> #receive::limits::Budget { self.#f_stamp.1 }
            fn receive<#scope_lt, #retained: #http::o3::buffer::bytes::TryRetain>(
                self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                #ctx: #ctx_type,
                #input: #scoped::Input<#scope_lt, #wire_lt, 'd, #wire>,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> Result<#receive::Outcome, #scoped::Pending<#scope_lt>>
            where #wire_lt: #scope_lt {
                let #this = self.project();
                let #date = #this.#f_stamp.get_mut();
                let Some(#head) = #input.head() else {
                    return Ok(#receive::Outcome::Continue);
                };
                #storage
                #state.receive_head(
                    #this.#f_core, #this.#f_life, #clockref, #ctx, #head, #driver, #scratch,
                )
            }
        }
    } else {
        quote! {
            fn receive<#scope_lt, #retained: #http::o3::buffer::bytes::TryRetain>(
                self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                mut #ctx: #native, #input: #retained,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #receive::Outcome
            where #wire_lt: #scope_lt {
                let #this = self.project();
                let #date = #this.#f_stamp.get_mut();
                let #bytes = #input.as_ref();
                let mut #tail = #h1::pump::Tail::Empty;
                let #flow = #state.receive(
                    #this.#f_core, #this.#f_life, *#clockref, &mut #ctx, #bytes,
                    #driver, &mut #tail,
                );
                match (#flow, #tail) {
                    (#h1::session::Flow::Closed, _) => #receive::Outcome::CloseAfter,
                    (_, #h1::pump::Tail::Empty) => #receive::Outcome::Continue,
                    (_, #h1::pump::Tail::Handoff { staged, .. }) => match staged {},
                }
            }
        }
    };
    let h2c = plan.cleartext.map(|h2| {
        let prefix = names.local("prefix");
        let request = &plan.state.name;
        let initial = plan.connection(
            paths,
            quote! {
                if #prefix.as_ref().is_empty() {
                    #request::Empty
                } else {
                    #request::Prefix { prefix: #prefix }
                }
            },
        );
        quote! {
            impl<#wire_lt, #defs> #h2::server::runtime::app::Http1<
                #wire_lt, 'd, #identity,
            > for #app_ty
            where #bounds 'd: #wire_lt,
                #state_ty: #h1::server::listener::failure::Policy<#wire>,
            {
                type TransportTag = #tag;
                fn prefixed(#prefix: #http::preface::Prefix) -> Self::Conn { #initial }
                fn receive_head<#scope_lt>(
                    self: ::core::pin::Pin<&mut Self>, #state: &mut Self::Conn,
                    #ctx: #ctx_type,
                    #head: #scoped::Head<#scope_lt, #wire_lt, 'd, #wire>,
                    #driver: &mut #fiber::dope::core::driver::Local<'d>,
                ) -> Result<#receive::Outcome, #scoped::Pending<#scope_lt>> {
                    let #this = self.project();
                    let #date = #this.#f_stamp.get_mut();
                    #storage
                    #state.receive_head(
                        #this.#f_core, #this.#f_life, #clockref, #ctx, #head, #driver, #scratch,
                    )
                }
            }
        }
    });
    (recv_fn, quote!(#h2c))
}

fn audit(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    plan: &handle::H1Plan<'_, '_>,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let state_ty = context.plan.spec.state.ty();
    let env = names.lifetime("env");
    let state = &plan.state.name;
    let [
        r_state,
        running,
        header,
        head,
        source,
        prefix,
        bytes,
        chunks,
        ingress,
        pending,
    ] = names.locals([
        "state_value",
        "active_value",
        "header",
        "head",
        "source",
        "prefix",
        "bytes",
        "chunks",
        "ingress",
        "pending",
    ]);
    let heads = plan.heads().map(|(index, item)| {
        let variant = plan::State::head(index);
        let request = item.entry.schema(paths, state_ty, &env);
        let line = route::line_type(paths, &request, item.entry);
        let project = route::projection(paths, &request, item.entry.mode.is_upgrade());
        quote! {
            #state::#variant { header: #header } => {
                let (#bytes, #chunks) = <#project as
                    #h1::wire::raw::Storage<#request, #line>>::retained(
                        &#header.source, &#header.token,
                    );
                (1, #bytes, #chunks)
            }
        }
    });
    let bodies = plan
        .heads()
        .filter(|(_, item)| !item.entry.mode.is_upgrade())
        .flat_map(|(index, item)| {
            Stage::h1(&item.mode, item.is_bodyless())
                .map(|(phase, stage, _)| {
                    let variant = quote::format_ident!("{phase}{index:04}");
                    let empty = matches!(stage, Stage::Receiving(Phase::Finished) | Stage::BufferedFinish) || matches!(&item.mode,
                        crate::app::serve::Mode::Fiber { fiber, .. }
                            if matches!(fiber.body, crate::app::inputs::Body::Discarded));
                    let field = (!empty).then(|| quote!(ingress: #ingress,));
                    let schema = item.entry.schema(paths, state_ty, &env);
                    let codec = if matches!(item.mode, crate::app::serve::Mode::Fiber { .. }) {
                        quote!(<#schema as #core::route::Own<'d>>::Codec)
                    } else {
                        quote!(<#schema as #core::route::Schema>::Body)
                    };
                    let buffer = quote!(<#codec as #core::body::flow::raw::Codec<'d>>::Buffer);
                    let ing_ty = quote!(<#buffer as #core::body::flow::raw::Buffer<'d>>::Ingress);
                    let retained = if empty {
                        quote!(0)
                    } else {
                        quote!(<#ing_ty as #core::body::flow::raw::Ingress<'d, #buffer>>::retained_len(#ingress))
                    };
                    let parts = if empty {
                        quote!(0)
                    } else {
                        quote!(<#ing_ty as #core::body::flow::raw::Ingress<'d, #buffer>>::audit_chunks(#ingress))
                    };
                    if matches!(item.mode, crate::app::serve::Mode::Fiber { .. }) {
                        quote!(#state::#variant { #field .. } => (1, #retained, #parts))
                    } else {
                        let request = item.entry.schema(paths, state_ty, &env);
                        let project = quote!(<#request as #core::route::Schema>::Head);
                        quote! {
                            #state::#variant { request: #core::decode::incoming::raw::Buffered { head: #head, .. }, #field .. } => {
                                let #bytes = <#project as
                                    #core::request::Projection<#request>>::retained(#head);
                                (1, #bytes + #retained, usize::from(#bytes != 0) + #parts)
                            }
                        }
                    }
                })
                .collect::<Vec<_>>()
        });
    let prefixes = plan.cleartext.map(|_| {
        quote! {
            #state::Prefix { prefix: #prefix } => (1, #prefix.as_ref().len(), 1),
        }
    });
    let active = if !plan.has_tasks() {
        quote!((0, 0))
    } else if plan.streaming {
        let active = &plan.state.active;
        quote! {
            match #running {
                #active::Idle => (0, 0),
                #active::Task { .. } => (1, 0),
                #active::Pending { value: #pending, .. } => (
                    1,
                    #fiber::dope::core::io::transfer::Len::from_nonzero(
                        #pending.0.geometry().wire(),
                    ).into_raw(),
                ),
            }
        }
    } else {
        quote!((usize::from(#running.is_some()), 0))
    };
    quote! {
        fn audit_input(#r_state: &Self::Request) -> (usize, usize, usize) {
            match #r_state {
                #state::Empty => (0, 0, 0),
                #state::Line { source: #source } => (1, #core::o3::buffer::write::consume::Consume::remaining(#source), 1),
                #state::Unrouted { header: #header } => {
                    let #bytes = #header.token.as_ref().len();
                    (1, #bytes, usize::from(#bytes != 0))
                }
                #prefixes
                #(#heads,)*
                #(#bodies,)*
            }
        }
        fn audit_active(#running: &Self::Activity) -> (usize, usize) {
            #active
        }
    }
}

