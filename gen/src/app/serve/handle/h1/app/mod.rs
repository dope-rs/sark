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
mod task;

pub(super) fn build(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    plan: &handle::H1Plan<'_, '_>,
    dispatch: &Dispatch,
    selected: &Names,
    direct: &flat::Flat,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let [now, deadline, exchange, charge] = names.idents(["now", "deadline", "exchange", "charge"]);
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
    let [identity, mode, wire, policy] = names.idents(["__ID", "__M", "__W", "__Native"]);
    let [env, brand, clock_lt, wire_lt] = names.lives(["env", "brand", "clock", "__wire"]);
    let lives = &names.lifetimes;
    let defs = &names.parameters;
    let tasks = &dispatch.shape.core.tasks;
    let base = &dispatch.shape.base_bounds;
    let storage = &plan.state.bounds;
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
            #policy: #listener::native::Policy,
            #mode,
            #tasks
        }
    };
    let app_defs = params(true);
    let raw_defs = params(false);
    let raw_args = dispatch.shape.core.with(
        quote!(#fiber::manifold::runtime::Direct<#policy>),
        quote!(()),
    );
    let stamp = &plan.stamp;
    let app_ty = quote!(#name<#raw_name #raw_args, #mode, #stamp>);
    let raw_ty = quote!(#raw_name #raw_args);
    let id_type = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #identity>);
    let session = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::Session);
    let tag = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::TransportTag);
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
    let activity = if !plan.has_tasks(context.exec) {
        quote!(())
    } else {
        let key = quote!(#fiber::dope_fiber::task::storage::fixed::Id<#brand, 'd, #identity>);
        if plan.streaming {
            let pending =
                quote!(#fiber::dope::manifold::network::conn::egress::NonEmpty<#output, #bound>);
            quote!(#h1::session::output::Active<#key, (#pending, #tag)>)
        } else {
            quote!(#h1::session::output::Active<#key>)
        }
    };
    let req_ty = &plan.state.ty;
    let conn = quote!(
        #h1::session::Conn<'d, #req_ty, #activity, #session, #switch>
    );
    let [work_lt] = names.lives(["__work"]);
    let owner = quote!(<#policy as #listener::native::Policy>::Connection<'d>);
    let lane = quote!(
        #listener::conn::Bundle<'d, #identity, #wire, #output, #tag, #exec, #owner>
    );
    let task_ctx = quote!(#listener::conn::Ctx<#work_lt, '_, 'd, #lane>);
    let native = quote!(#listener::conn::Ctx<'_, #wire_lt, 'd, #lane>);
    let ctx_ref = quote!(
        #fiber::dope::manifold::network::listener::conn::Ref<'_, #wire_lt, 'd, #identity, #wire, #owner>
    );
    let calls = &plan.calls.routes;
    let makers = &plan.calls.makers;
    let bounds = quote! {
        #calls #makers
        #base
        #storage
        #mode: #core::life::sequence::Mode<#id_type, TransportTag: 'd>
            + #h1::server::deadline::Mode<'d, #identity>,
    };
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
    ] = names.idents([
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
    let initial = plan.connection(paths, quote!(::core::default::Default::default()));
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
    let bind = quote! {
        let #this = #app.project();
        let #date = #this.#f_stamp;
    };
    let worker = quote! {
        #h1::session::Worker { app: #this.#f_core, life: #this.#f_life, clock: #clockref }
    };
    let project = plan.upgrade.then(|| {
        quote! {
            let #this = self.as_mut().project();
            let #date = #this.#f_stamp;
        }
    });
    let pending = names.ident("pending");
    let blocked =
        enabled.then(|| quote!(<_ as #h1::switch::Engine<'d>>::is_blocked(&#state.transitions) ||));
    let methods = &dispatch.methods.method_mask;
    let [exact, whole, resume] = chunk::build(paths, context, plan, selected, direct, methods);
    let cancel = &plan.state.cancel;
    let request = names.ident("request");
    let req = names.ident("__request_state");
    let [out_lt, ctx_lt, ctx_wire] = names.lives(["__output", "__native", "__native_wire"]);
    let [turn, life, native_v, input] = names.idents(["turn", "lifecycle", "native", "input"]);
    let turn_ty = quote!(#h1::session::serve::Turn<'_, 'd, #activity, #session, #switch,
        <#mode as #core::life::sequence::Mode<#id_type>>::Response, #id_type>);
    let egress = quote!(#h1::session::output);
    let loan = quote!(#egress::Loan<
        #out_lt, #work_lt, #ctx_lt, #ctx_wire, 'd, Self, #identity, #wire, #mode,
    >);
    let result = quote!(::core::ops::ControlFlow<
        #egress::Done<#out_lt, #work_lt, 'd>, #egress::Proof<#out_lt, true>,
    >);
    let bindings = chunk::bindings(
        context,
        plan,
        direct,
        &raw_defs,
        &raw_ty,
        &bounds,
        [&turn_ty, &loan, &result],
    );
    let selected = names.ident("__selected_input");
    let (select, resume) = if resume.is_empty() {
        (quote!(let #req = ();), quote!(match #selected {}))
    } else {
        let select = quote! {
            let #req = match #req.0.edit() {
                ::core::result::Result::Ok(#selected) =>
                    return self.resume(#input, #selected, #turn, #life, #native_v),
                ::core::result::Result::Err(empty) => empty,
            };
        };
        (select, resume)
    };
    let args = quote! {
        #turn: &mut #turn_ty,
        #life: &mut #mode,
        #native_v: #loan,
    };
    let cursor = quote!(#core::o3::buffer::bytes::window::Cursor<'_, '_, { #h1::wire::recv::BODY_CAPACITY }>);
    let routes = quote! {
        fn step<#out_lt, #work_lt, #ctx_lt, #ctx_wire>(
            self: ::core::pin::Pin<&mut Self>,
            #input: &mut #cursor,
            #req: &mut Self::Request,
            #args
        ) -> #result
        where 'd: #ctx_lt + #ctx_wire
        {
            #select
            #exact
            self.full(#input, #req, #turn, #life, #native_v)
        }

        fn full<#out_lt, #work_lt, #ctx_lt, #ctx_wire>(
            self: ::core::pin::Pin<&mut Self>,
            #input: &mut #cursor,
            #req: <Self::Request as #h1::session::Request>::Empty<'_>,
            #args
        ) -> #result
        where 'd: #ctx_lt + #ctx_wire
        { #whole }

        fn resume<#out_lt, #work_lt, #ctx_lt, #ctx_wire>(
            mut self: ::core::pin::Pin<&mut Self>,
            #input: &mut #cursor,
            #selected: <Self::Request as #h1::session::Request>::Selected<'_>,
            #args
        ) -> #result
        where 'd: #ctx_lt + #ctx_wire
        { #resume }
    };
    let task_api = task::methods(paths, context, plan, direct, &task_ctx, &work_lt);
    let (recv_api, recv_def) =
        input::receive(context, plan, &app_defs, &app_ty, &bounds, &native, &tag);
    let new_defs = &dispatch.shape.core_generic_def;
    let new_req = &context.plan.schema.requests;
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
    let impl_for = quote!(
        for #app_ty where #bounds 'd: #wire_lt,
        #state_ty: #h1::server::listener::failure::Policy<#wire>,
    );
    let sent = quote!(&#work_lt mut #conn);
    quote! {
        #ctors
        #bindings

        impl<#raw_defs> #h1::session::Dispatch<'d, #identity, #wire, #mode>
            for #raw_ty where #bounds
        {
            type Request = #req_ty;
            type Activity = #activity;
            type Switch = #switch;
            type Frame = #frame;
            type Connection = #owner;
            type Mode = #exec;
            #routes
            #task_api
            fn cancel_input(#request: &mut Self::Request, #life: &mut #mode) {
                #cancel
            }
            #audit
        }

        impl<#wire_lt, #app_defs> #listener::handler::Application<#wire_lt, 'd, #identity>
            #impl_for
        {
            type Conn = #conn;
            type Native = #policy;
            type Build = ::core::convert::Infallible;
            type Wire = #wire;
            type WireFailure = Self;
            type Activity = #events::Enabled<Self>;
            type Closing = #events::Enabled;
            type Egress = #output;
            type EgressTag = #tag;
            type EgressMode = #exec;
            type Input = #source;
            type Peer = ();

            fn connection(
                self: ::core::pin::Pin<&Self>, _: &#fiber::dope::core::driver::Seed, (): (),
                _: &<Self::Input as #fiber::dope::manifold::app::receive::Resources>::Authority<'d, #identity::Path>,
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

        impl<#work_lt, #wire_lt, #app_defs> #events::Sent<#wire_lt, 'd, #identity, Self, #sent>
            #impl_for
        {
            type Work = (#sent, #h1::session::AfterSend<'d>);

            fn select(#state: #sent) -> Option<Self::Work> {
                let #outcome = #state.after_send::<#identity, #mode>()?;
                Some((#state, #outcome))
            }

            fn resume(
                (#state, #outcome): Self::Work, #app: ::core::pin::Pin<&mut Self>,
                #ctx: #native, #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) {
                #bind
                (#worker).sent(#state, #ctx, #driver, #outcome);
            }
        }

        impl<#wire_lt, #app_defs> #events::Activity<#wire_lt, 'd, #identity, Self>
            #impl_for
        {
            fn wake(
                mut self: ::core::pin::Pin<&mut Self>, #state: &mut #conn, mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>, #cause: #events::Wake,
            ) {
                match #cause {
                    #events::Wake::Activate => {
                        let #app = self;
                        #bind
                        #state.activate::<#slots, #identity, #wire, _, _>(
                            &mut #worker, &mut #ctx, #driver, #scratch,
                        );
                    }
                    #events::Wake::Sent => {}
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
            #impl_for
        {
            fn closing(
                mut self: ::core::pin::Pin<&mut Self>, #state: &mut #conn,
                #cause: #events::End<'_, 'd, #identity>,
            ) {
                match #cause {
                    #events::End::Closing { id: #id, .. } => {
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
        > #impl_for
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
