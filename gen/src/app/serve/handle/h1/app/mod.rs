use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::serve::{duplex, flat, handle},
    macros::tokens::local,
    runtime::paths::Paths,
};

mod chunk;
pub(super) mod task;

pub(super) fn build(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    plan: &handle::H1Plan<'_, '_>,
    dispatch: &handle::dispatch::Dispatch,
    selection: &handle::head::Names,
    direct: &flat::Flat,
    transaction: &syn::Ident,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let listener = quote!(#fiber::dope::manifold::network::listener);
    let spec = context.plan.spec;
    let application = spec.state.ty();
    let name = &context.name;
    let core_name = &context.core_ident;
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
    let [environment, brand, clock_lifetime, wire_lifetime] =
        names.lives(["env", "brand", "clock", "__wire"]);
    let source_lives = &names.lifetimes;
    let declarations = &names.parameters;
    let task_types = &dispatch.shape.core.tasks;
    let base_bounds = &dispatch.shape.base_bounds;
    let storage_bounds = &plan.state.bounds;
    let (items, item_bounds) = context.exec.stream_bounds(paths, spec);
    let params = |clock: bool| {
        let clock = clock.then_some(&clock_lifetime);
        let clock = clock.as_slice();
        quote! {
            #brand: #environment,
            #environment,
            #(#source_lives: #environment,)*
            #(#clock,)*
            'd: #environment #(+ #clock)*,
            #(#declarations,)*
            #identity: #fiber::Identity,
            #wire: #fiber::dope::manifold::network::connection::pool::recv::input::Execution + 'd,
            #mode,
            #task_types
            #(#items,)*
        }
    };
    let app_parameters = params(true);
    let core_parameters = params(false);
    let core_arguments = dispatch
        .shape
        .core
        .with(quote!(#fiber::manifold::runtime::Direct));
    let stamp = &plan.stamp;
    let application_type = quote!(#name<#core_name #core_arguments, #mode, #stamp>);
    let core_type = quote!(#core_name #core_arguments);
    let id_type = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #identity>);
    let session = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::Session);
    let tag = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::TransportTag);
    let capture = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::Response);
    let bound = &plan.egress_bound;
    let output = plan.output(paths);
    let frame = plan.frame(paths);
    let execution = quote!(
        #fiber::dope::manifold::network::connection::egress::exec::Guaranteed<#bound>
    );
    let enabled = matches!(plan.duplex.state(), duplex::State::Enabled);
    let source = plan.duplex.state().input_type(paths);
    let transition = if enabled {
        let duplex = plan.duplex.ty(paths, false);
        quote!(#h1::switch::Enabled<#core::duplex::machine::Machine<'d, #duplex>>)
    } else {
        quote!(#h1::switch::Disabled)
    };
    let active_type = if context.exec.tasks().is_empty() {
        quote!(())
    } else {
        let key = quote!(#fiber::dope_fiber::task::storage::fixed::Id<#brand, 'd, #identity>);
        if plan.streaming {
            let active = &plan.state.active;
            let pending = task::pending_type(paths, context, plan);
            quote!(#active<#key, #pending>)
        } else {
            quote!(Option<#key>)
        }
    };
    let request_type = &plan.state.root_ty;
    let connection = quote!(
        #h1::session::Conn<'d, #request_type, #active_type, #session, #transition>
    );
    let native = quote!(
        #fiber::dope::manifold::network::listener::conn::Ctx<
            '_, '_, 'd, #identity, #wire, #output, #tag, #execution
        >
    );
    let native_ref = quote!(
        #fiber::dope::manifold::network::listener::conn::Ref<'_, #wire_lifetime, 'd, #identity, #wire>
    );
    let bounds = quote! {
        #base_bounds
        #storage_bounds
        #(#item_bounds)*
        #mode: #core::life::sequence::Mode<#id_type, TransportTag: 'd>
            + #h1::server::deadline::Mode<'d, #identity>,
    };
    let [
        app_state,
        ctx,
        driver,
        this,
        date,
        app,
        id,
        now,
        progress,
        root,
        cause,
        error,
        raw,
        finish,
        due,
        next,
        exchange,
        observer,
        body,
        transport_tag,
        charge,
        disposition,
        scratch,
    ] = names.locals([
        "app_state",
        "ctx",
        "driver",
        "this",
        "date",
        "app",
        "id",
        "now",
        "progress",
        "root",
        "cause",
        "error",
        "raw",
        "finish",
        "due",
        "next",
        "exchange",
        "observer",
        "body",
        "transport_tag",
        "charge",
        "disposition",
        "scratch",
    ]);
    let [f_core, f_stamp, f_life, f_state] = ["core", "stamp", "lifecycle", "state"].map(local);
    let request = &plan.state.name;
    let initialized = plan.connection(paths, quote!(#request::Empty));
    let can_resume = quote!(#app_state.can_resume());
    let active = quote!(#h1::session::Activity::is_active(&#app_state.active));
    let has_work = quote!(#app_state.has_work());
    let http_mode = quote!(#h1::switch::Engine::mode(&#app_state.transitions));
    let request_clock = if enabled {
        quote!(self.as_ref().project_ref().#f_stamp.get_ref().0)
    } else {
        quote!(*self.as_ref().project_ref().#f_stamp.get_ref())
    };
    let scratch_value = if plan.upgrade {
        quote!(&mut #date.as_mut().get_mut().2)
    } else {
        quote!(&mut #scratch)
    };
    let scratch_init =
        (enabled && !plan.upgrade).then(|| quote!(let mut #scratch = ::std::vec::Vec::new();));
    let split = quote! {
        let #this = self.as_mut().project();
        let mut #date = #this.#f_stamp;
    };
    let begin = quote! {
        let #id = #ctx.id();
        let #now = {
            let #this = self.as_mut().project();
            #h1::server::deadline::Mode::begin(
                #this.#f_life, #driver.driver_ref().clock().now(),
            )
        };
        let mut #progress = #h1::server::deadline::Progress::default();
    };
    let finish_deadline = quote! {
        let #root = {
            let #this = self.as_mut().project();
            #h1::server::deadline::Mode::finish(
                #this.#f_life, #id, #now, #progress.head(), #progress.body(),
            )
        };
        if let Err(#cause) = #root.try_apply(&mut #ctx, #now) {
            #ctx.reject_deadline(#cause);
        }
    };
    let send = quote! {
        let #date = #request_clock;
        let #this = self.as_mut().project();
        #progress.merge(#app_state.send(
            #this.#f_core, #this.#f_life, #date, &mut #ctx, #driver, false,
        ));
    };
    let send = if enabled {
        quote! {
            match #http_mode {
                #h1::switch::Mode::Http | #h1::switch::Mode::Switching(_) => { #send }
                #h1::switch::Mode::Raw(_) => {}
            }
        }
    } else {
        send
    };
    let activate = if context.exec.tasks().is_empty() {
        TokenStream::new()
    } else {
        quote! {
            let #this = self.as_mut().project();
            #app_state.activate(
                #this.#f_core, #this.#f_life, #date, &mut #ctx, #driver, true,
            );
        }
    };
    let activate_http = quote! {
        let #date = #request_clock;
        if #app_state.deferred_action.is_some() || #can_resume {
            let #this = self.as_mut().project();
            #progress.merge(#app_state.send(
                #this.#f_core, #this.#f_life, #date, &mut #ctx, #driver, true,
            ));
        } else { #activate }
    };
    let activate = if enabled {
        quote! {
            match #http_mode {
                #h1::switch::Mode::Http => { #activate_http }
                #h1::switch::Mode::Switching(_) => {}
                #h1::switch::Mode::Raw(_) => {
                    #split
                    #scratch_init
                    if #ctx.is_closing() {
                        #app_state.finish_input(&mut #ctx, #driver, #scratch_value);
                    } else {
                        match #app_state.raw_flush(&mut #ctx, #driver, #scratch_value) {
                            #fiber::dope::manifold::app::receive::Outcome::Continue => {}
                            #fiber::dope::manifold::app::receive::Outcome::CloseAfter
                            | #fiber::dope::manifold::app::receive::Outcome::Failed(_) =>
                                #ctx.close_after(),
                        }
                    }
                }
            }
        }
    } else {
        activate_http
    };
    let eof = if enabled {
        quote! {
            #app_state.discard_remaining = 0;
            if !(#has_work) {
                #split
                #scratch_init
                #app_state.finish_input(&mut #ctx, #driver, #scratch_value);
            }
        }
    } else {
        quote!(#app_state.discard_remaining = 0;)
    };
    let drain = if enabled {
        quote! {
            #ctx.close_after();
            if matches!(#http_mode, #h1::switch::Mode::Raw(_)) {
                #split
                #scratch_init
                return #app_state.finish_input(&mut #ctx, #driver, #scratch_value);
            }
            if #can_resume { return #listener::handler::Drain::Pending; }
            if let Ok(#raw) = #app_state.transitions.staged_mut() {
                if let Ok((#finish, ())) = #raw.finish(()) { #finish.commit(); }
                return #listener::handler::Drain::Pending;
            }
            if #app_state.deferred_action.is_some() || #active {
                #listener::handler::Drain::Pending
            } else {
                #listener::handler::Drain::Complete
            }
        }
    } else {
        quote! {
            let #next = if #has_work {
                #listener::handler::Drain::Pending
            } else {
                #listener::handler::Drain::Complete
            };
            #ctx.close_after();
            #next
        }
    };
    let close_http = quote! {
        let #this = self.as_mut().project();
        #app_state.close::<#identity, #wire, _, _>(#this.#f_core, #this.#f_life, #id);
    };
    let close = if enabled {
        quote! {
            match #app_state.transitions.raw_mut() {
                Ok(#raw) => #raw.retire(),
                Err(#h1::switch::Mode::Http | #h1::switch::Mode::Switching(_)) => {
                    #close_http
                }
            }
        }
    } else {
        close_http
    };
    let blocked = enabled.then(|| {
        quote! {
            fn is_blocked(
                self: ::core::pin::Pin<&Self>, #app_state: &Self::Conn, _: #native_ref,
            ) -> bool { #app_state.is_blocked() }
        }
    });
    let controller = chunk::build(
        paths,
        context,
        plan,
        selection,
        &dispatch.methods.method_mask,
        transaction,
    );
    let cancellation = chunk::cancel(paths, context, plan);
    let [input_life, output_life, native_life, native_wire] =
        names.lives(["__input", "__output", "__native", "__native_wire"]);
    let [turn, lifecycle, clock, native_value] =
        names.locals(["turn", "lifecycle", "clock", "native"]);
    let empty = quote!(#h1::session::drive::Empty<
        #output_life, #native_life, #native_wire, 'd,
        #identity, #wire, #output, #tag, #execution,
    >);
    let full = quote!(#h1::session::drive::Full<
        #output_life, #native_life, #native_wire, 'd,
        #identity, #wire, #output, #tag, #execution,
    >);
    let observed = quote!(#h1::session::drive::Full<
        #output_life, #native_life, #native_wire, 'd,
        #identity, #wire, #output, #tag, #execution,
        #fiber::dope::net::link::egress::Charge,
    >);
    let entry = quote! {
        fn dispatch<#input_life, #output_life, #native_life, #native_wire>(
            self: ::core::pin::Pin<&mut Self>,
            #turn: &mut #h1::session::drive::Turn<
                '_, #input_life, 'd, #request_type, #active_type,
                #session, #transition, #capture,
            >,
            #lifecycle: &mut #mode,
            #clock: &#h1::server::date::Clock,
            #id: #id_type,
            mut #native_value: #empty,
        ) -> ::core::ops::ControlFlow<
            #h1::session::drive::Finish<#empty, #full, #observed>, #empty,
        >
        where 'd: #native_life + #native_wire
    };
    let request_binding = request_binding(paths, context, &plan.state.root, &entry, controller);
    let task_binding = task::methods(
        paths,
        context,
        plan,
        direct,
        &connection,
        &native,
        cancellation,
    );
    let native = quote!(
        #fiber::dope::manifold::network::listener::conn::Ctx<
            '_, #wire_lifetime, 'd, #identity, #wire, #output, #tag, #execution
        >
    );
    let (input_methods, input_impls) = input(
        paths,
        context,
        plan,
        &app_parameters,
        &application_type,
        &bounds,
        &connection,
        &native,
        &tag,
        &execution,
    );
    let audit = audit(paths, context, plan);
    let drained = drained(paths, names, plan);
    quote! {
        impl<#core_parameters> #h1::session::drive::Dispatch<'d, #identity, #wire, #mode>
            for #core_type where #bounds
        {
            type Request = #request_type;
            type Activity = #active_type;
            type Switch = #transition;
            type Frame = #frame;
            type Mode = #execution;
            #request_binding
            #task_binding
        }

        impl<#wire_lifetime, #app_parameters> #listener::handler::Application<#wire_lifetime, 'd, #identity>
            for #application_type
        where #bounds 'd: #wire_lifetime,
            #application: #h1::server::listener::failure::Policy<#wire>,
        {
            type Conn = #connection;
            type Build = ::core::convert::Infallible;
            type Wire = #wire;
            type WireFailure = Self;
            type Egress = #output;
            type EgressTag = #tag;
            type EgressMode = #execution;
            type Input = #source;
            const NOTIFY: bool = true;

            fn connection(
                self: ::core::pin::Pin<&Self>, _: &#fiber::dope::core::random::Seed,
            ) -> Result<Self::Conn, Self::Build> { Ok(#initialized) }

            fn build_failed(self: ::core::pin::Pin<&mut Self>, #error: Self::Build) {
                match #error {}
            }

            fn accept(
                self: ::core::pin::Pin<&mut Self>, _: &mut Self::Conn, #ctx: #native,
            ) -> #fiber::dope::manifold::app::receive::Outcome {
                let #this = self.project();
                let #id = #ctx.id();
                #core::life::Mode::observe(#this.#f_life, #core::life::Event::SessionOpened(#id));
                #core::life::Mode::observe(
                    #this.#f_life, #core::life::Event::SessionEstablished(#id),
                );
                #fiber::dope::manifold::app::receive::Outcome::Continue
            }

            fn discarded(
                mut self: ::core::pin::Pin<&mut Self>, _: &mut Self::Conn,
                mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) {
                #begin
                #progress.merge(#h1::server::deadline::Progress::new(
                    #h1::server::deadline::Head::Ready, #h1::server::deadline::Body::None,
                ));
                #finish_deadline
            }

            fn timeout(
                self: ::core::pin::Pin<&mut Self>, _: &mut Self::Conn,
                #ctx: #native, #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #listener::handler::Timeout<'d> {
                let #id = #ctx.id();
                let #now = #driver.driver_ref().clock().now();
                let #this = self.project();
                let #due = #h1::server::deadline::Mode::timeout(#this.#f_life, #id, #now);
                #due.resolve(#this.#f_life, #now)
            }

            fn activate(
                mut self: ::core::pin::Pin<&mut Self>, #app_state: &mut Self::Conn,
                mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) {
                #begin
                #activate
                #finish_deadline
            }

            fn eof(
                mut self: ::core::pin::Pin<&mut Self>, #app_state: &mut Self::Conn,
                mut #ctx: #native, _: #fiber::dope::manifold::app::receive::End,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) { #eof }

            fn drain(
                mut self: ::core::pin::Pin<&mut Self>, #app_state: &mut Self::Conn,
                mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #listener::handler::Drain { #drain }

            #blocked

            fn close_gate(
                self: ::core::pin::Pin<&Self>, #app_state: &Self::Conn, _: #native_ref,
            ) -> #fiber::dope::manifold::network::connection::slot::types::CloseGate {
                #app_state.close_gate()
            }

            fn can_receive(
                self: ::core::pin::Pin<&Self>, #app_state: &Self::Conn, _: #native_ref,
            ) -> bool {
                #app_state.can_receive()
            }

            fn close(
                mut self: ::core::pin::Pin<&mut Self>, #app_state: &mut Self::Conn, #id: #id_type,
            ) {
                {
                    let #this = self.as_mut().project();
                    #core::life::Mode::observe(
                        #this.#f_life, #core::life::Event::SessionClosing(#id),
                    );
                }
                #close
            }

            fn released(
                self: ::core::pin::Pin<&mut Self>, #id: #id_type,
                #body: #http::o3::mem::slot::Occupied<'_, Self::Egress>,
                #transport_tag: Self::EgressTag, #disposition: #listener::handler::Disposition,
            ) {
                drop(#body);
                let #this = self.project();
                if let Some((#exchange, #charge)) =
                    #core::life::sequence::Mode::transport(#this.#f_life, #id, #transport_tag)
                {
                    let #disposition = match #disposition {
                        #listener::handler::Disposition::Sent => #http::owner::cause::Transport::Sent,
                        #listener::handler::Disposition::Closed => #http::owner::cause::Transport::Closed,
                    };
                    #core::life::sequence::Mode::release(
                        #this.#f_life, #exchange, #charge, #disposition,
                    );
                }
            }

            fn send(
                mut self: ::core::pin::Pin<&mut Self>, #app_state: &mut Self::Conn,
                mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) {
                #begin
                #send
                #finish_deadline
            }

            fn retired(
                self: ::core::pin::Pin<&mut Self>,
                #app_state: &mut #connection,
                #ctx: #listener::conn::Retired<'_, 'd, #identity>,
            ) {
                let #id = #ctx.id();
                let #this = self.project();
                #core::life::sequence::Mode::close(#this.#f_life, &mut #app_state.session, #id);
                if let Some(#observer) = #core::life::Mode::observer(#this.#f_life) {
                    #core::life::Observer::audit(#observer, #id, #audit);
                    #core::life::Observer::observe(
                        #observer, #core::life::Event::SessionClosed(#id),
                    );
                }
            }

            #input_methods
            #drained
        }

        impl<#wire_lifetime, #app_parameters> #listener::handler::failures::Policy<
            #wire_lifetime, 'd, Self, #identity,
        > for #application_type
        where #bounds 'd: #wire_lifetime,
            #application: #h1::server::listener::failure::Policy<#wire>,
        {
            fn open_failed(
                #app: ::core::pin::Pin<&mut Self>,
                #cause: #fiber::dope::manifold::network::wire::open::Error<#wire_lifetime, #wire>,
            ) {
                let #this = #app.project().#f_core.project();
                #h1::server::listener::failure::Policy::open_failed(
                    *#this.#f_state, #cause,
                );
            }

            fn wire_failed(
                #app: ::core::pin::Pin<&mut Self>, _: &mut #connection,
                #ctx: #listener::conn::Ctx<
                    '_, #wire_lifetime, 'd, #identity, #wire, #output, #tag, #execution,
                >,
                #cause: #fiber::dope::manifold::network::wire::terminal::Error<#wire_lifetime, #wire>,
            ) {
                let #this = #app.project().#f_core.project();
                #h1::server::listener::failure::Policy::wire_failed(
                    *#this.#f_state, #ctx.id(), #cause,
                );
            }
        }

        #input_impls
    }
}

fn request_binding(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    root: &syn::Ident,
    entry: &TokenStream,
    request_body: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let h1 = &paths.h1;
    let [
        this,
        application_state,
        timer,
        tasks,
        quotas,
        ids,
        gzip,
        request,
        turn,
        chunked,
        payload_ranges,
        discard_remaining,
        deferred_action,
        transitions,
        session,
        active,
        rest,
        capture,
        connection_value,
        handoff,
        remaining,
        checkpoint,
        minimum,
        head_progress,
        body_progress,
    ] = names.locals([
        "this",
        "application_state",
        "timer",
        "tasks",
        "quotas",
        "ids",
        "gzip",
        "request",
        "turn",
        "chunked",
        "payload_ranges",
        "discard_remaining",
        "deferred_action",
        "transitions",
        "session",
        "active",
        "rest",
        "capture",
        "connection",
        "handoff",
        "remaining",
        "checkpoint",
        "minimum",
        "head_progress",
        "body_progress",
    ]);
    let [f_state, f_timer, f_tasks, f_quotas, f_ids, f_gzip] =
        ["state", "timer", "tasks", "quotas", "ids", "gzip"].map(crate::macros::tokens::local);
    let has_tasks = !context.exec.tasks().is_empty();
    let task_loan = has_tasks.then(|| {
        quote! {
            let mut #tasks = #this.#f_tasks.as_mut().scope();
        }
    });
    let quota = context
        .exec
        .tasks()
        .iter()
        .any(|task| task.quota().is_some())
        .then(|| quote!(let #quotas = #this.#f_quotas;));
    let makers = names.local("makers");
    let f_makers = crate::macros::tokens::local("task_producers");
    let ids = (!context.exec.fibers().is_empty()).then(|| {
        quote! {
            let #ids = #this.#f_ids;
            let #makers = #this.#f_makers;
            let #timer = *#this.#f_timer;
        }
    });
    let gzip = context
        .plan
        .entries
        .iter()
        .any(|item| matches!(item.mode, crate::app::serve::Mode::Sync))
        .then(|| quote!(let #gzip = #this.#f_gzip;));
    quote! {
        #entry {
            let mut #this = self.project();
            let #application_state = *#this.#f_state;
            #task_loan
            #quota
            #ids
            #gzip
            let #h1::session::drive::Turn {
                request: #request, chunked: #chunked,
                discard_remaining: #discard_remaining, deferred_action: #deferred_action,
                transitions: #transitions, session: #session, active: #active,
                rest: #rest, capture: #capture, connection: #connection_value,
                handoff: #handoff, remaining: #remaining, checkpoint: #checkpoint,
                minimum: #minimum, head_progress: #head_progress, body_progress: #body_progress,
            } = #turn;
            let #root { state: #request, ranges: #payload_ranges } = &mut **#request;
            let #chunked = &mut **#chunked;
            let #discard_remaining = &mut **#discard_remaining;
            let #deferred_action = &mut **#deferred_action;
            let #transitions = &mut **#transitions;
            let #session = &mut **#session;
            let #active = &mut **#active;
            let #checkpoint = *#checkpoint;
            let #minimum = *#minimum;
            #request_body
        }
    }
}

fn input(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    plan: &handle::H1Plan<'_, '_>,
    parameters: &TokenStream,
    application_type: &TokenStream,
    bounds: &TokenStream,
    connection: &TokenStream,
    native: &TokenStream,
    tag: &TokenStream,
    execution: &TokenStream,
) -> (TokenStream, TokenStream) {
    let names = &context.plan.spec.state_generics;
    let application = context.plan.spec.state.ty();
    let core = &paths.core;
    let h1 = &paths.h1;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let identity = names.ident("__ID");
    let wire = names.ident("__W");
    let retained_type = names.ident("__Retained");
    let [scope_lifetime, wire_lifetime] = names.lives(["__scope", "__wire"]);
    let [
        app_state,
        ctx,
        driver,
        app,
        this,
        clock,
        input,
        bytes,
        tail,
        flow,
        error,
        range,
        staged,
        raw,
        head,
        rest,
        next,
        outcome,
        scratch,
    ] = names.locals([
        "app_state",
        "ctx",
        "driver",
        "app",
        "this",
        "clock",
        "input",
        "bytes",
        "tail",
        "flow",
        "error",
        "range",
        "staged",
        "raw",
        "head",
        "rest",
        "next",
        "outcome",
        "scratch",
    ]);
    let [f_core, f_life, f_stamp] = ["core", "lifecycle", "stamp"].map(local);
    let enabled = matches!(plan.duplex.state(), duplex::State::Enabled);
    let output = plan.output(paths);
    let scoped_native = quote! {
        #fiber::dope::manifold::network::listener::conn::Ctx<
            '_, #wire_lifetime, 'd, #identity, #wire, #output, #tag, #execution
        >
    };
    let receive = quote!(#fiber::dope::manifold::app::receive);
    let scoped = quote!(#fiber::dope::manifold::network::wire::receive::scoped);
    let clock_value = if enabled {
        quote!(#app.as_ref().project_ref().#f_stamp.get_ref().0)
    } else {
        quote!(*#app.as_ref().project_ref().#f_stamp.get_ref())
    };
    let handoff = if enabled {
        quote! {
            (_, #h1::pump::Tail::Handoff { staged: (), range: #range }) =>
                #app_state.receive_handoff(#input, #head.budget(), #range),
        }
    } else {
        quote!((_, #h1::pump::Tail::Handoff { staged: #staged, .. }) => match #staged {})
    };
    let turn = quote! { {
        let #clock = #clock_value;
        let mut #tail = #h1::pump::Tail::Empty;
        let #flow = {
            let #this = #app.as_mut().project();
            #app_state.receive(
                #this.#f_core, #this.#f_life, #clock, #ctx, #bytes, #driver, &mut #tail,
            )
        };
        match (#flow, #tail) {
            (#h1::session::Flow::Closed, _) => #receive::Outcome::CloseAfter,
            (_, #h1::pump::Tail::Empty) => #receive::Outcome::Continue,
            #handoff
        }
    }};
    let scratch_init =
        (enabled && !plan.upgrade).then(|| quote!(let mut #scratch = ::std::vec::Vec::new();));
    let scratch_value = if plan.upgrade {
        quote!(&mut #app.as_mut().project().#f_stamp.get_mut().2)
    } else {
        quote!(&mut #scratch)
    };
    let raw_chunk = quote! {
        #app_state.receive_raw(#ctx, &#head, #driver, #scratch_value)
    };
    let http_turn = quote! {
        let #input = #head.input();
        let #bytes = #input.as_ref();
        #turn
    };
    let dispatch = if enabled {
        quote! {
            match #h1::switch::Engine::mode(&#app_state.transitions) {
                #h1::switch::Mode::Raw(_) => { #raw_chunk }
                #h1::switch::Mode::Switching(_) => return Err(#head.defer()),
                #h1::switch::Mode::Http => { #http_turn }
            }
        }
    } else {
        quote!({ #http_turn })
    };
    let blocked = enabled.then(|| {
        quote! {
            || match #app_state.transitions.raw() {
                Ok(#raw) => matches!(#raw.access(), #core::duplex::machine::Access::Blocked),
                Err(#h1::switch::Mode::Switching(_)) => true,
                Err(#h1::switch::Mode::Http) => false,
            }
        }
    });
    let head_method = (enabled || plan.cleartext.is_some()).then(|| quote! {
        fn __receive_head<#scope_lifetime, #wire_lifetime>(
            self: ::core::pin::Pin<&mut Self>, #app_state: &mut #connection,
            mut #ctx: #scoped_native,
            mut #head: #scoped::Head<#scope_lifetime, #wire_lifetime, 'd, #wire>,
            #driver: &mut #fiber::dope::core::driver::Local<'d>,
        ) -> Result<#receive::Outcome, #scoped::Pending<#scope_lifetime>>
        where 'd: #wire_lifetime {
            let mut #app = self;
            let #ctx = &mut #ctx;
            #scratch_init
            loop {
                let #outcome = #dispatch;
                match #outcome {
                    #receive::Outcome::Continue => {}
                    #outcome @ (#receive::Outcome::CloseAfter | #receive::Outcome::Failed(_)) =>
                        return Ok(#outcome),
                }
                let #rest = match #head.finish() {
                    Ok(#rest) => #rest,
                    Err(#error) => return Ok(#receive::Outcome::Failed(
                        #receive::Failure::Input(#error),
                    )),
                };
                if #ctx.pending_output() == #fiber::dope::manifold::network::connection::egress::Pending::Present
                    #blocked
                {
                    #rest.settle()?;
                    return Ok(#receive::Outcome::Continue);
                }
                let Some(#next) = #rest.head() else {
                    return Ok(#receive::Outcome::Continue);
                };
                #head = #next;
            }
        }
    });
    let head_impl = head_method.map(|head_method| {
        quote! {
            impl<#parameters> #application_type where #bounds {
                #head_method
            }
        }
    });
    let native_input = if enabled {
        quote! {
            fn retention(&self) -> #receive::limits::Budget { self.#f_stamp.1 }
            fn receive<#scope_lifetime, #retained_type: #http::o3::buffer::bytes::TryRetain>(
                self: ::core::pin::Pin<&mut Self>, #app_state: &mut Self::Conn,
                #ctx: #scoped_native,
                #input: #scoped::Input<#scope_lifetime, #wire_lifetime, 'd, #wire>,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> Result<#receive::Outcome, #scoped::Pending<#scope_lifetime>>
            where #wire_lifetime: #scope_lifetime {
                let Some(#head) = #input.head() else {
                    return Ok(#receive::Outcome::Continue);
                };
                self.__receive_head(#app_state, #ctx, #head, #driver)
            }
        }
    } else {
        quote! {
            fn receive<#scope_lifetime, #retained_type: #http::o3::buffer::bytes::TryRetain>(
                self: ::core::pin::Pin<&mut Self>, #app_state: &mut Self::Conn,
                mut #ctx: #native, #input: #retained_type,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #receive::Outcome
            where #wire_lifetime: #scope_lifetime {
                let #bytes = #input.as_ref();
                let #ctx = &mut #ctx;
                let mut #app = self;
                #turn
            }
        }
    };
    let cleartext = plan.cleartext.map(|h2| {
        let prefix = names.local("prefix");
        let request = &plan.state.name;
        let initialized = plan.connection(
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
            impl<#wire_lifetime, #parameters> #h2::server::runtime::cleartext::Http1<
                #wire_lifetime, 'd, #identity,
            > for #application_type
            where #bounds 'd: #wire_lifetime,
                #application: #h1::server::listener::failure::Policy<#wire>,
            {
                type TransportTag = #tag;
                fn prefixed(#prefix: #http::preface::Prefix) -> Self::Conn { #initialized }
                fn receive_head<#scope_lifetime>(
                    self: ::core::pin::Pin<&mut Self>, #app_state: &mut Self::Conn,
                    #ctx: #scoped_native,
                    #head: #scoped::Head<#scope_lifetime, #wire_lifetime, 'd, #wire>,
                    #driver: &mut #fiber::dope::core::driver::Local<'d>,
                ) -> Result<#receive::Outcome, #scoped::Pending<#scope_lifetime>>
                {
                    self.__receive_head(#app_state, #ctx, #head, #driver)
                }
            }
        }
    });
    (
        native_input,
        quote! {
            #head_impl
            #cleartext
        },
    )
}

fn audit(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let application = context.plan.spec.state.ty();
    let environment = names.lifetime("env");
    let state = &plan.state.name;
    let [
        app_state,
        header,
        head,
        source,
        prefix,
        roots,
        bytes,
        chunks,
        owners,
        ingress,
        pending,
        staged_bytes,
        snapshot,
    ] = names.locals([
        "app_state",
        "header",
        "head",
        "source",
        "prefix",
        "roots",
        "bytes",
        "chunks",
        "owners",
        "ingress",
        "pending",
        "staged_bytes",
        "snapshot",
    ]);
    let heads = plan.heads().map(|(index, item)| {
        let variant = super::plan::State::head(index);
        let request = item.entry.schema(paths, application, &environment);
        let line = super::route::line_type(paths, &request, item.entry);
        let projection = super::route::projection(paths, &request, item.entry.upgrade);
        quote! {
            #state::#variant { header: #header } => {
                let (#bytes, #chunks) = <#projection as
                    #h1::wire::head::Storage<#request, #line>>::retained(
                        &#header.source, &#header.token,
                    );
                (1, #bytes, #chunks)
            }
        }
    });
    let bodies = plan
        .heads()
        .filter(|(_, item)| !item.entry.upgrade && !item.empty_body())
        .flat_map(|(index, item)| {
            super::plan::State::waits(item)
                .iter()
                .map(|(phase, closed, _)| {
                    let variant = quote::format_ident!("{phase}{index:04}");
                    let field = (!*closed).then(|| quote!(ingress: #ingress,));
                    let retained = if *closed {
                        quote!(0)
                    } else {
                        quote!(#ingress.retained_len())
                    };
                    let retained_chunks = if *closed {
                        quote!(0)
                    } else {
                        quote!(#ingress.audit_chunks())
                    };
                    if matches!(item.mode, crate::app::serve::Mode::Fiber { .. }) {
                        quote!(#state::#variant { #field .. } => (1, #retained, #retained_chunks))
                    } else {
                        let request = item.entry.schema(paths, application, &environment);
                        let projection = quote!(<#request as #core::route::Schema>::Head);
                        quote! {
                            #state::#variant { fields: #head, #field .. } => {
                                let #bytes = <#projection as
                                    #core::request::raw::Projection<#request>>::retained(#head);
                                (1, #bytes + #retained, usize::from(#bytes != 0) + #retained_chunks)
                            }
                        }
                    }
                })
                .collect::<Vec<_>>()
        });
    let prefix_arm = plan.cleartext.map(|_| {
        quote! {
            #state::Prefix { prefix: #prefix } => (1, #prefix.as_ref().len(), 1),
        }
    });
    let active = if context.exec.tasks().is_empty() {
        quote!(let #owners = 0; let #staged_bytes = 0;)
    } else if plan.streaming {
        let active = &plan.state.active;
        quote! {
            let (#owners, #staged_bytes) = match &#app_state.active {
                #active::Idle => (0, 0),
                #active::Task { .. } => (1, 0),
                #active::Pending { value: #pending, .. } => (
                    1,
                    #fiber::dope::core::io::transfer::Len::from_nonzero(
                        #pending.0.geometry().wire(),
                    ).into_raw(),
                ),
            };
        }
    } else {
        quote! {
            let #owners = usize::from(#app_state.active.is_some());
            let #staged_bytes = 0;
        }
    };
    quote! {
        {
            let (#roots, #bytes, #chunks) = match &#app_state.request.state {
                #state::Empty => (0, 0, 0),
                #state::Line { source: #source } => (1, #source.len(), 1),
                #state::Unrouted { header: #header } => {
                    let (#bytes, #chunks) = <#core::request::raw::Values<()> as
                        #h1::wire::head::Storage<(), #http::h1::head::line::Parts>>::retained(
                            &#header.source, &#header.token,
                        );
                    (1, #bytes, #chunks)
                }
                #prefix_arm
                #(#heads,)*
                #(#bodies,)*
            };
            #active
            let mut #snapshot = #core::life::audit::Snapshot::default().request(
                #roots, #app_state.recv.len() + #bytes,
                usize::from(!#app_state.recv.is_empty())
                    + #chunks,
                #roots,
            ).task(#owners, #owners, 0).owners(#owners).stage_bytes(#staged_bytes)
                .conn_ready(0);
            if #owners == 0 { #snapshot = #snapshot.owner_bytes(0); }
            #snapshot
        }
    }
}

fn drained(
    paths: &Paths,
    names: &crate::types::Generics,
    plan: &handle::H1Plan<'_, '_>,
) -> TokenStream {
    if !matches!(plan.duplex.state(), duplex::State::Enabled) {
        return TokenStream::new();
    }
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let [identity, wire] = names.idents(["__ID", "__W"]);
    let wire_lifetime = names.lifetime("__wire");
    let [app_state, ctx] = names.locals(["app_state", "ctx"]);
    quote! {
        const DRAIN_NOTIFY: bool = true;
            fn drains(#app_state: &Self::Conn) -> bool {
                !matches!(
                    #h1::switch::Engine::mode(&#app_state.transitions), #h1::switch::Mode::Http,
                )
            }
            fn send_drained(
                self: ::core::pin::Pin<&mut Self>, #app_state: &mut Self::Conn,
                mut #ctx: #fiber::dope::manifold::network::listener::conn::Drained<
                    '_, #wire_lifetime, 'd, #identity, #wire,
                >,
            ) -> #fiber::dope::manifold::network::listener::handler::PostDrain {
                #app_state.drained(&mut #ctx)
            }
    }
}
