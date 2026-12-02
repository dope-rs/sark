use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::serve::{duplex, flat, handle},
    macros::tokens::local,
    runtime::paths::Paths,
};

use super::super::task::body::{Phase, Stage};

mod chunk;
pub(super) mod task;

pub(super) fn build(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    plan: &handle::H1Plan<'_, '_>,
    dispatch: &handle::dispatch::Dispatch,
    selection: &handle::head::Names,
    direct: &flat::Flat,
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
    let params = |clock: bool, lifecycle: bool| {
        let clock = clock.then_some(&clock_lifetime);
        let clock = clock.as_slice();
        let modes = lifecycle.then_some(&mode);
        let modes = modes.as_slice();
        quote! {
            #brand: #environment,
            #environment,
            #(#source_lives: #environment,)*
            #(#clock,)*
            'd: #environment #(+ #clock)*,
            #(#declarations,)*
            #identity: #fiber::Identity,
            #wire: #fiber::dope::manifold::network::wire::Spec + 'd,
            #(#modes,)*
            #task_types
            #(#items,)*
        }
    };
    let app_parameters = params(true, true);
    let core_parameters = params(false, true);
    let core_arguments = dispatch
        .shape
        .core
        .with(quote!(#fiber::manifold::runtime::Direct), quote!(()));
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
    let active_type = if !plan.has_tasks() {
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
    let request_type = &plan.state.ty;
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
    let (task_bounds, producer_bounds) =
        context
            .exec
            .task_bounds(paths, spec, &quote!(()), &quote!(()), false);
    let invoke_bounds = spec.invoke_bounds(
        paths,
        spec.route_specs.iter(),
        &quote!(()),
        &quote!(()),
        true,
    );
    let receive_bounds = quote! {
        #invoke_bounds
        #task_bounds #producer_bounds
        #base_bounds
        #storage_bounds
        #(#item_bounds)*
    };
    let bounds = quote! {
        #receive_bounds
        #mode: #core::life::sequence::Mode<#id_type, TransportTag: 'd>
            + #h1::server::deadline::Mode<'d, #identity>,
    };
    let receiving = chunk::bindings(
        paths,
        context,
        plan,
        direct,
        &core_parameters,
        &core_type,
        &bounds,
    );
    let [
        app_state,
        ctx,
        driver,
        this,
        date,
        app,
        id,
        cause,
        error,
        body,
        transport_tag,
        disposition,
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
    let initialized = plan.connection(paths, quote!(#request::Empty));
    let clock_loan = if enabled {
        quote!(&#date.0)
    } else {
        quote!(&*#date)
    };
    let scratch = if plan.upgrade {
        quote!([&mut #date.2])
    } else {
        quote!([])
    };
    let scratch_count = usize::from(plan.upgrade);
    let notify = |activate: bool| {
        quote! {
            let #this = self.as_mut().project();
            let #date = #this.#f_stamp.get_mut();
            #app_state.notify::<#activate, #scratch_count, #identity, #wire, _, _>(
                #this.#f_core, #this.#f_life, #clock_loan, &mut #ctx, #driver, #scratch,
            );
        }
    };
    let send = notify(false);
    let activate = notify(true);
    let scratch_projection = plan.upgrade.then(|| {
        quote! {
            let #this = self.as_mut().project();
            let #date = #this.#f_stamp.get_mut();
        }
    });
    let eof = quote! {
        #scratch_projection
        #app_state.eof(&mut #ctx, #driver, #scratch);
    };
    let drain = quote! {
        #scratch_projection
        #app_state.drain(&mut #ctx, #driver, #scratch)
    };
    let close = quote! {
        let #this = self.as_mut().project();
        #app_state.close::<#identity, #wire, _, _>(#this.#f_core, #this.#f_life, #id);
    };
    let blocked = enabled.then(|| {
        quote! {
            fn is_blocked(
                self: ::core::pin::Pin<&Self>, #app_state: &Self::Conn, _: #native_ref,
            ) -> bool { #app_state.is_blocked() }
        }
    });
    let method_mask = &dispatch.methods.method_mask;
    let [request_body, route_body, stored_body] =
        chunk::build(paths, context, plan, selection, direct);
    let cancellation = chunk::cancel(paths, context, plan);
    let request = names.local("request");
    let request_state = names.local("__request_state");
    let [
        input_life,
        cursor_life,
        fresh_life,
        output_life,
        native_life,
        native_wire,
    ] = names.lives([
        "__input",
        "__cursor",
        "__fresh",
        "__output",
        "__native",
        "__native_wire",
    ]);
    let [turn, lifecycle, clock, native_value, input, line] =
        names.locals(["turn", "lifecycle", "clock", "native", "input", "line"]);
    let empty = quote!(#h1::session::drive::Empty<
        #output_life, #native_life, #native_wire, 'd,
        #identity, #wire, #output, #tag, #execution,
    >);
    let result = quote!(::core::ops::ControlFlow<
        #h1::session::drive::Completion, #empty,
    >);
    let entry = quote! {
        fn dispatch<#output_life, #native_life, #native_wire>(
            self: ::core::pin::Pin<&mut Self>,
            #input: &mut #h1::Cursor<'_, '_>,
            #request_state: &mut #request_type,
            #turn: &mut #h1::session::drive::Turn<
                '_, 'd, #active_type, #session, #transition, #capture,
            >,
            #lifecycle: &mut #mode,
            #clock: &#h1::server::date::Clock,
            #id: #id_type,
            #native_value: #empty,
        ) -> #result
        where 'd: #native_life + #native_wire
    };
    let route_entry = quote! {
        fn route<#input_life, #cursor_life, #fresh_life, #output_life, #native_life, #native_wire>(
            self: ::core::pin::Pin<&mut Self>,
            #line: #http::h1::head::line::Request<
                &#input_life mut #h1::Cursor<#cursor_life, #fresh_life>,
            >,
            #request_state: &mut #request_type,
            #turn: &mut #h1::session::drive::Turn<
                '_, 'd, #active_type, #session, #transition, #capture,
            >,
            #lifecycle: &mut #mode,
            #clock: &#h1::server::date::Clock,
            #id: #id_type,
            #native_value: #empty,
        ) -> #result
        where 'd: #native_life + #native_wire
    };
    let route_stored_entry = quote! {
        fn route_stored<#output_life, #native_life, #native_wire>(
            self: ::core::pin::Pin<&mut Self>,
            #line: #http::h1::head::line::Request<
                #core::o3::buffer::bytes::window::Snapshot<{
                    #h1::wire::recv::BODY_CAPACITY
                }>,
            >,
            #input: &mut #h1::Cursor<'_, '_>,
            #request_state: &mut #request_type,
            #turn: &mut #h1::session::drive::Turn<
                '_, 'd, #active_type, #session, #transition, #capture,
            >,
            #lifecycle: &mut #mode,
            #clock: &#h1::server::date::Clock,
            #id: #id_type,
            #native_value: #empty,
        ) -> #result
        where 'd: #native_life + #native_wire
    };
    let task_binding = task::methods(paths, context, plan, direct, &connection, &native);
    let native = quote!(
        #fiber::dope::manifold::network::listener::conn::Ctx<
            '_, #wire_lifetime, 'd, #identity, #wire, #output, #tag, #execution
        >
    );
    let (input_methods, input_impls) = self::input(
        paths,
        context,
        plan,
        &app_parameters,
        &application_type,
        &bounds,
        &native,
        &tag,
        &execution,
    );
    let constructor_parameters = &dispatch.shape.core_generic_def;
    let constructor_bounds = spec.request_bounds(paths, spec.route_specs.iter());
    let constructor_futures = &context.exec.slab_bounds;
    let constructor_storage = names.ident("__P");
    let constructor_queued = names.ident("__Queued");
    let constructor_arguments = dispatch
        .shape
        .core
        .with(&constructor_storage, &constructor_queued);
    let constructors = plan.duplex.constructors(
        paths,
        constructor_parameters,
        &quote!(#core_name #constructor_arguments),
        &quote!(#constructor_bounds #(#constructor_futures)*),
        false,
    );
    let audit = audit(paths, context, plan);
    let drained = drained(paths, names, plan);
    quote! {
        #constructors
        #receiving

        impl<#core_parameters> #h1::session::drive::Dispatch<'d, #identity, #wire, #mode>
            for #core_type where #bounds
        {
            type Request = #request_type;
            type Activity = #active_type;
            type Switch = #transition;
            type Frame = #frame;
            type Mode = #execution;
            const METHODS: u8 = #method_mask;
            #entry { let #request_state = ::core::ptr::from_mut(#request_state); #request_body }
            #route_entry { let #request_state = ::core::ptr::from_mut(#request_state); #route_body }
            #route_stored_entry { let #request_state = ::core::ptr::from_mut(#request_state); #stored_body }
            #task_binding
            fn cancel_request(#request: &mut Self::Request, #lifecycle: &mut #mode) {
                #cancellation
            }
            #audit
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
                #h1::session::drive::opened(#this.#f_life, #ctx.id())
            }

            fn discarded(
                mut self: ::core::pin::Pin<&mut Self>, _: &mut Self::Conn,
                mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) {
                let #this = self.as_mut().project();
                #h1::session::drive::discarded(#this.#f_life, &mut #ctx, #driver);
            }

            fn timeout(
                self: ::core::pin::Pin<&mut Self>, _: &mut Self::Conn,
                #ctx: #native, #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #listener::handler::Timeout<'d> {
                let #this = self.project();
                #h1::session::drive::timeout(#this.#f_life, #ctx.id(), #driver)
            }

            fn activate(
                mut self: ::core::pin::Pin<&mut Self>, #app_state: &mut Self::Conn,
                mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) {
                #activate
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
                #close
            }

            fn released(
                self: ::core::pin::Pin<&mut Self>, #id: #id_type,
                #body: #http::o3::mem::slot::Occupied<'_, Self::Egress>,
                #transport_tag: Self::EgressTag, #disposition: #listener::handler::Disposition,
            ) {
                let #this = self.project();
                #h1::session::drive::released(
                    #this.#f_life, #id, #body, #transport_tag, #disposition,
                );
            }

            fn send(
                mut self: ::core::pin::Pin<&mut Self>, #app_state: &mut Self::Conn,
                mut #ctx: #native,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) {
                #send
            }

            fn retired(
                self: ::core::pin::Pin<&mut Self>,
                #app_state: &mut #connection,
                #ctx: #listener::conn::Retired<'_, 'd, #identity>,
            ) {
                let #this = self.project();
                #app_state.retired::<#identity, #wire, _, #core_type>(#this.#f_life, #ctx);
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

fn input(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    plan: &handle::H1Plan<'_, '_>,
    parameters: &TokenStream,
    application_type: &TokenStream,
    bounds: &TokenStream,
    native: &TokenStream,
    tag: &TokenStream,
    execution: &TokenStream,
) -> (TokenStream, TokenStream) {
    let names = &context.plan.spec.state_generics;
    let application = context.plan.spec.state.ty();
    let h1 = &paths.h1;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let identity = names.ident("__ID");
    let wire = names.ident("__W");
    let retained_type = names.ident("__Retained");
    let [scope_lifetime, wire_lifetime] = names.lives(["__scope", "__wire"]);
    let [app_state, ctx, driver, this, date, input, head] = names.locals([
        "app_state",
        "ctx",
        "driver",
        "this",
        "date",
        "input",
        "head",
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
    let clock_loan = if enabled {
        quote!(&#date.0)
    } else {
        quote!(&*#date)
    };
    let scratch = if plan.upgrade {
        quote!([&mut #date.2])
    } else {
        quote!([])
    };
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
                let #this = self.project();
                let #date = #this.#f_stamp.get_mut();
                #app_state.receive_scoped(
                    #this.#f_core, #this.#f_life, #clock_loan, #ctx, #input, #driver, #scratch,
                )
            }
        }
    } else {
        quote! {
            fn receive<#scope_lifetime, #retained_type: #http::o3::buffer::bytes::TryRetain>(
                self: ::core::pin::Pin<&mut Self>, #app_state: &mut Self::Conn,
                #ctx: #native, #input: #retained_type,
                #driver: &mut #fiber::dope::core::driver::Local<'d>,
            ) -> #receive::Outcome
            where #wire_lifetime: #scope_lifetime {
                let #this = self.project();
                let #date = #this.#f_stamp.get_mut();
                #app_state.receive_bytes(
                    #this.#f_core, #this.#f_life, #clock_loan, #ctx, #input, #driver,
                )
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
        let scratch = enabled.then(|| {
            if plan.upgrade {
                quote!(, &mut #date.2)
            } else {
                quote!(, ::std::vec::Vec::new())
            }
        });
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
                ) -> Result<#receive::Outcome, #scoped::Pending<#scope_lifetime>> {
                    let #this = self.project();
                    let #date = #this.#f_stamp.get_mut();
                    #app_state.receive_head(
                        #this.#f_core, #this.#f_life, #clock_loan, #ctx, #head, #driver #scratch,
                    )
                }
            }
        }
    });
    (native_input, quote!(#cleartext))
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
        state_value,
        active_value,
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
            item.h1_stages()
                .map(|(phase, stage, _)| {
                    let variant = quote::format_ident!("{phase}{index:04}");
                    let empty = matches!(stage, Stage::Receiving(Phase::Finished)) || matches!(&item.mode,
                        crate::app::serve::Mode::Fiber { fiber, .. }
                            if matches!(fiber.body, crate::app::inputs::Body::Discarded));
                    let field = (!empty).then(|| quote!(ingress: #ingress,));
                    let schema = item.entry.schema(paths, application, &environment);
                    let codec = if matches!(item.mode, crate::app::serve::Mode::Fiber { .. }) {
                        quote!(<#schema as #core::route::Own<'d>>::Codec)
                    } else {
                        quote!(<#schema as #core::route::Schema>::Body)
                    };
                    let buffer = quote!(<#codec as #core::body::Codec<'d>>::Buffer);
                    let ingress_type = quote!(<#buffer as #core::body::Buffer<'d>>::Ingress);
                    let retained = if empty {
                        quote!(0)
                    } else {
                        quote!(<#ingress_type as #core::body::ingress::Ingress<'d, #buffer>>::retained_len(#ingress))
                    };
                    let retained_chunks = if empty {
                        quote!(0)
                    } else {
                        quote!(<#ingress_type as #core::body::ingress::Ingress<'d, #buffer>>::audit_chunks(#ingress))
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
    let active = if !plan.has_tasks() {
        quote!((0, 0))
    } else if plan.streaming {
        let active = &plan.state.active;
        quote! {
            match #active_value {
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
        quote!((usize::from(#active_value.is_some()), 0))
    };
    quote! {
        fn audit_request(#state_value: &Self::Request) -> (usize, usize, usize) {
            match #state_value {
                #state::Empty => (0, 0, 0),
                #state::Line { source: #source } => (1, #core::o3::buffer::write::consume::Consume::remaining(#source), 1),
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
            }
        }
        fn audit_active(#active_value: &Self::Activity) -> (usize, usize) {
            #active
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
    let fiber = &paths.fiber;
    let [identity, wire] = names.idents(["__ID", "__W"]);
    let wire_lifetime = names.lifetime("__wire");
    let [app_state, ctx] = names.locals(["app_state", "ctx"]);
    quote! {
        const DRAIN_NOTIFY: bool = true;
            fn drains(#app_state: &Self::Conn) -> bool {
                #app_state.drains()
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
