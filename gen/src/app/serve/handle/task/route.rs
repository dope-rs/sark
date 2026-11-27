use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{
        serve::{self, handle},
        spec,
    },
    runtime::paths::{Path, Paths},
};

pub(super) struct Native {
    pub(super) take: TokenStream,
    pub(super) pending: TokenStream,
    pub(super) need_input: TokenStream,
    pub(super) failed: TokenStream,
    pub(super) ready: TokenStream,
}

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Open,
    Finished,
}

pub(super) fn h3_begin(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    head_type: &syn::Ident,
    h3: &Path,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let protocol = super::body::Protocol::H3;
    let state = spec.state.ty();
    let env = names.lifetime("env");
    let [loan, scope] = names.lives(["__loan", "__native_scope"]);
    let [origin, observer, deadline, buffer, identity, reconcile] = names.idents([
        "__Origin",
        "__Observer",
        "__Deadline",
        "__Buffer",
        "__H3_ID",
        "__Reconcile",
    ]);
    let [
        root,
        vacant,
        ledger,
        native,
        head,
        length,
        boundary,
        limit,
        track,
        start,
        error,
        code,
        initial,
        response,
        this,
        id,
        input,
        fields,
        view,
        session,
    ] = names.locals([
        "__root",
        "__vacant",
        "__ledger",
        "__native",
        "__head",
        "__content_length",
        "__boundary",
        "__limit",
        "__track",
        "__start",
        "__error",
        "__code",
        "__initial",
        "__response",
        "this",
        "__sark_id",
        "__input",
        "__fields",
        "__view",
        "__session",
    ]);
    let segments = names.local("__segments");
    let [f_core, f_state, f_ids] = ["core", "state", "ids"].map(crate::macros::tokens::local);
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        let route = &item.entry.route;
        let variant = &item.prepared;
        let schema = item.entry.schema(paths, state, &env);
        let policy = quote!(<#schema as #core::route::Schema>::Body);
        let projection = quote!(<#schema as #core::route::Schema>::Head);
        let own = quote!(<#schema as #core::route::Own>);
        let method = item.entry.method.http_token(paths);
        let guard = handle::guard_type(&item.entry.guards).map(|guard| quote! {
            let mut #initial = #h3::manifold::encoder::Initial::new(
                #core::manifold::task::response::State::Complete(#core::life::Outcome::Rejected),
            );
            let #head = match #native.encoder(&#root, &mut #initial)
                .admit::<#schema, #guard, #state>(#head, &#method, #this)
            {
                ::core::ops::ControlFlow::Continue(#head) =>
                    <#projection as #core::request::raw::Read<#schema>>::project(#head),
                ::core::ops::ControlFlow::Break(#response) => {
                    return #root.guarded_response(#vacant, #initial, #response, #native);
                }
            };
        });
        let admitted = quote! {
            if let Err(#code) = #native.admitted(&#root, #boundary) {
                ::core::mem::drop(#head);
                #root.reserve(#vacant);
                return #h3::manifold::server::Outcome::Close(#code);
            }
            #guard
        };
        let body = match &item.mode {
            serve::Mode::Duplex { family } if !item.entry.upgrade => {
                let wrapped = context.plan.duplex.wrap(*family, true, quote!(#session));
                quote! {
                    #admitted
                    if matches!(#length, Some(1..)) {
                        ::core::mem::drop(#head);
                        return #root.status(
                            #vacant, #http::payload::response::status::Code::BAD_REQUEST, #native,
                        );
                    }
                    let #session = {
                        let #view = <#projection as #core::request::raw::Projection<#schema>>::borrow(&#head);
                        let #input = <#policy as #core::body::Policy>::empty_at(&[]);
                        match <#schema as #core::route::Project>::try_view(&#view, #input) {
                            Ok(#view) => Ok(<#route as #core::duplex::Route<#env, #state>>::open(#view, #this)),
                            Err(#error) => Err(<#schema as #core::route::Project>::reject(#error)),
                        }
                    };
                    ::core::mem::drop(#head);
                    match #session {
                        Ok(#session) => #root.duplex(#vacant, #wrapped, #boundary, #native, #segments),
                        Err(#error) => #root.status(#vacant, #error.status(), #native),
                    }
                }
            }
            serve::Mode::Duplex { .. } => quote! {
                #admitted
                ::core::mem::drop(#head);
                #root.status(
                    #vacant, #http::payload::response::status::Code::INTERNAL_SERVER_ERROR, #native,
                )
            },
            _ => {
                let plan = quote! {
                    let #start = match #core::body::admit::Plan::new(
                        <#schema as #core::route::Schema>::BODY_RETENTION,
                        <#route>::MAX_BODY,
                        #core::body::admit::Length::from_option(#length),
                    ).try_start(#limit, #boundary) {
                        Ok(#start) => #start,
                        Err(#error) => {
                            if matches!(#boundary, #core::manifold::stream::Boundary::End) {
                                #native.input_finished(&#root);
                            }
                            let #code = #h3::manifold::server::body_error_code(&#error);
                            ::core::mem::drop(#head);
                            #root.reserve(#vacant);
                            return #h3::manifold::server::Outcome::Reject(#code);
                        }
                    };
                    #admitted
                };
                if matches!(item.mode, serve::Mode::Stream { .. }) {
                    quote! {
                        #plan
                        let #code = #native.unsupported();
                        ::core::mem::drop(#head);
                        #root.reserve(#vacant);
                        #h3::manifold::server::Outcome::Reject(#code)
                    }
                } else {
                    let task = item.kind == spec::Kind::Fiber;
                    let issued = task.then(|| quote! {
                        let #id = match self.#f_core.#f_ids.try_next() {
                            Ok(#id) => #id,
                            Err(_) => {
                                ::core::mem::drop(#head);
                                #root.reserve(#vacant);
                                return #h3::manifold::server::Outcome::Reject(#h3::frame::ErrorCode::ExcessiveLoad);
                            }
                        };
                        let #fields = match #own::fields(
                            <#projection as #core::request::raw::Projection<#schema>>::retain(#head), #id,
                        ) {
                            Ok(#fields) => #fields,
                            Err(#error) => {
                                return #root.status(#vacant, #own::reject(#error).status(), #native);
                            }
                        };
                    });
                    let codec_failed = if task {
                        quote! {
                            let #code = <#own::Codec<'d> as #core::body::Codec<'d>>::reject_init(&#error).status();
                            ::core::mem::drop(#error);
                            ::core::mem::drop(#fields);
                            return #root.status(#vacant, #code, #native);
                        }
                    } else {
                        quote!(match #error {})
                    };
                    let waiting = quote! {
                        let _ = #root.wait(#input, #h3::manifold::server::InputWork::PollRequired);
                        #h3::manifold::server::Outcome::Done
                    };
                    let open_done = if task {
                        waiting.clone()
                    } else {
                        quote! {
                            let _ = #root.wait(#input, #h3::manifold::server::InputWork::NeedInput);
                            #h3::manifold::server::Outcome::Done
                        }
                    };
                    let finished_done = if task {
                        waiting
                    } else {
                        h3_sync(
                            paths,
                            context,
                            item,
                            h3,
                            &quote! {
                                #root.head_response(#vacant, #initial, #response, #native)
                            },
                        )
                    };
                    let open = super::body::initialize(
                        paths,
                        spec,
                        protocol,
                        item,
                        false,
                        false,
                        &open_done,
                        &codec_failed,
                    );
                    let finished = super::body::initialize(
                        paths,
                        spec,
                        protocol,
                        item,
                        false,
                        true,
                        &finished_done,
                        &codec_failed,
                    );
                    quote! {
                        #plan
                        #issued
                        match #start {
                            #core::body::admit::Start::Open(#track) => { #open }
                            #core::body::admit::Start::Finished(#track) => { #finished }
                        }
                    }
                }
            }
        };
        arms.extend(quote!(#head_type::#variant(#head, #length) => { #body }));
    }
    quote! {
        fn h3_begin<
            #loan, #scope, #origin, #observer, #deadline, #buffer,
            const #reconcile: bool,
        >(
            &self,
            #head: Self::Head,
            #root: #h3::manifold::server::Input<#loan, 'd, Self, #observer::Retention, #origin, #identity>,
            mut #vacant: #core::body::credit::Loan<
                #core::o3::mem::slot::Vacant<#loan, Self::Incoming>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            mut #native: #h3::manifold::server::Head<
                '_, #scope, 'd, Self::Plan, #observer, #deadline, #buffer, #identity, #reconcile,
            >,
            #segments: &#core::o3::buffer::segments::source::ContiguousPool<'d>,
            #limit: usize,
            #boundary: #core::manifold::stream::Boundary,
        ) -> #h3::manifold::server::Outcome
        where
            Self: #loan,
            #origin: #core::body::credit::Origin,
            #observer: #core::life::Mode<
                    #h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #identity>,
                    #h3::quic::wire::stream::Id,
                > + #h3::manifold::server::failure::Sink<
                    #h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #identity>,
                >,
            #observer::Retention: #h3::quic::stream::release::Mode,
            #deadline: #h3::manifold::server::deadline::state::State<'d>,
            #buffer: #h3::quic::stream::Recv,
        {
            let #this = self.#f_core.#f_state;
            match #head { #arms }
        }
    }
}

pub(super) fn task(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    protocol: super::body::Protocol,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
    phase: Phase,
    native: &Native,
) -> TokenStream {
    let spec = context.plan.spec;
    let symbols = &spec.state_generics;
    let core = &paths.core;
    let env = symbols.lifetime("env");
    let schema = item.entry.schema(paths, spec.state.ty(), &env);
    let own = quote!(<#schema as #core::route::Own>);
    let codec = quote!(#own::Codec<'d>);
    let raw = protocol.raw(spec);
    let [input, body, fields, id] = symbols.locals(["__input", "__body", "__fields", "__sark_id"]);
    let [ledger, evidence, budget, error] =
        symbols.locals(["__ledger", "__evidence", "__budget", "__error"]);
    let [part, len, output, release] =
        symbols.locals(["__part", "__length", "__output", "__release"]);
    let [request, layout, vacant, selected] =
        symbols.locals(["__request", "__layout", "__vacant", "__selected"]);
    let take = &native.take;
    let pending = &native.pending;
    let need_input = &native.need_input;
    let failed = &native.failed;
    let ready = &native.ready;
    match phase {
        Phase::Open => quote! {
            let #body = ::core::ptr::NonNull::from(#body);
            match #core::body::Receiving::<'d, #codec>::step_open(
                unsafe { #input.reborrow().project(#body) },
                #ledger,
                &mut #evidence,
                #budget,
            ) {
                ::core::task::Poll::Pending => { #pending }
                ::core::task::Poll::Ready(Ok(())) => { #need_input }
                ::core::task::Poll::Ready(Err(#error)) => { #failed }
            }
        },
        Phase::Finished => quote! {
            let #body = ::core::ptr::NonNull::from(#body);
            let #part = match #core::body::Receiving::<
                'd, #codec, #core::body::admit::Finished,
            >::step_finished(
                unsafe { #input.reborrow().project(#body) },
                #ledger,
                &mut #evidence,
                #budget,
            ) {
                ::core::task::Poll::Pending => { #pending }
                ::core::task::Poll::Ready(Err(#error)) => { #failed }
                ::core::task::Poll::Ready(Ok(#part)) => #part,
            };
            #take
            let mut #vacant = #input.into_uninit();
            let mut #selected = #vacant.reborrow();
            let #layout = #selected.as_mut_ptr().cast::<#raw::Task<
                'd,
                #own::Fields<'d>,
                #core::body::Receiving<'d, #codec, #core::body::admit::Finished>,
            >>().as_ptr();
            let (#id, #fields, #body, #len) = unsafe {
                let #body = ::core::ptr::NonNull::from(&mut (*#layout).body);
                (
                    (*#layout).id,
                    ::core::ptr::read(::core::ptr::addr_of!((*#layout).fields)),
                    #body,
                    #body.as_ref().len(),
                )
            };
            let (#output, #release) = #core::body::Receiving::finish(
                unsafe { #selected.project(#body).into_slot() }, #part,
            );
            let #request = #own::finish(#fields, #output, #len, #id);
            #core::body::credit::Evidence::build_ready(&mut #evidence);
            #core::body::credit::Admitted::admit(#release, #ledger, &mut #evidence);
            #ready
        },
    }
}

pub(super) fn h3_push(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h3: &Path,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let protocol = super::body::Protocol::H3;
    let incoming = protocol.name(spec);
    let [loan, scope] = names.lives(["__loan", "__native_scope"]);
    let [origin, observer, deadline, buffer, id, reconcile] = names.idents([
        "__Origin",
        "__Observer",
        "__Deadline",
        "__Buffer",
        "__H3_ID",
        "__Reconcile",
    ]);
    let [
        root,
        input,
        ledger,
        native,
        source,
        boundary,
        request,
        connection,
    ] = names.locals([
        "__root",
        "__input",
        "__ledger",
        "__native",
        "__source",
        "__boundary",
        "__request_limit",
        "__connection_limit",
    ]);
    let [body, evidence, error, code, pointer] =
        names.locals(["__body", "__evidence", "__error", "__code", "__pointer"]);
    let mut arms = TokenStream::new();
    for item in context
        .plan
        .entries
        .iter()
        .filter(|item| matches!(item.kind, spec::Kind::Sync | spec::Kind::Fiber))
    {
        let schema = item
            .entry
            .schema(paths, spec.state.ty(), &names.lifetime("env"));
        let task = item.kind == spec::Kind::Fiber;
        let family = if task { "Receiving" } else { "Buffered" };
        let open = format_ident!("{}{family}Open", item.prepared);
        let finished = format_ident!("{}{family}Finished", item.prepared);
        let codec = if task {
            quote!(<#schema as #core::route::Own>::Codec<'d>)
        } else {
            quote!(<<#schema as #core::route::Schema>::Body as #core::body::Policy>::Codec<'d>)
        };
        let method = if task { quote!(push) } else { quote!(append) };
        let received = if task {
            quote!(Some(#root.received(#input, #h3::manifold::server::InputWork::PollRequired)))
        } else {
            quote!(Some(#root.received(#input, #h3::manifold::server::InputWork::NeedInput)))
        };
        let terminal = if task {
            let closed = super::body::close(
                paths,
                context.plan.spec,
                protocol,
                item,
                false,
                &TokenStream::new(),
                &received,
                &quote! {
                    let #code = #h3::manifold::server::body_error_code(&#error);
                    #root.push_failed(#input, #ledger, #native, #error, #code);
                    None
                },
            );
            quote! {
                match #boundary {
                    #core::manifold::stream::Boundary::More => #received,
                    #core::manifold::stream::Boundary::End => { #closed }
                }
            }
        } else {
            received
        };
        arms.extend(quote! {
            #incoming::#open { body: #body, .. } => {
                let #body = ::core::ptr::NonNull::from(#body);
                let #error = {
                    let mut #evidence = #native.evidence(&#root);
                    #core::body::Receiving::<'d, #codec>::#method(
                        &mut unsafe { #input.reborrow().project(#body) },
                        #ledger, &mut #evidence, #source, #request, #connection,
                    )
                };
                match #error {
                    Ok(()) => { #terminal }
                    Err(#core::body::flow::PushError::Body(#error)) => {
                        let #code = #h3::manifold::server::body_error_code(&#error);
                        #root.push_failed(#input, #ledger, #native, #error, #code);
                        None
                    }
                    Err(#core::body::flow::PushError::Codec(#error)) => {
                        let #code = #h3::manifold::server::reject_error_code(
                            <#codec as #core::body::Codec<'d>>::reject_push(#error.error()),
                        );
                        #root.push_failed(#input, #ledger, #native, #error, #code);
                        None
                    }
                }
            }
            #incoming::#finished { .. } => {
                ::core::mem::drop(#source);
                let #error = #core::body::Error::InputFinished;
                let #code = #h3::manifold::server::body_error_code(&#error);
                #root.push_failed(#input, #ledger, #native, #error, #code);
                None
            }
        });
    }
    let body = if arms.is_empty() {
        quote!(match *unsafe { #input.as_mut_ptr().as_ref() } {})
    } else {
        quote! {
            let mut #pointer = #input.as_mut_ptr();
            match unsafe { #pointer.as_mut() } { #arms }
        }
    };
    quote! {
        fn push_incoming<
            #loan, #scope, #origin, #observer, #deadline, #buffer,
            const #reconcile: bool,
        >(
            #root: #h3::manifold::server::Input<#loan, 'd, Self, #observer::Retention, #origin, #id>,
            mut #input: #core::body::credit::Loan<
                #core::o3::mem::slot::Occupied<#loan, Self::Incoming>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            mut #native: #h3::manifold::server::Head<
                '_, #scope, 'd, Self::Plan, #observer, #deadline, #buffer, #id, #reconcile,
            >,
            #source: #core::o3::buffer::segments::Source<'d>,
            #boundary: #core::manifold::stream::Boundary,
            #request: #core::body::credit::Limits,
            #connection: #core::body::credit::Limits,
        ) -> Option<#h3::manifold::server::InputWork>
        where
            Self: #loan,
            #origin: #core::body::credit::Origin,
            #observer: #core::life::Mode<
                    #h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #id>,
                    #h3::quic::wire::stream::Id,
                > + #h3::manifold::server::failure::Sink<
                    #h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #id>,
                >,
            #observer::Retention: #h3::quic::stream::release::Mode,
            #deadline: #h3::manifold::server::deadline::state::State<'d>,
            #buffer: #h3::quic::stream::Recv,
        { #body }
    }
}

fn h3_sync(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
    h3: &Path,
    terminal: &TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let raw = super::body::Protocol::H3.raw(context.plan.spec);
    let app = context.plan.spec.state.ty();
    let route = &item.entry.route;
    let schema = item.entry.schema(paths, app, &names.lifetime("env"));
    let policy = quote!(<#schema as #core::route::Schema>::Body);
    let codec = quote!(<#policy as #core::body::Policy>::Codec<'d>);
    let head_type = quote!(
        <<#schema as #core::route::Schema>::Head as #core::request::raw::Projection<#schema>>
            ::Data<#http::field::metadata::section::storage::Bytes>
    );
    let terminal_type = super::body::buffered_type(paths, &codec, true);
    let [
        input,
        root,
        vacant,
        selected,
        layout,
        head,
        body,
        value,
        evidence,
        ledger,
        native,
        initial,
        response,
        error,
        code,
        this,
    ] = names.locals([
        "__input",
        "__root",
        "__vacant",
        "__selected",
        "__layout",
        "__head",
        "__body",
        "__value",
        "__evidence",
        "__ledger",
        "__native",
        "__initial",
        "__response",
        "__error",
        "__code",
        "this",
    ]);
    quote! {
        let mut #vacant = #input.into_uninit();
        let mut #selected = #vacant.reborrow();
        let #layout = #selected.as_mut_ptr().cast::<#raw::Buffered<
            #head_type, #terminal_type,
        >>().as_ptr();
        let (#head, #body) = unsafe {
            let #body = ::core::ptr::NonNull::from(&mut (*#layout).body);
            (::core::ptr::read(::core::ptr::addr_of!((*#layout).head)),
                #body)
        };
        let #value = {
            let mut #evidence = #native.evidence(&#root);
            #core::body::Body::admit(
                unsafe { #selected.project(#body).into_slot() }, #ledger, &mut #evidence,
            )
        };
        let mut #initial = #h3::manifold::encoder::Initial::new(
            #core::manifold::task::response::State::Complete(#core::life::Outcome::Completed),
        );
        let #response = match #native.response_ready(&#root) {
            Err(#code) => {
                #native.close(#code);
                ::core::mem::drop(#head);
                ::core::mem::drop(#value);
                Err(Ok(#code))
            }
            Ok(()) => match #value.complete() {
                Ok(#value) => #native.encoder(&#root, &mut #initial)
                    .dispatch::<#route, #app>(#head, #value, #this),
                Err(#error) => {
                    let (#value, #error) = #error.into_parts();
                    let #code = #h3::manifold::server::reject_error_code(
                        <#codec as #core::body::Buffered<'d>>::reject_buffered(&#error),
                    );
                    ::core::mem::drop(#head);
                    ::core::mem::drop(#value);
                    Err(Ok(#code))
                }
            },
        };
        #terminal
    }
}

pub(super) fn h3_poll(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h3: &Path,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let protocol = super::body::Protocol::H3;
    let incoming = protocol.name(context.plan.spec);
    let [loan, scope] = names.lives(["__loan", "__native_scope"]);
    let [origin, observer, deadline, buffer, id, reconcile] = names.idents([
        "__Origin",
        "__Observer",
        "__Deadline",
        "__Buffer",
        "__H3_ID",
        "__Reconcile",
    ]);
    let [
        root,
        input,
        ledger,
        native,
        budget,
        parent,
        pointer,
        body,
        evidence,
        error,
        code,
        vacant,
        initial,
        response,
        this,
    ] = names.locals([
        "__root",
        "__input",
        "__ledger",
        "__native",
        "__budget",
        "__parent",
        "__pointer",
        "__body",
        "__evidence",
        "__error",
        "__code",
        "__vacant",
        "__initial",
        "__response",
        "this",
    ]);
    let [f_core, f_state] = ["core", "state"].map(crate::macros::tokens::local);
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        if let serve::Mode::Fiber {
            task: task_spec,
            fiber: fiber_spec,
        } = &item.mode
        {
            let schema =
                item.entry
                    .schema(paths, context.plan.spec.state.ty(), &names.lifetime("env"));
            let codec = quote!(<#schema as #core::route::Own>::Codec<'d>);
            let finished = format_ident!("{}ReceivingFinished", item.prepared);
            let open = format_ident!("{}ReceivingOpen", item.prepared);
            let native_body = Native {
                take: TokenStream::new(),
                pending: quote! {
                    ::core::mem::drop(#evidence);
                    return ::core::ops::ControlFlow::Continue(
                        #root.wait(#input, #h3::manifold::server::InputWork::PollRequired),
                    );
                },
                need_input: quote! {
                    ::core::mem::drop(#evidence);
                    return ::core::ops::ControlFlow::Continue(
                        #root.wait(#input, #h3::manifold::server::InputWork::NeedInput),
                    );
                },
                failed: quote! {
                    ::core::mem::drop(#evidence);
                    let #code = #h3::manifold::server::reject_error_code(
                        <#codec as #core::body::Codec<'d>>::reject(&#error),
                    );
                    #root.step_failed(#input, #ledger, #native, #error, #code);
                    return ::core::ops::ControlFlow::Break(());
                },
                ready: h3_admit(paths, context, item, task_spec, fiber_spec),
            };
            for (variant, phase) in [(open, Phase::Open), (finished, Phase::Finished)] {
                let execute = task(paths, context, protocol, item, phase, &native_body);
                arms.extend(quote! {
                    #incoming::#variant { body: #body, .. } => {
                        let mut #evidence = #native.evidence(&#root);
                        #execute
                    }
                });
            }
        } else if item.kind == spec::Kind::Sync {
            let open = format_ident!("{}BufferedOpen", item.prepared);
            let finished = format_ident!("{}BufferedFinished", item.prepared);
            let done = h3_sync(
                paths,
                context,
                item,
                h3,
                &quote! {
                    #root.response(#vacant, #initial, #response, #native);
                    ::core::ops::ControlFlow::Break(())
                },
            );
            arms.extend(quote! {
                #incoming::#open { .. } => ::core::ops::ControlFlow::Continue(
                    #root.wait(#input, #h3::manifold::server::InputWork::NeedInput),
                ),
                #incoming::#finished { .. } => {
                    let #this = self.as_ref().get_ref().#f_core.#f_state;
                    #done
                }
            });
        }
    }
    let execute = if arms.is_empty() {
        quote!(match *unsafe { #input.as_mut_ptr().as_ref() } {})
    } else {
        quote! {
            let mut #pointer = #input.as_mut_ptr();
            match unsafe { #pointer.as_mut() } { #arms }
        }
    };
    let mutable = (!context.exec.fibers().is_empty()).then(|| quote!(mut));
    quote! {
        fn poll_incoming<
            #loan, #scope, #origin, #observer, #deadline, #buffer,
            const #reconcile: bool,
        >(
            #mutable self: ::core::pin::Pin<&mut Self>,
            #root: #h3::manifold::server::Input<#loan, 'd, Self, #observer::Retention, #origin, #id>,
            mut #input: #core::body::credit::Loan<
                #core::o3::mem::slot::Occupied<#loan, Self::Incoming>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            mut #native: #h3::manifold::server::Head<
                '_, #scope, 'd, Self::Plan, #observer, #deadline, #buffer, #id, #reconcile,
            >,
            #budget: ::core::num::NonZero<usize>,
            #parent: #fiber::dope::core::driver::schedule::ready::Target<'d>,
        ) -> ::core::ops::ControlFlow<(), Option<#h3::manifold::server::RequestId>>
        where
            Self: #loan,
            #origin: #core::body::credit::Origin,
            #observer: #core::life::Mode<
                    #h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #id>,
                    #h3::quic::wire::stream::Id,
                > + #h3::manifold::server::failure::Sink<
                    #h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #id>,
                >,
            #observer::Retention: #h3::quic::stream::release::Mode,
            #deadline: #h3::manifold::server::deadline::state::State<'d>,
            #buffer: #h3::quic::stream::Recv,
        { #execute }
    }
}

fn h3_admit(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
    spec: &serve::TaskSpec<'_>,
    fiber: &serve::Fiber<'_>,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let task = serve::Task::new(item, spec);
    let [
        this,
        root,
        vacant,
        request,
        evidence,
        target,
        owner,
        native,
        insert,
        future,
        id,
        token,
        error,
    ] = names.locals([
        "this",
        "__root",
        "__vacant",
        "__request",
        "__evidence",
        "__target",
        "__owner",
        "__native",
        "__insert",
        "__future",
        "__sark_id",
        "__task",
        "__error",
    ]);
    let [core, state, timer, makers, quotas] =
        ["core", "state", "timer", "task_producers", "quotas"].map(crate::macros::tokens::local);
    let ns = &paths.fiber;
    let flat = serve::flat::name(context.plan.spec, true);
    let phase = task.phase("Future");
    let maker = syn::Index::from(fiber.slot);
    let debit = fiber.quota.map(|index| quote!(#this.#quotas[#index] -= 1;));
    let admission = task.scheduled_admission(
        paths,
        names,
        fiber,
        quote!(::core::mem::drop(#request);),
        quote! {
            #root.rejected(#vacant, #error, #native);
            return ::core::ops::ControlFlow::Break(());
        },
    );
    quote! {
        ::core::mem::drop(#evidence);
        let #target = #root.target(#native.connection());
        let #owner = #ns::dope::core::driver::schedule::ready::task::owner::Owner::from(
            #native.connection(),
        );
        let #token = {
            let mut #this = self.as_mut().project().#core.project();
            #admission
            let #future = (#this.#makers.#maker)((#request.into(), *#this.#state, *#this.#timer));
            let #token = #insert.insert((#flat::#phase { future: #future, id: #id }, #target));
            #debit
            #token
        };
        #root.active(#vacant, #token, #native);
        ::core::ops::ControlFlow::Break(())
    }
}

pub(super) fn h3_finish(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h3: &Path,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let protocol = super::body::Protocol::H3;
    let incoming = protocol.name(context.plan.spec);
    let [loan, scope] = names.lives(["__loan", "__native_scope"]);
    let [origin, observer, deadline, buffer, id, reconcile] = names.idents([
        "__Origin",
        "__Observer",
        "__Deadline",
        "__Buffer",
        "__H3_ID",
        "__Reconcile",
    ]);
    let [
        root,
        input,
        ledger,
        native,
        pointer,
        vacant,
        initial,
        response,
        error,
        this,
    ] = names.locals([
        "__root",
        "__input",
        "__ledger",
        "__native",
        "__pointer",
        "__vacant",
        "__initial",
        "__response",
        "__error",
        "this",
    ]);
    let [f_core, f_state] = ["core", "state"].map(crate::macros::tokens::local);
    let mut arms = TokenStream::new();
    for item in context
        .plan
        .entries
        .iter()
        .filter(|item| matches!(item.kind, spec::Kind::Sync | spec::Kind::Fiber))
    {
        let family = if item.kind == spec::Kind::Fiber {
            "Receiving"
        } else {
            "Buffered"
        };
        let open = format_ident!("{}{family}Open", item.prepared);
        let finished = format_ident!("{}{family}Finished", item.prepared);
        let completed = if item.kind == spec::Kind::Fiber {
            quote! { let _ = #root.wait(#input, #h3::manifold::server::InputWork::PollRequired); }
        } else {
            let done = h3_sync(
                paths,
                context,
                item,
                h3,
                &quote! {
                    #root.response(#vacant, #initial, #response, #native);
                },
            );
            quote!(let #this = self.#f_core.#f_state; #done)
        };
        let close = super::body::close(
            paths,
            context.plan.spec,
            protocol,
            item,
            false,
            &TokenStream::new(),
            &completed,
            &quote!(#root.finish_failed(#input, #ledger, #native, #error);),
        );
        arms.extend(quote! {
            #incoming::#open { .. } => { #close }
            #incoming::#finished { .. } => {
                #root.finish_failed(#input, #ledger, #native, #core::body::Error::InputFinished);
            }
        });
    }
    let execute = if arms.is_empty() {
        quote!(match *unsafe { #input.as_mut_ptr().as_ref() } {})
    } else {
        quote! {
            let mut #pointer = #input.as_mut_ptr();
            match unsafe { #pointer.as_mut() } { #arms }
        }
    };
    quote! {
        fn finish_incoming<
            #loan, #scope, #origin, #observer, #deadline, #buffer,
            const #reconcile: bool,
        >(
            &self,
            #root: #h3::manifold::server::Input<#loan, 'd, Self, #observer::Retention, #origin, #id>,
            mut #input: #core::body::credit::Loan<
                #core::o3::mem::slot::Occupied<#loan, Self::Incoming>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            mut #native: #h3::manifold::server::Head<
                '_, #scope, 'd, Self::Plan, #observer, #deadline, #buffer, #id, #reconcile,
            >,
        )
        where
            Self: #loan,
            #origin: #core::body::credit::Origin,
            #observer: #core::life::Mode<
                    #h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #id>,
                    #h3::quic::wire::stream::Id,
                > + #h3::manifold::server::failure::Sink<
                    #h3::quic::conn::id::Handle<#h3::quic::conn::id::Driver<'d>, #id>,
                >,
            #observer::Retention: #h3::quic::stream::release::Mode,
            #deadline: #h3::manifold::server::deadline::state::State<'d>,
            #buffer: #h3::quic::stream::Recv,
        { #execute }
    }
}
