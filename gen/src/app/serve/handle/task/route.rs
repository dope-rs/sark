use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{
        route,
        serve::{
            self, flat,
            handle::{
                self, head,
                task::body::{self, Body, Phase, Stage},
            },
        },
        spec,
    },
    macros::tokens,
    runtime::paths::{Path, Paths},
};

pub(super) fn h3_begin(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    parser: &head::Head,
    h3: &Path,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let [loan, scope] = names.lives(["__loan", "__scope"]);
    let [origin, observer, deadline, buffer, identity] = names.idents([
        "__Origin",
        "__Observer",
        "__Deadline",
        "__Buffer",
        "__H3_ID",
    ]);
    let [
        root,
        input,
        ledger,
        segments,
        native,
        head,
        boundary,
        limit,
        this,
        code,
    ] = names.locals([
        "__root",
        "__input",
        "__ledger",
        "__segments",
        "__native",
        "__head",
        "__boundary",
        "__limit",
        "this",
        "__head_status",
    ]);
    let [f_core, f_state] = ["core", "state"].map(tokens::local);
    let entries: Vec<_> = context
        .plan
        .entries
        .iter()
        .map(|item| h3_entry(paths, context, h3, item))
        .collect();
    let reject = quote! {
        if ::core::matches!(#boundary, #core::manifold::stream::Boundary::End) {
            #native.input_end(&#root);
        }
        #root.vacant(#input.into_vacant()).status(#code, #native);
    };
    let select = parser.parse(
        paths,
        spec,
        &context.plan.entries,
        true,
        Some((&entries, &reject)),
    );
    let state = context
        .plan
        .entries
        .iter()
        .any(|item| {
            !item.entry.guards.is_empty()
                || matches!(
                    item.mode,
                    serve::Mode::Sync | serve::Mode::Stream { .. } | serve::Mode::Duplex { .. }
                )
        })
        .then(|| quote!(let #this = self.#f_core.#f_state;));
    quote! {
        fn h3_begin<#loan, #scope, #origin, #observer, #deadline, #buffer>(
            &self,
            #head: #http::field::metadata::section::state::RetainedHead<
                <Self::Plan as #http::field::metadata::section::Policy>::Block,
                #http::field::metadata::section::state::Selected<Self::Plan>,
                #http::field::metadata::block::Plan,
            >,
            #root: #h3::manifold::server::raw::Input<
                #loan, 'd, Self, #observer::Retention, #origin, #identity,
            >,
            #input: #core::body::credit::raw::Loan<
                &#loan mut ::core::mem::MaybeUninit<Self::Incoming>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #segments: &#core::o3::buffer::segments::raw::Header<
                #core::o3::buffer::storage::NonEmpty<
                    #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                >,
            >,
            #native: &mut #h3::manifold::server::task::ingress::head::Head<
                '_, #scope, 'd, Self, #observer, #deadline, #buffer, #identity,
            >,
            #limit: usize,
            #boundary: #core::manifold::stream::Boundary,
        )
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
            #state
            #select
        }
    }
}

fn h3_entry(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h3: &Path,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let state = spec.state.ty();
    let route = &item.entry.route;
    let schema = item.entry.schema(paths, state, &names.lifetime("env"));
    let method = item.entry.method.http_token(paths);
    let [
        root,
        input,
        ledger,
        segments,
        native,
        head,
        length,
        boundary,
        limit,
        this,
        start,
        outcome,
        initial,
        response,
        code,
    ] = names.locals([
        "__root",
        "__input",
        "__ledger",
        "__segments",
        "__native",
        "__head",
        "__content_length",
        "__boundary",
        "__limit",
        "this",
        "__start",
        "__outcome",
        "__initial",
        "__response",
        "__code",
    ]);
    let admitted = if matches!(item.mode, serve::Mode::Duplex { .. }) {
        quote! {
            if let ::core::result::Result::Err(#code) = #native.admitted(&#root, #boundary) {
                drop(#head);
                let mut #root = #root.vacant(#input.into_vacant());
                #root.reserve();
                return #native.close(#code);
            }
        }
    } else {
        let buffer = if item.kind == spec::Kind::Fiber {
            quote!(<<#schema as #core::route::Own<
                'd, (), ::core::convert::Infallible,
            >>::Codec as #core::body::flow::raw::Codec<'d>>::Buffer)
        } else {
            quote!(<#schema as #core::route::Schema>::Body)
        };
        quote! {
            let #start = match #core::body::admit::Plan::new(
                <#buffer as #core::body::flow::raw::Buffer<'d>>::INTAKE.retention(),
                <#route>::MAX_BODY,
                #core::body::admit::Length::from_option(#length),
            ).try_start(#limit, #boundary) {
                ::core::result::Result::Ok(#start) => #start,
                ::core::result::Result::Err(#outcome) => {
                    if #boundary == #core::manifold::stream::Boundary::End {
                        #native.input_end(&#root);
                    }
                    drop(#head);
                    let mut #root = #root.vacant(#input.into_vacant());
                    #root.reserve();
                    return #root.reject_input(#h3::frame::ErrorCode::from(&#outcome), #native);
                }
            };
            if let ::core::result::Result::Err(#code) = #native.admitted(&#root, #boundary) {
                drop(#head);
                let mut #root = #root.vacant(#input.into_vacant());
                #root.reserve();
                return #native.close(#code);
            }
        }
    };
    let guarded = if let Some(guard) = handle::guard_type(&item.entry.guards) {
        quote! {
            let mut #initial = ::core::mem::MaybeUninit::uninit();
            let #head = match #native.encoder(
                #root.id(),
                #root.method(),
                #http::o3::mem::slot::raw::Vacant::new(&mut #initial),
                #core::manifold::task::response::State::Complete(#core::life::Outcome::Rejected),
            ).admit::<#schema, #guard, #state>(#head, &#method, #this)
            {
                ::core::ops::ControlFlow::Continue(#head) =>
                    <<#schema as #core::route::Schema>::Head
                        as #core::request::Read<#schema>>::project(#head),
                ::core::ops::ControlFlow::Break(::core::result::Result::Ok(#response)) => {
                    return #root.vacant(#input.into_vacant()).guarded(#response, #native);
                }
                ::core::ops::ControlFlow::Break(::core::result::Result::Err(#response)) => {
                    let #code = #root.id();
                    let mut #root = #root.vacant(#input.into_vacant());
                    #root.reserve();
                    let #code = #native.error(#code, #response);
                    return #root.reject_input(#code, #native);
                }
            };
        }
    } else {
        TokenStream::new()
    };
    let init = match &item.mode {
        serve::Mode::Duplex { family } if !item.entry.mode.is_upgrade() => {
            let family = family.index();
            quote! {
                #root.open_duplex::<#route, #state, #schema, _, _, _, #family>(
                    #input, #head, #length, #boundary, #this, #native, #segments,
                )
            }
        }
        serve::Mode::Duplex { .. } => quote! {
            drop(#head);
            #root.vacant(#input.into_vacant()).status(
                #http::payload::response::status::Code::INTERNAL_SERVER_ERROR,
                #native,
            )
        },
        _ if item.kind == spec::Kind::Fiber => {
            let raw = Body::raw(spec);
            let open = body::tag(&Stage::Receiving(Phase::Open).name(item));
            let finished = body::tag(&Stage::Receiving(Phase::Finished).name(item));
            let [f_core, f_ids] = ["core", "ids"].map(tokens::local);
            let [vacant, id, fields, owner, error, built, result] = names.locals([
                "__vacant",
                "__id",
                "__fields",
                "__owner",
                "__error",
                "__initialized",
                "__result",
            ]);
            let layout = Stage::Receiving(Phase::Open)
                .product(paths, spec, item)
                .layout;
            let own = quote!(<#schema as #core::route::Own<'d, (), ::core::convert::Infallible>>);
            quote! {
                const { <Self::Incoming>::__LAYOUT };
                let mut #vacant = #input.into_vacant();
                let #id = match self.#f_core.#f_ids.try_next() {
                    ::core::result::Result::Ok(#id) => #id,
                    ::core::result::Result::Err(_) => {
                        drop(#head);
                        let mut #root = #root.vacant(#vacant);
                        #root.reserve();
                        return #root.reject_input(#h3::frame::ErrorCode::ExcessiveLoad, #native);
                    }
                };
                let #fields = match #own::fields(
                    <<#schema as #core::route::Schema>::Head
                        as #core::request::Projection<#schema>>::retain(#head), #id,
                ) {
                    ::core::result::Result::Ok(#fields) => #fields,
                    ::core::result::Result::Err(#error) => {
                        return #root.vacant(#vacant).status(#own::reject(#error).status(), #native);
                    }
                };
                let #built = {
                    let #result = unsafe { <#layout>::initialize(
                        &mut #vacant, #fields, #id, #start, [#raw::#open, #raw::#finished],
                    ) };
                    match #result {
                        ::core::result::Result::Ok(::core::ops::ControlFlow::Continue(#owner)) => {
                            drop(#owner.into_uninit());
                            ::core::result::Result::Ok(())
                        }
                        ::core::result::Result::Ok(::core::ops::ControlFlow::Break(#owner)) => {
                            drop(#owner.into_uninit());
                            ::core::result::Result::Ok(())
                        }
                        ::core::result::Result::Err(#error) => ::core::result::Result::Err(#error),
                    }
                };
                if let ::core::result::Result::Err(#error) = #built {
                    return #root.vacant(#vacant).status(#error.status(), #native);
                }
                let #input = unsafe { #vacant.assume_init() };
                let _ = #root.wait::<true>(
                    #input, #h3::manifold::server::task::ingress::head::InputWork::PollRequired,
                );
            }
        }
        _ => {
            let raw = Body::raw(spec);
            let open = body::tag(&Stage::Buffered(Phase::Open).name(item));
            let stream = item.kind == spec::Kind::Stream;
            let ready = if item.kind == spec::Kind::Stream {
                body::tag(&Stage::Ready.name(item))
            } else {
                open.clone()
            };
            quote! {
                const { <Self::Incoming>::__LAYOUT };
                unsafe {
                    #root.open_buffer::<#stream, #route, #state, #schema, _, _, _, _>(
                        #input, #start, #head, [#raw::#open, #raw::#ready],
                        #this, #ledger, #native,
                    )
                }
            }
        }
    };
    quote! { #admitted #guarded #init }
}

pub(super) fn h3_push(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h3: &Path,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let inline = quote!(());
    let incoming = Body::name(spec);
    let state = spec.state.ty();
    let [f_core, f_state] = ["core", "state"].map(tokens::local);
    let this = names.local("this");
    let [loan, scope] = names.lives(["__loan", "__scope"]);
    let [origin, observer, deadline, buffer, id] = names.idents([
        "__Origin",
        "__Observer",
        "__Deadline",
        "__Buffer",
        "__H3_ID",
    ]);
    let [
        root,
        input,
        ledger,
        native,
        source,
        bytes,
        boundary,
        request,
        conn,
    ] = names.locals([
        "__root",
        "__input",
        "__ledger",
        "__native",
        "__source",
        "__bytes",
        "__boundary",
        "__request",
        "__connection",
    ]);
    let [body, pointer, error, code] = names.locals(["__body", "__pointer", "__error", "__code"]);
    let mut arms = TokenStream::new();
    let mut ended = Vec::new();
    for item in context.plan.entries.iter().filter(|item| {
        matches!(
            item.kind,
            spec::Kind::Sync | spec::Kind::Stream | spec::Kind::Fiber
        )
    }) {
        let schema = item
            .entry
            .schema(paths, spec.state.ty(), &names.lifetime("env"));
        let task = item.kind == spec::Kind::Fiber;
        let route = &item.entry.route;
        let stage = if task {
            Stage::Receiving(Phase::Open)
        } else {
            Stage::Buffered(Phase::Open)
        };
        let open = stage.name(item);
        let finished = if task {
            Stage::Receiving(Phase::Finished)
        } else {
            Stage::Ready
        }
        .name(item);
        let codec = if task {
            quote!(<#schema as #core::route::Own<'d, #inline, ::core::convert::Infallible>>::Codec)
        } else {
            quote!(<#schema as #core::route::Schema>::Body)
        };
        let invoke = if task {
            let raw = Body::raw(spec);
            let end_tag = body::tag(&finished);
            quote! {
                const { <Self::Incoming>::__LAYOUT };
                unsafe {
                    #root.push_task::<
                        #codec, _,
                        <#schema as #core::route::Own<'d, #inline, ::core::convert::Infallible>>::Fields,
                        _, _, _,
                    >(
                        #input, #raw::#end_tag,
                        #ledger, #native, #source, #bytes, #boundary, #request, #conn,
                    )
                }
            }
        } else {
            let raw = Body::raw(spec);
            let stream = item.kind == spec::Kind::Stream;
            let tag = body::tag(if stream { &finished } else { &open });
            quote! {
                const { <Self::Incoming>::__LAYOUT };
                let #this = self.#f_core.#f_state;
                let #body = ::core::ptr::NonNull::from(#body);
                unsafe {
                    #root.push_buffer::<#stream, #route, #state, #schema, _, _, _, _>(
                        #input, #body, #raw::#tag, #this, #ledger, #native,
                        #source, #bytes, #boundary, #request, #conn,
                    )
                }
            }
        };
        if task || item.kind == spec::Kind::Stream {
            ended.push(quote!(#incoming::#finished { .. }));
        }
        let field = (!task).then(|| quote!(body: #body,));
        arms.extend(quote! {
            #incoming::#open { #field .. } => { #invoke }
        });
    }
    if !ended.is_empty() {
        arms.extend(quote! {
            #(#ended)|* => {
                drop(#source);
                let #error = #core::body::Error::InputFinished;
                let #code = #h3::frame::ErrorCode::from(&#error);
                #root.push_error(#input, #ledger, #native, #error, #code);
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
        fn push_input<
            #loan, #scope, #origin, #observer, #deadline, #buffer,
        >(
            &self,
            #root: #h3::manifold::server::raw::Input<#loan, 'd, Self, #observer::Retention, #origin, #id>,
            mut #input: #core::body::credit::raw::Loan<
                #core::o3::mem::slot::Occupied<#loan, Self::Incoming>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: &mut #h3::manifold::server::task::ingress::head::Head<
                '_, #scope, 'd, Self, #observer, #deadline, #buffer, #id,
            >,
            #source: Option<#core::o3::buffer::segments::raw::Data<'d, (), ::core::convert::Infallible>>,
            #bytes: usize,
            #boundary: #core::manifold::stream::Boundary,
            #request: #core::body::credit::Limits,
            #conn: #core::body::credit::Limits,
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
            #buffer: #h3::quic::stream::Retain<'d>,
        { #body }
    }
}

pub(super) fn h3_poll(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h3: &Path,
    queued: &syn::Ident,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let inline = quote!(());
    let incoming = Body::name(context.plan.spec);
    let [loan, scope] = names.lives(["__loan", "__scope"]);
    let [origin, observer, deadline, buffer, id] = names.idents([
        "__Origin",
        "__Observer",
        "__Deadline",
        "__Buffer",
        "__H3_ID",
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
        "this",
    ]);
    let [f_core, f_state, f_tasks, f_quotas, f_makers, f_timer] = [
        "core",
        "state",
        "tasks",
        "quotas",
        "task_producers",
        "timer",
    ]
    .map(tokens::local);
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        if let serve::Mode::Fiber { task, fiber: kind } = &item.mode {
            let schema =
                item.entry
                    .schema(paths, context.plan.spec.state.ty(), &names.lifetime("env"));
            let codec = quote!(<#schema as #core::route::Own<'d, #inline, ::core::convert::Infallible>>::Codec);
            let finished = Stage::Receiving(Phase::Finished).name(item);
            let layout = Stage::Receiving(Phase::Finished)
                .product(paths, context.plan.spec, item)
                .layout;
            let open = Stage::Receiving(Phase::Open).name(item);
            let task = serve::Task::new(item, task);
            let case = flat::case(queued, &task.phase("Future"));
            let maker = syn::Index::from(kind.slot);
            let (count, quota) = flat::quota(kind.quota, quote!(#this.#f_quotas));
            arms.extend(quote! {
                #incoming::#open { body: #body, .. } => {
                    let #body = ::core::ptr::NonNull::from(#body);
                    unsafe {
                        #root.poll_open::<#codec, _, _, _>(
                            #input, #body, #ledger, #native, #budget,
                        )
                    }
                }
                #incoming::#finished { .. } => {
                    const { <Self::Incoming>::__LAYOUT };
                    let #this = self.as_mut().project().#f_core.project();
                    unsafe {
                        #root.poll_task::<
                            #schema, _, _, _, _, _, _, _, _, _, #count,
                        >(
                            #input, #pointer.cast::<#layout>(), #ledger, #native, #budget,
                            #parent, #this.#f_tasks, #quota, #case::Value, &#this.#f_makers.#maker,
                            #this.#f_state, #this.#f_timer,
                        )
                    }
                }
            });
        } else if matches!(item.kind, spec::Kind::Sync | spec::Kind::Stream) {
            let open = Stage::Buffered(Phase::Open).name(item);
            arms.extend(quote! {
                #incoming::#open { .. } => ::core::ops::ControlFlow::Continue(
                    #root.wait::<true>(#input, #h3::manifold::server::task::ingress::head::InputWork::NeedInput),
                ),
            });
            if let serve::Mode::Stream { task } = &item.mode {
                let spec = context.plan.spec;
                let state = spec.state.ty();
                let route = &item.entry.route;
                let schema = item.entry.schema(paths, state, &names.lifetime("env"));
                let ready = Stage::Ready.name(item);
                let layout = Stage::Ready.product(paths, spec, item).layout;
                let task = serve::Task::new(item, task);
                let head = names.local("__head");
                let app = names.local("__app");
                let invoke = if item.entry.method == route::Method::Head {
                    quote! {
                        let #app = self.as_ref().get_ref().#f_core.#f_state;
                        let (#head, #body) = #core::decode::incoming::raw::Buffered::take(#input);
                        unsafe { #root.respond::<false, #route, #state, #schema, _, _, _>(
                            #body, #head, #app, #ledger, #native,
                        ); }
                        ::core::ops::ControlFlow::Break(())
                    }
                } else {
                    let case = flat::case(queued, &task.phase("Body"));
                    let (count, quota) =
                        flat::quota(context.exec.queued_quota(task), quote!(#this.#f_quotas));
                    quote! {
                        let #this = self.as_mut().project().#f_core.project();
                        let #app = *#this.#f_state;
                        unsafe { #root.stream::<#route, #state, #schema, _, _, _, _, _, #count>(
                            #input, #app, #this.#f_tasks.scope(), #quota,
                            #parent.into(), #case::Value, #ledger, #native,
                        ) }
                    }
                };
                arms.extend(quote! {
                    #incoming::#ready { .. } => {
                        const { <Self::Incoming>::__LAYOUT };
                        let #input = unsafe { #input.project(#pointer.cast::<#layout>()) };
                        #invoke
                    }
                });
            }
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
    let mutable = (!context.exec.fibers().is_empty()
        || context.plan.entries.iter().any(|item| {
            item.kind == spec::Kind::Stream && item.entry.method != route::Method::Head
        }))
    .then(|| quote!(mut));
    quote! {
        fn poll_input<
            #loan, #scope, #origin, #observer, #deadline, #buffer,
        >(
            #mutable self: ::core::pin::Pin<&mut Self>,
            #root: #h3::manifold::server::raw::Input<#loan, 'd, Self, #observer::Retention, #origin, #id>,
            mut #input: #core::body::credit::raw::Loan<
                #core::o3::mem::slot::Occupied<#loan, Self::Incoming>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: &mut #h3::manifold::server::task::ingress::head::Head<
                '_, #scope, 'd, Self, #observer, #deadline, #buffer, #id,
            >,
            #budget: ::core::num::NonZero<usize>,
            #parent: #fiber::dope::core::driver::schedule::ready::Target<'d>,
        ) -> ::core::ops::ControlFlow<(), Option<#h3::manifold::requests::Id>>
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

pub(super) fn h3_finish(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h3: &Path,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let incoming = Body::name(context.plan.spec);
    let [loan, scope] = names.lives(["__loan", "__scope"]);
    let [origin, observer, deadline, buffer, id] = names.idents([
        "__Origin",
        "__Observer",
        "__Deadline",
        "__Buffer",
        "__H3_ID",
    ]);
    let [root, input, ledger, native, pointer, this, error] = names.locals([
        "__root",
        "__input",
        "__ledger",
        "__native",
        "__pointer",
        "this",
        "__error",
    ]);
    let [f_core, f_state] = ["core", "state"].map(tokens::local);
    let mut arms = TokenStream::new();
    for item in context.plan.entries.iter().filter(|item| {
        matches!(
            item.kind,
            spec::Kind::Sync | spec::Kind::Stream | spec::Kind::Fiber
        )
    }) {
        let spec = context.plan.spec;
        let state = spec.state.ty();
        let route = &item.entry.route;
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let task = item.kind == spec::Kind::Fiber;
        let stage = if task {
            Stage::Receiving(Phase::Open)
        } else {
            Stage::Buffered(Phase::Open)
        };
        let open = stage.name(item);
        let end = if task {
            Stage::Receiving(Phase::Finished)
        } else {
            Stage::Ready
        };
        let finished = end.name(item);
        let raw = Body::raw(spec);
        let stream = item.kind == spec::Kind::Stream;
        let tag = body::tag(if item.kind == spec::Kind::Sync {
            &open
        } else {
            &finished
        });
        let complete = if task {
            let layout = stage.product(paths, spec, item).layout;
            quote! {
                const { <Self::Incoming>::__LAYOUT };
                let mut #input = #input.into_uninit();
                match unsafe { <#layout>::close(&mut #input, #raw::#tag) } {
                    ::core::result::Result::Ok(()) => {
                        let #input = unsafe { #input.assume_init() };
                        let _ = #root.wait::<true>(
                            #input,
                            #h3::manifold::server::task::ingress::head::InputWork::PollRequired,
                        );
                    }
                    ::core::result::Result::Err(#error) => {
                        #root.end_error(unsafe { #input.assume_init() }, #ledger, #native, #error);
                    }
                }
            }
        } else {
            quote! {
                const { <Self::Incoming>::__LAYOUT };
                let #this = self.#f_core.#f_state;
                unsafe {
                    #root.finish_body::<#stream, #route, #state, #schema, _, _, _, _>(
                        #input, #raw::#tag, #this, #ledger, #native,
                    );
                }
            }
        };
        arms.extend(quote! {
            #incoming::#open { .. } => { #complete }
        });
        if item.kind != spec::Kind::Sync {
            arms.extend(quote! {
                #incoming::#finished { .. } => {
                    #root.end_error(#input, #ledger, #native, #core::body::Error::InputFinished);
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
    quote! {
        fn finish_input<
            #loan, #scope, #origin, #observer, #deadline, #buffer,
        >(
            &self,
            #root: #h3::manifold::server::raw::Input<#loan, 'd, Self, #observer::Retention, #origin, #id>,
            mut #input: #core::body::credit::raw::Loan<
                #core::o3::mem::slot::Occupied<#loan, Self::Incoming>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: &mut #h3::manifold::server::task::ingress::head::Head<
                '_, #scope, 'd, Self, #observer, #deadline, #buffer, #id,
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
