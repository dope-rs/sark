use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{
        serve::{self, handle},
        spec,
    },
    runtime::paths::{Path, Paths},
};

use super::body::{Phase, Stage};

pub(super) fn h3_begin(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    parser: &handle::head::Head,
    h3: &Path,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let [loan, scope] = names.lives(["__loan", "__native_scope"]);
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
        outcome,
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
        "__head_outcome",
    ]);
    let [f_core, f_state] = ["core", "state"].map(crate::macros::tokens::local);
    let entries: Vec<_> = context
        .plan
        .entries
        .iter()
        .map(|item| h3_entry(paths, context, h3, item))
        .collect();
    let reject = quote! {
        if ::core::matches!(#boundary, #core::manifold::stream::Boundary::End) {
            #native.input_finished(&#root);
        }
        match #root.status(#input.into_vacant(), #code, &mut #native) {
            #h3::manifold::server::Outcome::Close(#code) => {
                #native.close(#code);
                #h3::manifold::server::Outcome::Done
            }
            #outcome => #outcome,
        }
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
                || matches!(item.mode, serve::Mode::Sync | serve::Mode::Duplex { .. })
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
            #root: #h3::manifold::server::Input<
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
            mut #native: #h3::manifold::server::Head<
                '_, #scope, 'd, Self::Plan, #observer, #deadline, #buffer, #identity,
            >,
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
                #root.reserve(#input.into_vacant());
                return #h3::manifold::server::Outcome::Close(#code);
            }
        }
    } else {
        let buffer = if item.kind == spec::Kind::Fiber {
            quote!(<<#schema as #core::route::Own<
                'd, (), ::core::convert::Infallible,
            >>::Codec as #core::body::Codec<'d>>::Buffer)
        } else {
            quote!(<#schema as #core::route::Schema>::Body)
        };
        quote! {
            let #start = match #native.start::<#buffer, Self, _>(
                &#root, <#route>::MAX_BODY, #length, #limit, #boundary,
            ) {
                ::core::result::Result::Ok(#start) => #start,
                ::core::result::Result::Err(#outcome) => {
                    drop(#head);
                    #root.reserve(#input.into_vacant());
                    return #outcome;
                }
            };
        }
    };
    let guarded = if let Some(guard) = handle::guard_type(&item.entry.guards) {
        quote! {
            let mut #initial = #h3::manifold::encoder::Initial::new(
                #core::manifold::task::response::State::Complete(
                    #core::life::Outcome::Rejected,
                ),
            );
            let #head = match #native.encoder(&#root, &mut #initial)
                .admit::<#schema, #guard, #state>(#head, &#method, #this)
            {
                ::core::ops::ControlFlow::Continue(#head) =>
                    <<#schema as #core::route::Schema>::Head
                        as #core::request::raw::Read<#schema>>::project(#head),
                ::core::ops::ControlFlow::Break(#response) => {
                    return #root.guarded_response(
                        #input.into_vacant(), #initial, #response, #native,
                    );
                }
            };
        }
    } else {
        TokenStream::new()
    };
    let initialize = match &item.mode {
        serve::Mode::Duplex { family } if !item.entry.upgrade => {
            let family = family.index();
            quote! {
                #root.initialize_duplex::<#route, #state, #schema, _, _, _, #family>(
                    #input, #head, #length, #boundary, #this, #native, #segments,
                )
            }
        }
        serve::Mode::Duplex { .. } => quote! {
            drop(#head);
            #root.status(
                #input.into_vacant(),
                #http::payload::response::status::Code::INTERNAL_SERVER_ERROR,
                &mut #native,
            )
        },
        serve::Mode::Stream { .. } => {
            let raw = super::body::Protocol::H3.raw(spec);
            let open = super::body::tag(&Stage::Buffered(Phase::Open).name(item));
            let ready = super::body::tag(&Stage::Ready.name(item));
            quote! {
                unsafe {
                    #root.initialize_stream::<#schema, _>(
                        #input, #start, #head, #raw::#open, #raw::#ready,
                    )
                }
            }
        }
        _ if item.kind == spec::Kind::Fiber => {
            let raw = super::body::Protocol::H3.raw(spec);
            let open = super::body::tag(&Stage::Receiving(Phase::Open).name(item));
            let finished = super::body::tag(&Stage::Receiving(Phase::Finished).name(item));
            let [f_core, f_ids] = ["core", "ids"].map(crate::macros::tokens::local);
            quote! {
                unsafe {
                    #root.initialize_task::<#schema, _, _, _, _>(
                        #input, #start, #head, &self.#f_core.#f_ids,
                        #raw::#open, #raw::#finished, #native,
                    )
                }
            }
        }
        _ => {
            let raw = super::body::Protocol::H3.raw(spec);
            let open = super::body::tag(&Stage::Buffered(Phase::Open).name(item));
            quote! {
                unsafe {
                    #root.initialize_buffered::<#route, #state, #schema, _, _, _, _>(
                        #input, #start, #head, #raw::#open, #this, #ledger, #native,
                    )
                }
            }
        }
    };
    quote! { #admitted #guarded #initialize }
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
    let inline = protocol.inline();
    let incoming = protocol.name(spec);
    let [loan, scope] = names.lives(["__loan", "__native_scope"]);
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
    let [body, pointer, open_body, finished_body, tag_pointer] = names.locals([
        "__body",
        "__pointer",
        "__open_receiving",
        "__finished_receiving",
        "__tag",
    ]);
    let mut arms = TokenStream::new();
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
            let placement = task_placement(paths, context, item);
            let raw = protocol.raw(spec);
            let finished_tag = super::body::tag(&finished);
            quote! {
                #placement
                unsafe {
                    #root.push_task::<#codec, _, _, _, _>(
                        #input, #open_body, #finished_body, #tag_pointer, #raw::#finished_tag,
                        #ledger, #native, #source, #boundary, #request, #connection,
                    )
                }
            }
        } else {
            quote! {
                let #body = ::core::ptr::NonNull::from(#body);
                unsafe {
                    #root.push_buffered::<#codec, _, _, _>(
                        #input, #body, #ledger, #native, #source, #request, #connection,
                    )
                }
            }
        };
        let finished_arm = (task || item.kind == spec::Kind::Stream).then(|| {
            quote! {
                #incoming::#finished { .. } =>
                    #root.push_finished(#input, #ledger, #native, #source),
            }
        });
        let body_field = (!task).then(|| quote!(body: #body,));
        arms.extend(quote! {
            #incoming::#open { #body_field .. } => { #invoke }
            #finished_arm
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
        >(
            #root: #h3::manifold::server::Input<#loan, 'd, Self, #observer::Retention, #origin, #id>,
            mut #input: #core::body::credit::raw::Loan<
                #core::o3::mem::slot::Occupied<#loan, Self::Incoming>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: #h3::manifold::server::Head<
                '_, #scope, 'd, Self::Plan, #observer, #deadline, #buffer, #id,
            >,
            #source: Option<#core::o3::buffer::segments::raw::Data<'d, (), ::core::convert::Infallible>>,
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

pub(super) fn task_placement(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let old = Stage::Receiving(Phase::Open)
        .product(paths, context.plan.spec, item)
        .layout;
    let new = Stage::Receiving(Phase::Finished)
        .product(paths, context.plan.spec, item)
        .layout;
    let [pointer, old_layout, new_layout, open, finished, tag] = names.locals([
        "__pointer",
        "__open_layout",
        "__finished_layout",
        "__open_receiving",
        "__finished_receiving",
        "__tag",
    ]);
    quote! {
        const { <Self::Incoming>::__LAYOUT };
        let #old_layout = #pointer.cast::<#old>().as_ptr();
        let #new_layout = #pointer.cast::<#new>().as_ptr();
        let #open = unsafe { ::core::ptr::NonNull::from(&mut (*#old_layout).body) };
        let #finished = unsafe { ::core::ptr::addr_of_mut!((*#new_layout).body).cast() };
        let #tag = unsafe { ::core::ptr::addr_of_mut!((*#old_layout).tag) };
    }
}

fn h3_finish_buffered(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let app = spec.state.ty();
    let route = &item.entry.route;
    let schema = item.entry.schema(paths, app, &names.lifetime("env"));
    let layout_type = Stage::Buffered(Phase::Open)
        .product(paths, spec, item)
        .layout;
    let [root, input, layout, this, ledger, native] = names.locals([
        "__root", "__input", "__layout", "this", "__ledger", "__native",
    ]);
    quote! {
        const { <Self::Incoming>::__LAYOUT };
        let #layout = #input.as_mut_ptr().cast::<#layout_type>().as_ptr();
        unsafe {
            #root.finish_buffered::<#route, #app, #schema, _, _, _>(
                #input,
                ::core::ptr::addr_of_mut!((*#layout).head),
                ::core::ptr::NonNull::from(&mut (*#layout).body),
                #this, #ledger, #native,
            )
        }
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
    let protocol = super::body::Protocol::H3;
    let inline = protocol.inline();
    let incoming = protocol.name(context.plan.spec);
    let [loan, scope] = names.lives(["__loan", "__native_scope"]);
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
        fields,
        request_id,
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
        "__fields",
        "__sark_id",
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
    .map(crate::macros::tokens::local);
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
            let codec = quote!(<#schema as #core::route::Own<'d, #inline, ::core::convert::Infallible>>::Codec);
            let finished = Stage::Receiving(Phase::Finished).name(item);
            let open = Stage::Receiving(Phase::Open).name(item);
            let slot = serve::Task::new(item, task_spec).slot();
            let maker = syn::Index::from(fiber_spec.slot);
            let (quota_count, quota) =
                crate::app::serve::flat::quota(fiber_spec.quota, quote!(#this.#f_quotas));
            arms.extend(quote! {
                #incoming::#open { body: #body, .. } => {
                    let #body = ::core::ptr::NonNull::from(#body);
                    unsafe {
                        #root.poll_open::<#codec, _, _, _>(
                            #input, #body, #ledger, #native, #budget,
                        )
                    }
                }
                #incoming::#finished { body: #body, fields: #fields, id: #request_id } => {
                    let #body = ::core::ptr::NonNull::from(#body);
                    let #fields = ::core::ptr::from_mut(#fields);
                    let #request_id = ::core::ptr::from_ref(#request_id);
                    let #this = self.as_mut().project().#f_core.project();
                    unsafe {
                        #root.poll_finished::<
                            #schema, _, _, _, _, _, _, #slot, #quota_count,
                        >(
                            #input, #body, #fields, #request_id, #ledger, #native, #budget,
                            #parent, #this.#f_tasks, #quota, &#this.#f_makers.#maker,
                            #this.#f_state, #this.#f_timer,
                        )
                    }
                }
            });
        } else if matches!(item.kind, spec::Kind::Sync | spec::Kind::Stream) {
            let open = Stage::Buffered(Phase::Open).name(item);
            arms.extend(quote! {
                #incoming::#open { .. } => ::core::ops::ControlFlow::Continue(
                    #root.wait(#input, #h3::manifold::server::InputWork::NeedInput),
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
                let storage = names.local("__stream_storage");
                let app = names.local("__stream_app");
                let invoke = if item.entry.method == crate::app::route::Method::Head {
                    let destination = crate::app::serve::flat::destination(spec);
                    let slot = task.slot();
                    quote! {
                        let #app = self.as_ref().get_ref().#f_core.#f_state;
                        let #storage = #destination::<(), #slot> { storage: () };
                        unsafe { #root.reply_stream::<#route, #state, #schema, _, _, _, _, _>(
                            #input, #app, #storage, #ledger, #native,
                        ) }
                    }
                } else {
                    let case = crate::app::serve::flat::case(queued, &task.phase("Body"));
                    let (count, quota) = crate::app::serve::flat::quota(
                        context.exec.queued_quota(task),
                        quote!(#this.#f_quotas),
                    );
                    quote! {
                        let #this = self.as_mut().project().#f_core.project();
                        let #app = *#this.#f_state;
                        let #storage = #h3::manifold::server::task::Streams {
                            scope: #this.#f_tasks.scope(), quota: #quota,
                            target: #root.target(#native.connection()),
                            parent: #parent.into(), tag: #case::Value,
                        };
                        unsafe { #root.respond_streaming::<#route, #state, #schema, _, _, _, _, _, #count>(
                            #input, #app, #storage, #ledger, #native,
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
            item.kind == spec::Kind::Stream && item.entry.method != crate::app::route::Method::Head
        }))
    .then(|| quote!(mut));
    quote! {
        fn poll_incoming<
            #loan, #scope, #origin, #observer, #deadline, #buffer,
        >(
            #mutable self: ::core::pin::Pin<&mut Self>,
            #root: #h3::manifold::server::Input<#loan, 'd, Self, #observer::Retention, #origin, #id>,
            mut #input: #core::body::credit::raw::Loan<
                #core::o3::mem::slot::Occupied<#loan, Self::Incoming>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: #h3::manifold::server::Head<
                '_, #scope, 'd, Self::Plan, #observer, #deadline, #buffer, #id,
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

pub(super) fn h3_finish(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h3: &Path,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let protocol = super::body::Protocol::H3;
    let inline = protocol.inline();
    let incoming = protocol.name(context.plan.spec);
    let [loan, scope] = names.lives(["__loan", "__native_scope"]);
    let [origin, observer, deadline, buffer, id] = names.idents([
        "__Origin",
        "__Observer",
        "__Deadline",
        "__Buffer",
        "__H3_ID",
    ]);
    let [root, input, ledger, native, pointer, this] = names.locals([
        "__root",
        "__input",
        "__ledger",
        "__native",
        "__pointer",
        "this",
    ]);
    let [f_core, f_state] = ["core", "state"].map(crate::macros::tokens::local);
    let mut arms = TokenStream::new();
    for item in context.plan.entries.iter().filter(|item| {
        matches!(
            item.kind,
            spec::Kind::Sync | spec::Kind::Stream | spec::Kind::Fiber
        )
    }) {
        if item.kind == spec::Kind::Sync {
            let open = Stage::Buffered(Phase::Open).name(item);
            let done = h3_finish_buffered(paths, context, item);
            arms.extend(quote! {
                #incoming::#open { .. } => {
                    let #this = self.#f_core.#f_state;
                    #done
                }
            });
        } else if item.kind == spec::Kind::Stream {
            let spec = context.plan.spec;
            let schema = item
                .entry
                .schema(paths, spec.state.ty(), &names.lifetime("env"));
            let open = Stage::Buffered(Phase::Open).name(item);
            let ready = Stage::Ready.name(item);
            let raw = protocol.raw(spec);
            let ready_tag = super::body::tag(&ready);
            let layout = Stage::Buffered(Phase::Open)
                .product(paths, spec, item)
                .layout;
            arms.extend(quote! {
                #incoming::#open { .. } => {
                    const { <Self::Incoming>::__LAYOUT };
                        let #input = unsafe { #input.project(#pointer.cast::<#layout>()) };
                    unsafe { #root.end_stream::<#schema, _, _, _, _>(
                        #input, #raw::#ready_tag, #ledger, #native,
                    ) }
                }
                #incoming::#ready { .. } => {
                    #root.finish_failed(#input, #ledger, #native, #core::body::Error::InputFinished);
                }
            });
        } else {
            let open = Stage::Receiving(Phase::Open).name(item);
            let finished = Stage::Receiving(Phase::Finished).name(item);
            let schema =
                item.entry
                    .schema(paths, context.plan.spec.state.ty(), &names.lifetime("env"));
            let codec = quote!(<#schema as #core::route::Own<'d, #inline, ::core::convert::Infallible>>::Codec);
            let placement = task_placement(paths, context, item);
            let raw = protocol.raw(context.plan.spec);
            let finished_tag = super::body::tag(&finished);
            let [open_body, finished_body, tag_pointer] =
                names.locals(["__open_receiving", "__finished_receiving", "__tag"]);
            arms.extend(quote! {
                #incoming::#open { .. } => {
                    #placement
                    unsafe {
                        #root.finish_task::<#codec, _, _, _, _>(
                            #input, #open_body, #finished_body, #tag_pointer, #raw::#finished_tag,
                            #ledger, #native,
                        );
                    }
                }
                #incoming::#finished { .. } => {
                    #root.finish_failed(#input, #ledger, #native, #core::body::Error::InputFinished);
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
        fn finish_incoming<
            #loan, #scope, #origin, #observer, #deadline, #buffer,
        >(
            &self,
            #root: #h3::manifold::server::Input<#loan, 'd, Self, #observer::Retention, #origin, #id>,
            mut #input: #core::body::credit::raw::Loan<
                #core::o3::mem::slot::Occupied<#loan, Self::Incoming>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: #h3::manifold::server::Head<
                '_, #scope, 'd, Self::Plan, #observer, #deadline, #buffer, #id,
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
