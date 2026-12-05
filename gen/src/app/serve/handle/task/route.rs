use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{
        route,
        serve::{
            self, flat,
            handle::{
                self,
                task::body::{self, Body, Phase, Stage},
            },
        },
        spec,
    },
    macros::tokens,
    runtime::paths::{Path, Paths},
};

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
        let invoke = if task {
            let raw = Body::raw(spec);
            let end_tag = body::tag(&finished);
            let own =
                quote!(<#schema as #core::route::Own<'d, #inline, ::core::convert::Infallible>>);
            quote! {
                const { <Self::Incoming>::__LAYOUT };
                unsafe {
                    #root.push_task::<#own::Codec, _, #own::Fields, _, _, _>(
                        #raw::#end_tag,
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
                let (#root, #input) = #root.into_parts();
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
                let (#root, #input) = #root.into_parts();
                #root.push_error(#input, #ledger, #native, #error, #code);
            }
        });
    }
    let body = if arms.is_empty() {
        quote!(match *unsafe { #root.as_mut_ptr().as_ref() } {})
    } else {
        quote! {
            let mut #pointer = #root.as_mut_ptr();
            match unsafe { #pointer.as_mut() } { #arms }
        }
    };
    quote! {
        fn push_input<
            #loan, #scope, #origin, #observer, #deadline, #buffer,
        >(
            &self,
            mut #root: #h3::manifold::server::raw::Receiver<#loan, 'd, Self, #observer::Retention, #origin, #id>,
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
                    #h3::dope_quic::conn::id::Handle<#h3::dope_quic::conn::id::Driver<'d>, #id>,
                    #h3::dope_quic::wire::stream::Id,
                > + #h3::manifold::server::failure::Sink<
                    #h3::dope_quic::conn::id::Handle<#h3::dope_quic::conn::id::Driver<'d>, #id>,
                >,
            #observer::Retention: #h3::dope_quic::stream::release::Mode,
            #deadline: #h3::manifold::server::deadline::State<'d>,
            #buffer: #h3::dope_quic::stream::Retain<'d>,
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
            let (count, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
            arms.extend(quote! {
                #incoming::#open { body: #body, .. } => {
                    let #body = ::core::ptr::NonNull::from(#body);
                    unsafe {
                        #root.poll_open::<#codec, _, _, _>(
                            #body, #ledger, #native, #budget,
                        )
                    }
                }
                #incoming::#finished { .. } => {
                    const { <Self::Incoming>::__LAYOUT };
                    let #this = self.as_mut().project().#f_core.project();
                    unsafe {
                        #root.poll_task::<#schema, _, _, _, _, _, _, _, _, _, #count>(
                            #pointer.cast::<#layout>(), #ledger, #native, #budget,
                            #parent, #this.#f_tasks, #quota, #case::Value, &#this.#f_makers.#maker,
                            #this.#f_state, #this.#f_timer,
                        )
                    }
                }
            });
        } else if matches!(item.kind, spec::Kind::Sync | spec::Kind::Stream) {
            let open = Stage::Buffered(Phase::Open).name(item);
            arms.extend(quote! {
                #incoming::#open { .. } => {
                    let (#root, #input) = #root.into_parts();
                    ::core::ops::ControlFlow::Continue(
                        #root.wait::<true>(#input, #h3::manifold::server::task::ingress::head::InputWork::NeedInput),
                    )
                }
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
                        let (#head, #body) = #core::decode::raw::Buffered::take(#input);
                        unsafe { #root.respond::<false, #route, #state, #schema, _, _, _>(
                            #body, #head, #app, #ledger, #native,
                        ); }
                        ::core::ops::ControlFlow::Break(())
                    }
                } else {
                    let case = flat::case(queued, &task.phase("Body"));
                    let (count, quota) =
                        flat::quota(task.quota(), quote!(#this.#f_quotas));
                    quote! {
                        let #this = self.as_mut().project().#f_core.project();
                        let #app = *#this.#f_state;
                        unsafe { #h3::manifold::server::raw::Streams::<_, _, _, #count>::open::<#route, #state, #schema, _, _, _, _, Self, _, _>(
                            #root, #input, #app, #this.#f_tasks.scope(), #quota,
                            #parent.into(), #case::Value, #ledger, #native,
                        ) }
                    }
                };
                arms.extend(quote! {
                    #incoming::#ready { .. } => {
                        const { <Self::Incoming>::__LAYOUT };
                        let (#root, #input) = #root.into_parts();
                        let #input = unsafe { #input.project(#pointer.cast::<#layout>()) };
                        #invoke
                    }
                });
            }
        }
    }
    let execute = if arms.is_empty() {
        quote!(match *unsafe { #root.as_mut_ptr().as_ref() } {})
    } else {
        quote! {
            let mut #pointer = #root.as_mut_ptr();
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
            mut #root: #h3::manifold::server::raw::Receiver<#loan, 'd, Self, #observer::Retention, #origin, #id>,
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
                    #h3::dope_quic::conn::id::Handle<#h3::dope_quic::conn::id::Driver<'d>, #id>,
                    #h3::dope_quic::wire::stream::Id,
                > + #h3::manifold::server::failure::Sink<
                    #h3::dope_quic::conn::id::Handle<#h3::dope_quic::conn::id::Driver<'d>, #id>,
                >,
            #observer::Retention: #h3::dope_quic::stream::release::Mode,
            #deadline: #h3::manifold::server::deadline::State<'d>,
            #buffer: #h3::dope_quic::stream::Recv,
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
                let (#root, #input) = #root.into_parts();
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
                    let (#root, #input) = #root.into_parts();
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
                    let (#root, #input) = #root.into_parts();
                    #root.end_error(#input, #ledger, #native, #core::body::Error::InputFinished);
                }
            });
        }
    }
    let execute = if arms.is_empty() {
        quote!(match *unsafe { #root.as_mut_ptr().as_ref() } {})
    } else {
        quote! {
            let mut #pointer = #root.as_mut_ptr();
            match unsafe { #pointer.as_mut() } { #arms }
        }
    };
    quote! {
        fn finish_input<
            #loan, #scope, #origin, #observer, #deadline, #buffer,
        >(
            &self,
            mut #root: #h3::manifold::server::raw::Receiver<#loan, 'd, Self, #observer::Retention, #origin, #id>,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: &mut #h3::manifold::server::task::ingress::head::Head<
                '_, #scope, 'd, Self, #observer, #deadline, #buffer, #id,
            >,
        )
        where
            Self: #loan,
            #origin: #core::body::credit::Origin,
            #observer: #core::life::Mode<
                    #h3::dope_quic::conn::id::Handle<#h3::dope_quic::conn::id::Driver<'d>, #id>,
                    #h3::dope_quic::wire::stream::Id,
                > + #h3::manifold::server::failure::Sink<
                    #h3::dope_quic::conn::id::Handle<#h3::dope_quic::conn::id::Driver<'d>, #id>,
                >,
            #observer::Retention: #h3::dope_quic::stream::release::Mode,
            #deadline: #h3::manifold::server::deadline::State<'d>,
            #buffer: #h3::dope_quic::stream::Recv,
        { #execute }
    }
}
