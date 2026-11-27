use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{
        serve::{self, handle},
        spec,
    },
    runtime::paths::{Path, Paths},
};

use super::{
    body::{self, Protocol},
    route::{self, Native, Phase},
};

pub(super) fn task(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    head: &syn::Ident,
    h2: &Path,
) -> TokenStream {
    let begin = task_begin(paths, context, head, h2);
    let push = task_push(paths, context, h2);
    let finish = task_finish(paths, context, h2);
    let admit = task_guard(paths, context, h2);
    let respond = task_response(paths, context, h2);
    let poll = task_poll(paths, context, h2);
    quote!(#begin #push #finish #admit #respond #poll)
}

fn take_input(spec: &spec::Spec) -> TokenStream {
    let names = &spec.state_generics;
    let [input, root, pointer, root_vacant] =
        names.locals(["__input", "__root", "__pointer", "__root_vacant"]);
    quote! {
        let mut #root = #input.as_mut_ptr();
        let #pointer = ::core::ptr::NonNull::from(unsafe { #root.as_mut() }.get_mut());
        let mut #root_vacant = unsafe { #root.as_ptr().read() }.into_uninit();
        let mut #input = unsafe { #input.project(#pointer) };
    }
}

fn task_admit(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
    task_spec: &serve::TaskSpec<'_>,
    fiber: &serve::Fiber<'_>,
    h2: &Path,
    done: &TokenStream,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let task = serve::Task::new(item, task_spec);
    let [
        this,
        vacant,
        root_vacant,
        request,
        evidence,
        target,
        owner,
        parent,
        native,
        insert,
        future,
        id,
        token,
        error,
        key,
        mode,
        registered,
        result,
        connection,
    ] = names.locals([
        "this",
        "__vacant",
        "__root_vacant",
        "__request",
        "__evidence",
        "__target",
        "__owner",
        "__parent",
        "__native",
        "__insert",
        "__future",
        "__sark_id",
        "__task",
        "__error",
        "__key",
        "__mode",
        "__registered",
        "__result",
        "__connection",
    ]);
    let [f_core, state, timer, makers, quotas] =
        ["core", "state", "timer", "task_producers", "quotas"].map(crate::macros::tokens::local);
    let ns = &paths.fiber;
    let flat = serve::flat::name(spec, true);
    let phase = task.phase("Future");
    let maker = syn::Index::from(fiber.slot);
    let task_type = format_ident!("{}H2Task", spec.name);
    let debit = fiber.quota.map(|index| quote!(#this.#quotas[#index] -= 1;));
    let admission = task.scheduled_admission(
        paths,
        names,
        fiber,
        quote!(::core::mem::drop(#request);),
        quote!(break 'scheduled Err(#error);),
    );
    quote! {
        ::core::mem::drop(#evidence);
        #native.started(#key, #mode);
        let #connection = #native.conn();
        let #parent = #native.parent();
        let #registered = match #native.vacant(#key) {
            Ok(#registered) => #registered,
            Err(#error) => {
                #native.reset(self.as_mut(), #key, #error, #mode);
                ::core::mem::drop(#request);
                ::core::mem::drop(#vacant);
                ::core::mem::drop(#root_vacant);
                return #done;
            }
        };
        let #target = #registered.target();
        let #owner = #ns::dope::core::driver::schedule::ready::task::owner::Owner::from(#connection);
        let #result = 'scheduled: {
            let #registered = #registered;
            let mut #this = self.as_mut().project().#f_core.project();
            #admission
            let #future = (#this.#makers.#maker)((#request.into(), *#this.#state, *#this.#timer));
            let #token = #insert.insert((#flat::#phase { future: #future, id: #id }, #target));
            #debit
            #registered.insert(#task_type::new(#token));
            break 'scheduled Ok(());
        };
        match #result {
            Ok(()) => #native.admitted(#key, #mode),
            Err(#error) => {
                let #error = #h2::server::task::reject_code(
                    <Self as #h2::server::task::Application<'d, _>>::rejection(&#error),
                );
                #native.reset(self.as_mut(), #key, #error, #mode);
            }
        }
        ::core::mem::drop(#vacant);
        ::core::mem::drop(#root_vacant);
        return #done;
    }
}

fn task_poll(paths: &Paths, context: &handle::Context<'_, '_, '_>, h2: &Path) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let raw = Protocol::H2.raw(spec);
    let [id_type, queue, origin, mode_type, fields_type] =
        names.idents(["__ID", "__Queue", "__Origin", "__Mode", "__Fields"]);
    let [
        input,
        pointer,
        body,
        native,
        ledger,
        budget,
        key,
        mode,
        evidence,
        error,
        code,
        root_vacant,
        tag,
        call,
    ] = names.locals([
        "__input",
        "__pointer",
        "__body",
        "__native",
        "__ledger",
        "__budget",
        "__key",
        "__mode",
        "__evidence",
        "__error",
        "__code",
        "__root_vacant",
        "__tag",
        "__call",
    ]);
    let take = take_input(spec);
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        let serve::Mode::Fiber { task, fiber } = &item.mode else {
            continue;
        };
        let schema = item
            .entry
            .schema(paths, spec.state.ty(), &names.lifetime("env"));
        let own = quote!(<#schema as #core::route::Own>);
        let codec = quote!(#own::Codec<'d>);
        let ready = task_admit(paths, context, item, task, fiber, h2, &quote!(()));
        for phase in [Phase::Open, Phase::Finished] {
            let phase_type = match phase {
                Phase::Open => quote!(#core::body::admit::Open),
                Phase::Finished => quote!(#core::body::admit::Finished),
            };
            let variant = format_ident!(
                "{}Receiving{}",
                item.prepared,
                match phase {
                    Phase::Open => "Open",
                    Phase::Finished => "Finished",
                }
            );
            let body = quote! {
                let #body = unsafe { &mut (*#pointer.cast::<#raw::Task<
                    'd, #own::Fields<'d>, #core::body::Receiving<'d, #codec, #phase_type>,
                >>().as_ptr()).body };
            };
            let native_parts = Native {
                take: quote! { let mut #input = #native.detach(#input); #take },
                pending: quote! {
                    ::core::mem::drop(#evidence);
                    #native.defer(&mut #input);
                    ::core::mem::drop(#input.into_uninit());
                    return;
                },
                need_input: quote! {
                    ::core::mem::drop(#evidence);
                    let #input = #native.detach(#input);
                    ::core::mem::drop(#input.into_uninit());
                    return;
                },
                failed: quote! {
                    ::core::mem::drop(#evidence);
                    if let Some(#evidence) = #core::life::Mode::observer(#mode) {
                        #core::life::Observer::diagnostic(#evidence, &#error);
                    }
                    let #code = #h2::server::task::reject_code(
                        <#codec as #core::body::Codec<'d>>::reject(&#error),
                    );
                    let mut #input = #native.detach(#input);
                    #take
                    let #code = match <Self::Incoming as #core::decode::incoming::Incoming>::release(#input) {
                        Some(#evidence) => match #evidence.try_abandon(
                            #ledger, &mut #core::life::Mode::body(#mode, #call),
                        ) {
                            Ok(()) => #code,
                            Err(#error) => #h2::server::task::PayloadError::Body(
                                #core::body::Error::Credit(#error),
                            ).code(),
                        },
                        None => #code,
                    };
                    ::core::mem::drop(#root_vacant);
                    #native.reset(self.as_mut(), #key, #code, #mode);
                    return;
                },
                ready: ready.clone(),
            };
            let poll = route::task(paths, context, Protocol::H2, item, phase, &native_parts);
            arms.extend(quote!(#raw::BuildTag::#variant => { #body #poll }));
        }
    }
    let stored = context
        .plan
        .entries
        .iter()
        .any(|item| item.kind != spec::Kind::Stream || !item.entry.guards.is_empty());
    let dispatch = if stored {
        quote! {
            let #tag = unsafe { #pointer.cast::<#raw::BuildTag>().as_ptr().read() };
            match #tag { #arms }
        }
    } else {
        quote!(match *unsafe { #pointer.as_ref() } {})
    };
    quote! {
        fn poll_incoming<#queue, #origin, #mode_type, #fields_type>(
            mut self: ::core::pin::Pin<&mut Self>,
            mut #input: #core::body::credit::Loan<
                #core::o3::mem::slot::Occupied<'_, #h2::server::task::IncomingTurn<'_, Self::Incoming, #queue>>,
                #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: &mut #h2::server::task::Input<'_, 'd, #id_type, Self, #fields_type, #origin>,
            #mode: &mut #mode_type,
            #budget: ::core::num::NonZero<usize>,
        )
        where
            #origin: #core::body::credit::Origin,
            #mode_type: #h2::server::task::Transitions<
                #fiber::dope::manifold::network::listener::conn::Id<'d, #id_type>,
            >,
            #fields_type: #http::field::metadata::section::rules::Policy,
        {
            let #key = unsafe { #input.as_mut_ptr().as_ref() }.key();
            let #pointer = unsafe { #input.as_mut_ptr().as_mut() }.as_mut_ptr();
            let #call = #core::life::exchange::Id::new(#native.conn(), #key);
            let mut #evidence = #core::life::Mode::body(#mode, #call);
            #dispatch
        }
    }
}

fn task_method(
    paths: &Paths,
    spec: &spec::Spec,
    h2: &Path,
    name: &str,
    prefix: &TokenStream,
    input_type: &TokenStream,
    arguments: &TokenStream,
    body: &TokenStream,
) -> TokenStream {
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let method = format_ident!("{name}");
    let [id, origin, mode_type, fields, report_type] =
        names.idents(["__ID", "__Origin", "__Mode", "__Fields", "__Report"]);
    let [input, ledger, native, mode, report] =
        names.locals(["__input", "__ledger", "__native", "__mode", "__report"]);
    quote! {
        fn #method<#origin, #mode_type, #fields, #report_type>(
            mut self: ::core::pin::Pin<&mut Self>,
            #prefix
            mut #input: #core::body::credit::Loan<
                #core::o3::mem::slot::Occupied<'_, #input_type>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: &mut #h2::server::task::Input<'_, 'd, #id, Self, #fields, #origin>,
            #mode: &mut #mode_type,
            #arguments
            #report: &mut #report_type,
        ) -> Result<(), #h2::conn::Error>
        where
            #origin: #core::body::credit::Origin,
            #mode_type: #h2::server::task::Transitions<
                #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
            >,
            #fields: #http::field::metadata::section::rules::Policy,
            #report_type: #h2::server::app::Response<
                #fiber::dope::manifold::network::listener::conn::Id<'d, #id>,
            >,
        { #body }
    }
}

fn publish_input(spec: &spec::Spec) -> TokenStream {
    let [root, input, root_vacant] =
        spec.state_generics
            .locals(["__root", "__input", "__root_vacant"]);
    quote! {
        let mut #root = ::core::mem::ManuallyDrop::new(unsafe { #root_vacant.assume_init() });
        let mut #input = unsafe {
            #input.project(::core::ptr::NonNull::from(&mut *#root))
        };
    }
}

fn task_release(paths: &Paths, spec: &spec::Spec, h2: &Path) -> TokenStream {
    let core = &paths.core;
    let [input, ledger, mode, call, code, error, release, root_vacant] =
        spec.state_generics.locals([
            "__input",
            "__ledger",
            "__mode",
            "__call",
            "__code",
            "__error",
            "__release",
            "__root_vacant",
        ]);
    quote! {
        let #code = match <Self::Incoming as #core::decode::incoming::Incoming>::release(#input) {
            Some(#release) => match #release.try_abandon(
                #ledger, &mut #core::life::Mode::body(#mode, #call),
            ) {
                Ok(()) => #code,
                Err(#error) => #h2::server::task::PayloadError::Body(
                    #core::body::Error::Credit(#error),
                ).code(),
            },
            None => #code,
        };
        ::core::mem::drop(#root_vacant);
    }
}

fn task_reset(_paths: &Paths, spec: &spec::Spec, _h2: &Path) -> TokenStream {
    let [input, native, ledger, mode, key, code, error] = spec.state_generics.locals([
        "__input", "__native", "__ledger", "__mode", "__key", "__code", "__error",
    ]);
    quote! {
        let #code = match #native.discard(#input, #ledger, #mode) {
            Ok(()) => #code,
            Err(#error) => #error.code(),
        };
        #native.reset(self.as_mut(), #key, #code, #mode);
        return Ok(());
    }
}

fn task_buffer_ready(
    paths: &Paths,
    spec: &spec::Spec,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
) -> TokenStream {
    let core = &paths.core;
    let evidence = spec.state_generics.local("__evidence");
    let finish = body::buffered_finish(paths, spec, Protocol::H2, item, &quote!(&mut #evidence));
    let stored = task_buffer_store(paths, spec, item);
    quote! {
        #finish
        #core::body::credit::Evidence::build_ready(&mut #evidence);
        ::core::mem::drop(#evidence);
        #stored
    }
}

fn task_buffer_store<M>(
    paths: &Paths,
    spec: &spec::Spec,
    item: &serve::RouteSpec<'_, M>,
) -> TokenStream {
    let [root_vacant, input, native, key, mode, error] = spec.state_generics.locals([
        "__root_vacant",
        "__input",
        "__native",
        "__key",
        "__mode",
        "__error",
    ]);
    let stored = body::buffered_ready(
        paths,
        spec,
        Protocol::H2,
        item,
        &quote!(#root_vacant.as_mut_ptr()),
    );
    quote! {
        #stored
        let #input = unsafe { #root_vacant.assume_init() };
        if let Err(#error) = #native.queue_input(#key, #mode) {
            #input.discard();
            #native.reset(self.as_mut(), #key, #error, #mode);
        }
        return Ok(());
    }
}

fn task_direct_poll(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
    phase: Phase,
    fresh: bool,
    h2: &Path,
) -> TokenStream {
    let serve::Mode::Fiber { task, fiber } = &item.mode else {
        return TokenStream::new();
    };
    let spec = context.plan.spec;
    let core = &paths.core;
    let raw = Protocol::H2.raw(spec);
    let schema = item
        .entry
        .schema(paths, spec.state.ty(), &spec.state_generics.lifetime("env"));
    let codec = quote!(<#schema as #core::route::Own>::Codec<'d>);
    let own = quote!(<#schema as #core::route::Own>);
    let [
        input,
        native,
        link,
        pointer,
        body,
        evidence,
        mode,
        error,
        code,
        key,
    ] = spec.state_generics.locals([
        "__input",
        "__native",
        "__link",
        "__pointer",
        "__body",
        "__evidence",
        "__mode",
        "__error",
        "__code",
        "__key",
    ]);
    let phase_type = match phase {
        Phase::Open => quote!(#core::body::admit::Open),
        Phase::Finished => quote!(#core::body::admit::Finished),
    };
    let take = take_input(spec);
    let release = task_release(paths, spec, h2);
    let unlink = (!fresh).then(|| quote!(unsafe { #native.detach_received(&mut #input, #link) };));
    let pending = if fresh {
        quote!(unsafe { #native.queue_build(&mut #input, #link) };)
    } else {
        quote!(unsafe { #native.pending(&mut #input, #link) };)
    };
    let ready = task_admit(paths, context, item, task, fiber, h2, &quote!(Ok(())));
    let native_parts = Native {
        take: quote!(#unlink #take),
        pending: quote! {
            ::core::mem::drop(#evidence);
            #pending
            ::core::mem::drop(#input.into_uninit());
            return Ok(());
        },
        need_input: quote! {
            ::core::mem::drop(#evidence);
            #unlink
            ::core::mem::drop(#input.into_uninit());
            return Ok(());
        },
        failed: quote! {
            ::core::mem::drop(#evidence);
            #core::life::Mode::diagnostic(#mode, &#error);
            let #code = #h2::server::task::reject_code(
                <#codec as #core::body::Codec<'d>>::reject(&#error),
            );
            #unlink
            #take
            #release
            #native.reset(self.as_mut(), #key, #code, #mode);
            return Ok(());
        },
        ready,
    };
    let poll = route::task(paths, context, Protocol::H2, item, phase, &native_parts);
    quote! {
        let #pointer = ::core::ptr::NonNull::from(unsafe { #input.as_mut_ptr().as_mut() }.get_mut());
        let #body = unsafe { &mut (*#pointer.cast::<#raw::Task<'d,
            #own::Fields<'d>, #core::body::Receiving<'d, #codec, #phase_type>,
        >>().as_ptr()).body };
        let #link = unsafe { ::core::ptr::NonNull::from(&mut (*#pointer.cast::<#raw::Task<'d,
            #own::Fields<'d>, #core::body::Receiving<'d, #codec, #phase_type>,
        >>().as_ptr()).link) };
        #poll
    }
}

fn task_fresh(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
    guarded: bool,
    phase: Phase,
    h2: &Path,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let schema = item
        .entry
        .schema(paths, spec.state.ty(), &names.lifetime("env"));
    let own = quote!(<#schema as #core::route::Own>);
    let codec = quote!(#own::Codec<'d>);
    let [
        input,
        root_vacant,
        pointer,
        vacant,
        selected,
        error,
        native,
        key,
        mode,
        fields,
        id,
        link,
        track,
        memory,
        body,
        code,
        release,
        ledger,
        call,
        evidence,
        budget,
        layout,
    ] = names.locals([
        "__input",
        "__root_vacant",
        "__pointer",
        "__vacant",
        "__selected",
        "__error",
        "__native",
        "__key",
        "__mode",
        "__fields",
        "__sark_id",
        "__link",
        "__track",
        "__memory",
        "__body",
        "__code",
        "__release",
        "__ledger",
        "__call",
        "__evidence",
        "__budget",
        "__layout",
    ]);
    let task = item.kind == spec::Kind::Fiber && !guarded;
    let finished = matches!(phase, Phase::Finished);
    let publish = publish_input(spec);
    let completed = if guarded {
        quote! {
            let #link = unsafe { ::core::ptr::NonNull::from(&mut (*#layout).link) };
            #publish
            unsafe { #native.queue_admission(&mut #input, #link) };
            ::core::mem::drop(#input.into_uninit());
            return Ok(());
        }
    } else if task && finished {
        let poll = task_direct_poll(paths, context, item, Phase::Finished, true, h2);
        quote! {
            #publish
            let #budget = #core::body::DEFAULT_BUILD_STEP_BUDGET;
            let mut #evidence = #core::life::Mode::body(#mode, #call);
            #poll
        }
    } else if item.kind == spec::Kind::Sync && finished {
        let ready = task_buffer_ready(paths, spec, item);
        quote! {
            let mut #evidence = #core::life::Mode::body(#mode, #call);
            #ready
        }
    } else if item.kind == spec::Kind::Duplex {
        quote! {
            ::core::mem::drop(#input.into_uninit());
            let #input = unsafe { #root_vacant.assume_init() };
            if let Err(#code) = #native.queue_input(#key, #mode) {
                #input.discard();
                #native.reset(self.as_mut(), #key, #code, #mode);
            }
            return Ok(());
        }
    } else {
        quote! {
            ::core::mem::drop(#input.into_uninit());
            ::core::mem::drop(unsafe { #root_vacant.assume_init() });
            return Ok(());
        }
    };
    let failed = if task {
        quote! {
            let #code = <#codec as #core::body::Codec<'d>>::reject_init(&#error).status();
            ::core::mem::drop(#error);
            ::core::mem::drop(#fields);
            ::core::mem::drop(#vacant);
            ::core::mem::drop(#root_vacant);
            if let Err(#code) = #native.queue_status(#key, #code, #mode) {
                #native.reset(self.as_mut(), #key, #code, #mode);
            }
            return Ok(());
        }
    } else {
        quote!(match #error {})
    };
    let initialize = body::initialize(
        paths,
        spec,
        Protocol::H2,
        item,
        guarded,
        finished,
        &completed,
        &failed,
    );
    let rejected = if task {
        let phase_type = if finished {
            quote!(#core::body::admit::Finished)
        } else {
            quote!(#core::body::admit::Open)
        };
        let init = if finished {
            quote!(#core::body::Receiving::<'d,#codec,#phase_type>::empty(
                #core::o3::mem::slot::Vacant::new(&mut #memory),
                <#codec as #core::body::Codec<'d>>::context(#id), #track,
            ))
        } else {
            quote!(#core::body::Receiving::<'d,#codec>::start(
                #core::o3::mem::slot::Vacant::new(&mut #memory),
                <#codec as #core::body::Codec<'d>>::context(#id), Default::default(), #track,
            ))
        };
        quote! {
            let mut #memory = ::core::mem::MaybeUninit::uninit();
            let #body = match #init {
                Ok(mut #body) => {
                    let #pointer = ::core::ptr::NonNull::from(#body.get_mut());
                    ::core::mem::drop(#body.into_uninit());
                    unsafe { #input.project(#pointer) }
                }
                Err(#code) => {
                    let #code = <#codec as #core::body::Codec<'d>>::reject_init(&#code).status();
                    ::core::mem::drop(#input.into_uninit());
                    ::core::mem::drop(#fields);
                    if let Err(#code) = #native.queue_status(#key, #code, #mode) {
                        #native.reset(self.as_mut(), #key, #code, #mode);
                    }
                    return Ok(());
                }
            };
            ::core::mem::drop(#fields);
            let #release = #core::body::Receiving::release(#body).try_abandon(
                #ledger, &mut #core::life::Mode::body(#mode, #call),
            ).map_err(|#code| #h2::server::task::PayloadError::Body(#core::body::Error::Credit(#code)));
            return Err(#h2::server::task::incoming_error(#error, #release));
        }
    } else {
        let head = names.local("__head");
        quote! {
            ::core::mem::drop(#input.into_uninit());
            ::core::mem::drop(#head);
            return Err(#h2::server::task::incoming_error(#error, Ok(())));
        }
    };
    let link = if guarded {
        quote!(let #link = #h2::server::task::AdmissionLink::from(#core::o3::depot::queue::links::Index::from(#key));)
    } else if task {
        quote!(let #link = #h2::server::task::BuildLink::from(#core::o3::depot::queue::links::Index::from(#key));)
    } else {
        TokenStream::new()
    };
    quote! {
        let #selected = unsafe { #input.as_mut_ptr().as_ptr().read() };
        let mut #root_vacant = match #selected {
            Ok(#root_vacant) => #root_vacant,
            Err(#error) => { #rejected }
        };
        let #pointer = #root_vacant.as_mut_ptr().cast::<::core::mem::MaybeUninit<Self::Incoming>>();
        let mut #vacant = unsafe { #input.project(#pointer) };
        #link
        #initialize
    }
}

fn task_begin(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    head_type: &syn::Ident,
    h2: &Path,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let state = spec.state.ty();
    let [
        head,
        length,
        key,
        boundary,
        native,
        mode,
        call,
        input,
        start,
        track,
        error,
        code,
        id,
        fields,
        response,
        connection,
        target,
        result,
        staged,
        progress,
        report,
        this,
    ] = names.locals([
        "__head",
        "__content_length",
        "__key",
        "__boundary",
        "__native",
        "__mode",
        "__call",
        "__input",
        "__start",
        "__track",
        "__error",
        "__code",
        "__sark_id",
        "__fields",
        "__response",
        "__connection",
        "__target",
        "__result",
        "__staged",
        "__progress",
        "__report",
        "this",
    ]);
    let [mode_type, id_type] = names.idents(["__Mode", "__ID"]);
    let admitted = names.lifetime("__guard_head");
    let [f_core, f_state, f_ids] = ["core", "state", "ids"].map(crate::macros::tokens::local);
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        let variant = &item.prepared;
        let route = &item.entry.route;
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let own = quote!(<#schema as #core::route::Own>);
        let projection = quote!(<#schema as #core::route::Schema>::Head);
        let method = item.entry.method.http_token(paths);
        let plan = if item.kind == spec::Kind::Duplex {
            TokenStream::new()
        } else {
            quote! {
                let #start=match #core::body::admit::Plan::new(
                    <#schema as #core::route::Schema>::BODY_RETENTION, <#route>::MAX_BODY,
                    #core::body::admit::Length::from_option(#length),
                ).try_start(#native.limits().max_request_body_bytes,#boundary) {
                    Ok(#start)=>#start,
                    Err(#error)=> {
                        if matches!(#boundary,#core::manifold::stream::Boundary::End) {
                            #core::life::Mode::observe(#mode,#core::life::Event::InputFinished(#call));
                        }
                        let #code=#h2::server::task::PayloadError::Body(#error).code();
                        ::core::mem::drop(#head); ::core::mem::drop(#input);
                        #native.reset(self.as_mut(),#key,#code,#mode);
                        return Ok(());
                    }
                };
            }
        };
        let guarded=handle::guard_type(&item.entry.guards).map(|guard| {
            let open=task_fresh(paths,context,item,true,Phase::Open,h2);
            let finished=task_fresh(paths,context,item,true,Phase::Finished,h2);
            let defer=if item.kind==spec::Kind::Duplex { quote! {
                match #boundary {
                    #core::manifold::stream::Boundary::More=>{#open}
                    #core::manifold::stream::Boundary::End=>{#finished}
                }
            }} else { quote! { match #start {
                #core::body::admit::Start::Open(#track)=>{#open}
                #core::body::admit::Start::Finished(#track)=>{#finished}
            }}};
            quote! {
                if !#native.headers_ready() { #defer }
                let #head={
                    let Some((mut #response,#connection))=#native.response_parts(#key) else {
                        ::core::mem::drop(#input); ::core::mem::drop(#head);
                        #native.reset(self.as_mut(),#key,#h2::frame::numbers::ErrorCode::EnhanceYourCalm,#mode);
                        return Ok(());
                    };
                    let #head = #admitted: {
                        let #result = {
                            let #target=unsafe{#h2::server::response::raw::destination(&mut #response)};
                            let #result=#h2::server::task::Encoder::<_,_,#mode_type,_,_,
                                #fiber::dope::manifold::network::listener::conn::Id<'d,#id_type>,
                            >::new(#connection,#key,#target,
                                #core::manifold::task::response::State::Complete(#core::life::Outcome::Rejected),
                                #h2::server::task::ResponseCount::Settled,(),(),
                            ).admit::<#schema,#guard,#state>(#head,&#method,#this);
                            match #result {
                                ::core::ops::ControlFlow::Continue(#head)=>break #admitted #head,
                                ::core::ops::ControlFlow::Break(#result)=> {
                                    ::core::mem::drop(#input);
                                    match #result {
                                        Ok((#staged,#head))=>match #staged.connection.streams().headers().try_commit(#key) {
                                            Ok(#progress)=> {
                                                unsafe{#h2::server::task::commit_response(#response,#staged,#head,#progress,#mode,#call)};
                                                return Ok(());
                                            }
                                            Err(#error)=> {
                                                ::core::mem::drop(#head); ::core::mem::drop(#staged);
                                                (#fiber::dope::core::BranchError::First(#error),#key)
                                            }
                                        },
                                        Err(#error)=>#error,
                                    }
                                }
                            }
                        };
                        ::core::mem::drop(#response);
                        let (#error,#key)=#result;
                        let #code=match #error {
                            #fiber::dope::core::BranchError::First(#error)=>#native.error(#key,#error,#mode,#report),
                            #fiber::dope::core::BranchError::Second(#code)=>#code,
                        };
                        #native.reset(self.as_mut(),#key,#code,#mode);
                        return Ok(());
                    };
                    ::core::mem::drop(#response);
                    <#projection as #core::request::raw::Read<#schema>>::project(#head)
                };
            }
        });
        let ready = match &item.mode {
            serve::Mode::Stream { .. } => quote! {
                ::core::mem::drop(#head); ::core::mem::drop(#input);
                #native.reset(self.as_mut(),#key,#h2::frame::numbers::ErrorCode::InternalError,#mode);
                Ok(())
            },
            _ => {
                let own_fields=(item.kind==spec::Kind::Fiber).then(||quote! {
                    let #id=match self.as_ref().get_ref().#f_core.#f_ids.try_next() {
                        Ok(#id)=>#id,
                        Err(_)=> {
                            ::core::mem::drop(#input); ::core::mem::drop(#head);
                            #native.reset(self.as_mut(),#key,#h2::frame::numbers::ErrorCode::RefusedStream,#mode);
                            return Ok(());
                        }
                    };
                    let #fields=match #own::fields(
                        <#projection as #core::request::raw::Projection<#schema>>::retain(#head),#id,
                    ) {
                        Ok(#fields)=>#fields,
                        Err(#error)=> {
                            ::core::mem::drop(#input);
                            if let Err(#code)=#native.queue_status(#key,#own::reject(#error).status(),#mode) {
                                #native.reset(self.as_mut(),#key,#code,#mode);
                            }
                            return Ok(());
                        }
                    };
                });
                let open = task_fresh(paths, context, item, false, Phase::Open, h2);
                let finished = task_fresh(paths, context, item, false, Phase::Finished, h2);
                let initialize = if item.kind == spec::Kind::Duplex {
                    quote! {match #boundary {
                        #core::manifold::stream::Boundary::More=>{#open}
                        #core::manifold::stream::Boundary::End=>{#finished}
                    }}
                } else {
                    quote! {match #start {
                        #core::body::admit::Start::Open(#track)=>{#open}
                        #core::body::admit::Start::Finished(#track)=>{#finished}
                    }}
                };
                quote! {#own_fields #initialize}
            }
        };
        arms.extend(quote! {#head_type::#variant(#head,#length)=>{
            #plan
            #core::life::Mode::observe(#mode,#core::life::Event::HeadAdmitted(#call));
            if matches!(#boundary,#core::manifold::stream::Boundary::End) {
                #core::life::Mode::observe(#mode,#core::life::Event::InputFinished(#call));
            }
            #guarded #ready
        }});
    }
    task_method(
        paths,
        spec,
        h2,
        "begin_incoming",
        &quote!(#head:Self::Head,),
        &quote!(Result<#h2::server::task::IncomingVacant<'_,Self::Incoming>,
            #core::o3::depot::map::direct::Error<#h2::stream::Key>>),
        &quote!(#key:#h2::stream::Key,#boundary:#core::manifold::stream::Boundary,),
        &quote! {
            let #call=#core::life::exchange::Id::new(#native.conn(),#key);
            let #this=self.as_ref().get_ref().#f_core.#f_state;
            match #head {#arms}
        },
    )
}

fn task_close(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
    guarded: bool,
    h2: &Path,
) -> TokenStream {
    let spec = context.plan.spec;
    let core = &paths.core;
    let [
        input,
        native,
        mode,
        error,
        code,
        evidence,
        link,
        root_vacant,
    ] = spec.state_generics.locals([
        "__input",
        "__native",
        "__mode",
        "__error",
        "__code",
        "__evidence",
        "__link",
        "__root_vacant",
    ]);
    let take = take_input(spec);
    let publish = publish_input(spec);
    let reset = task_reset(paths, spec, h2);
    let before = if !guarded && item.kind == spec::Kind::Fiber {
        quote!(unsafe{#native.detach_received(&mut #input,#link)};)
    } else {
        TokenStream::new()
    };
    let completed = if guarded || item.kind == spec::Kind::Duplex {
        quote! {
            ::core::mem::drop(#input.into_uninit());
            ::core::mem::drop(unsafe{#root_vacant.assume_init()});
            return Ok(());
        }
    } else if item.kind == spec::Kind::Fiber {
        let poll = task_direct_poll(paths, context, item, Phase::Finished, true, h2);
        quote! {#publish #poll}
    } else {
        task_buffer_ready(paths, spec, item)
    };
    let failed = quote! {
        ::core::mem::drop(#evidence);
        #core::life::Mode::diagnostic(#mode,&#error);
        let #code=#h2::server::task::PayloadError::Body(#error).code();
        #publish
        #reset
    };
    body::close(
        paths,
        spec,
        Protocol::H2,
        item,
        guarded,
        &quote!(#before #take),
        &completed,
        &failed,
    )
}

fn task_events(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
    push: bool,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let incoming = Protocol::H2.name(spec);
    let raw = Protocol::H2.raw(spec);
    let [
        input,
        root,
        pointer,
        body,
        link,
        native,
        mode,
        key,
        ledger,
        call,
        evidence,
        source,
        permit,
        data,
        boundary,
        budget,
        error,
        code,
        result,
        limit,
    ] = names.locals([
        "__input",
        "__root",
        "__pointer",
        "__body",
        "__link",
        "__native",
        "__mode",
        "__key",
        "__ledger",
        "__call",
        "__evidence",
        "__source",
        "__permit",
        "__data",
        "__boundary",
        "__budget",
        "__error",
        "__code",
        "__result",
        "__limit",
    ]);
    let reset = task_reset(paths, spec, h2);
    let progress = push.then(|| {
        quote! {
            #h2::server::task::Transitions::progress(#mode, #call);
            if matches!(#boundary, #core::manifold::stream::Boundary::End) {
                #core::life::Mode::observe(#mode, #core::life::Event::InputFinished(#call));
            }
        }
    });
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        let schema = item
            .entry
            .schema(paths, spec.state.ty(), &names.lifetime("env"));
        let own = quote!(<#schema as #core::route::Own>);
        let mut families = Vec::new();
        if !item.entry.guards.is_empty() {
            families.push(("Guarded", true));
        }
        match item.kind {
            spec::Kind::Fiber => families.push(("Receiving", false)),
            spec::Kind::Sync => families.push(("Buffered", false)),
            spec::Kind::Duplex => families.push(("Duplex", false)),
            spec::Kind::Stream => {}
        }
        for (family, guarded) in families {
            let open = format_ident!("{}{family}Open", item.prepared);
            let finished = format_ident!("{}{family}Finished", item.prepared);
            let closed = task_close(paths, context, item, guarded, h2);
            let applied = if item.kind == spec::Kind::Duplex {
                let apply = if push {
                    quote! {
                        match #data.try_append(#body) {
                            Ok(())=>{},
                            Err(#error)=>{
                                let (#data,#error)=#error.into_parts();
                                #core::life::Mode::diagnostic(#mode,&#error);
                                #data.discard();
                                let #code=#h2::server::task::PayloadError::Segments(#error).code();
                                #reset
                            }
                        }
                        if matches!(#boundary,#core::manifold::stream::Boundary::More){
                            ::core::mem::drop(#input.into_uninit()); return Ok(());
                        }
                    }
                } else {
                    TokenStream::new()
                };
                quote! {#apply let mut #evidence=#core::life::Mode::body(#mode,#call); #closed}
            } else {
                let task = item.kind == spec::Kind::Fiber && !guarded;
                let codec = body::codec(paths, &schema, item.kind, guarded);
                let open_done = if task {
                    task_direct_poll(paths, context, item, Phase::Open, false, h2)
                } else {
                    quote! {
                        ::core::mem::drop(#evidence);
                        ::core::mem::drop(#input.into_uninit()); return Ok(());
                    }
                };
                let selected_link = if task {
                    quote! {
                        let #link=unsafe{::core::ptr::NonNull::from(&mut (*#pointer.cast::<#raw::Task<
                            'd,#own::Fields<'d>,#core::body::Receiving<'d,#codec>,
                        >>().as_ptr()).link)};
                    }
                } else {
                    TokenStream::new()
                };
                let apply = if push {
                    let method = if task {
                        format_ident!("push_fixed")
                    } else {
                        format_ident!("join")
                    };
                    quote! {
                        let #limit=unsafe{#body.as_ref()}.max_body();
                        let (#source,#permit)=#core::manifold::stream::Payload::into_parts(#data);
                        let #result=#core::body::Receiving::<'d,#codec>::#method(
                            &mut unsafe{#input.reborrow().project(#body)},#ledger,&mut #evidence,#source,
                            #native.limits().request(#limit),#native.limits().connection(),
                        );
                        match #result {
                            Ok(())=>::core::mem::drop(#permit),
                            Err(#core::body::PushError::Body(#error))=>{
                                ::core::mem::drop(#permit); ::core::mem::drop(#evidence);
                                #core::life::Mode::diagnostic(#mode,&#error);
                                let #code=#h2::server::task::PayloadError::Body(#error).code();
                                #reset
                            }
                            Err(#core::body::PushError::Codec(#error))=>{
                                ::core::mem::drop(#evidence);
                                #core::life::Mode::diagnostic(#mode,#error.error());
                                let #code=#h2::server::task::reject_code(
                                    <#codec as #core::body::Codec<'d>>::reject_join(#error.error()),
                                );
                                ::core::mem::drop(#error); ::core::mem::drop(#permit);
                                #reset
                            }
                        }
                        if matches!(#boundary,#core::manifold::stream::Boundary::More){#open_done}
                    }
                } else {
                    TokenStream::new()
                };
                quote! {
                    let #body=::core::ptr::NonNull::from(#body);
                    #selected_link
                    let mut #evidence=#core::life::Mode::body(#mode,#call);
                    #apply
                    #closed
                }
            };
            let late = if push {
                quote! {
                    #data.discard();
                    let #code=#h2::frame::numbers::ErrorCode::ProtocolError;
                    #reset
                }
            } else {
                quote! {::core::mem::drop(#input.into_uninit());return Ok(());}
            };
            arms.extend(quote! {
                #incoming::#open{body:#body,..}=>{#progress #applied}
                #incoming::#finished{..}=>{#progress #late}
            });
        }
        if item.kind == spec::Kind::Sync {
            let ready = format_ident!("{}BufferedReady", item.prepared);
            let late = if push {
                quote! {
                    #data.discard();
                    ::core::mem::drop(#input.into_uninit());
                    Ok(())
                }
            } else {
                quote! {::core::mem::drop(#input.into_uninit());Ok(())}
            };
            arms.extend(quote!(#incoming::#ready{..}=>{#late}));
        }
    }
    let dispatch = if arms.is_empty() {
        quote!(match *unsafe{#pointer.as_ref()} {})
    } else {
        quote!(match unsafe{#pointer.as_mut()}{#arms})
    };
    let extra = if push {
        quote!(#data:#h2::conn::event::DataPayload<'d>,#boundary:#core::manifold::stream::Boundary,#budget: ::core::num::NonZero<usize>,)
    } else {
        quote!(#budget: ::core::num::NonZero<usize>,)
    };
    task_method(
        paths,
        spec,
        h2,
        if push {
            "push_incoming"
        } else {
            "finish_incoming"
        },
        &TokenStream::new(),
        &quote!(#h2::server::task::IncomingSlot<'_,Self::Incoming>),
        &extra,
        &quote! {
            let mut #root=#input.as_mut_ptr();
            let #key=unsafe{#root.as_ref()}.key();
            let mut #pointer=::core::ptr::NonNull::from(unsafe{#root.as_mut()}.get_mut());
            let #call=#core::life::exchange::Id::new(#native.conn(),#key);
            #dispatch
        },
    )
}

fn task_push(paths: &Paths, context: &handle::Context<'_, '_, '_>, h2: &Path) -> TokenStream {
    task_events(paths, context, h2, true)
}
fn task_finish(paths: &Paths, context: &handle::Context<'_, '_, '_>, h2: &Path) -> TokenStream {
    task_events(paths, context, h2, false)
}

fn guard_release(
    paths: &Paths,
    spec: &spec::Spec,
    duplex: bool,
    phase: Phase,
    released: &TokenStream,
    failed: &TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let [vacant, body, ledger, mode, call, error, root_vacant] = spec.state_generics.locals([
        "__vacant",
        "__body",
        "__ledger",
        "__mode",
        "__call",
        "__error",
        "__root_vacant",
    ]);
    if duplex {
        quote! {
            ::core::mem::drop(unsafe { #vacant.project(#body) });
            ::core::mem::drop(#root_vacant);
            #released
        }
    } else {
        let receiver = match phase {
            Phase::Open => quote!(#core::body::Receiving),
            Phase::Finished => quote!(#core::body::Body),
        };
        quote! {
            let #error = #receiver::release(unsafe { #vacant.project(#body) })
                .try_abandon(#ledger, &mut #core::life::Mode::body(#mode, #call));
            ::core::mem::drop(#root_vacant);
            match #error {
                Ok(()) => { #released }
                Err(#error) => { #failed }
            }
        }
    }
}

fn guard_continue(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
    phase: Phase,
    h2: &Path,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let raw = Protocol::H2.raw(spec);
    let schema = item
        .entry
        .schema(paths, spec.state.ty(), &names.lifetime("env"));
    let projection = quote!(<#schema as #core::route::Schema>::Head);
    let own = quote!(<#schema as #core::route::Own>);
    let codec = quote!(#own::Codec<'d>);
    let head_type = quote!(<#projection as #core::request::raw::Projection<#schema>>::Data<#http::field::metadata::section::storage::Bytes>);
    let phase_type = match phase {
        Phase::Open => quote!(#core::body::admit::Open),
        Phase::Finished => quote!(#core::body::admit::Finished),
    };
    let suffix = match phase {
        Phase::Open => "Open",
        Phase::Finished => "Finished",
    };
    let [
        input,
        vacant,
        root_vacant,
        pointer,
        layout,
        head,
        body,
        len,
        value,
        release,
        ledger,
        mode,
        call,
        native,
        key,
        error,
        code,
        id,
        fields,
        link,
        evidence,
        budget,
        length,
        reclaimed,
        cause,
    ] = names.locals([
        "__input",
        "__vacant",
        "__root_vacant",
        "__pointer",
        "__layout",
        "__head",
        "__body",
        "__length",
        "__value",
        "__release",
        "__ledger",
        "__mode",
        "__call",
        "__native",
        "__key",
        "__error",
        "__code",
        "__sark_id",
        "__fields",
        "__link",
        "__evidence",
        "__budget",
        "__content_length",
        "__reclaimed",
        "__cause",
    ]);
    let publish = publish_input(spec);
    let credit_failed = quote! {
        let #code = #h2::server::task::PayloadError::Body(#core::body::Error::Credit(#error)).code();
        #native.reset(self.as_mut(), #key, #code, #mode);
        return Ok(());
    };
    match &item.mode {
        serve::Mode::Stream { .. } => {
            let released = quote! {
                #native.reset(self.as_mut(), #key, #h2::frame::numbers::ErrorCode::InternalError, #mode);
                return Ok(());
            };
            let cleanup = guard_release(paths, spec, false, phase, &released, &credit_failed);
            quote!(::core::mem::drop(#head); #cleanup)
        }
        serve::Mode::Fiber { .. } => {
            let [f_core, f_ids] = ["core", "ids"].map(crate::macros::tokens::local);
            let id_failed = guard_release(
                paths,
                spec,
                false,
                phase,
                &quote! {
                    #native.reset(self.as_mut(), #key, #h2::frame::numbers::ErrorCode::RefusedStream, #mode);
                    return Ok(());
                },
                &credit_failed,
            );
            let fields_failed = guard_release(
                paths,
                spec,
                false,
                phase,
                &quote! {
                    if let Err(#code) = #native.queue_status(#key, #code, #mode) {
                        #native.reset(self.as_mut(), #key, #code, #mode);
                    }
                    return Ok(());
                },
                &credit_failed,
            );
            let tag = body::tag(&format_ident!("{}Receiving{suffix}", item.prepared));
            let length = matches!(phase, Phase::Open)
                .then(|| quote!(let #len = unsafe { #body.as_ref() }.len();));
            let continued = match phase {
                Phase::Open => quote! {
                    let #link = unsafe { ::core::ptr::NonNull::from(&mut (*#layout).link) };
                    #publish
                    if #len != 0 { unsafe { #native.queue_build(&mut #input, #link) }; }
                    ::core::mem::drop(#input.into_uninit());
                    return Ok(());
                },
                Phase::Finished => {
                    let poll = task_direct_poll(paths, context, item, phase, true, h2);
                    quote! {
                        #publish
                        let #budget = #core::body::DEFAULT_BUILD_STEP_BUDGET;
                        let mut #evidence = #core::life::Mode::body(#mode, #call);
                        #poll
                    }
                }
            };
            quote! {
                let #id = match self.as_ref().get_ref().#f_core.#f_ids.try_next() {
                    Ok(#id) => #id,
                    Err(_) => { ::core::mem::drop(#head); #id_failed }
                };
                let #fields = match #own::fields(
                    <#projection as #core::request::raw::Projection<#schema>>::retain(#head), #id,
                ) {
                    Ok(#fields) => #fields,
                    Err(#error) => { let #code = #own::reject(#error).status(); #fields_failed }
                };
                #length
                let #pointer = #root_vacant.as_mut_ptr().cast::<Self::Incoming>();
                let #layout = #pointer.cast::<#raw::Task<'d,
                    #own::Fields<'d>, #core::body::Receiving<'d, #codec, #phase_type>,
                >>().as_ptr();
                let #input = match unsafe {
                    #core::body::Receiving::<'d, #codec, #phase_type>::seed_at(
                        #vacant.project(#body),
                        ::core::ptr::addr_of_mut!((*#layout).body).cast(),
                        <#codec as #core::body::Codec<'d>>::context(#id),
                    )
                } {
                    Ok(#input) => #input,
                    Err((#release, #cause)) => {
                        ::core::mem::drop(#fields);
                        let #reclaimed = #release.try_abandon(
                            #ledger, &mut #core::life::Mode::body(#mode, #call),
                        );
                        ::core::mem::drop(#root_vacant);
                        match #cause {
                            #fiber::dope::core::BranchError::First(#error) => {
                                #core::life::Mode::diagnostic(#mode, &#error);
                                let #code = <#codec as #core::body::Codec<'d>>::reject_init(&#error).status();
                                ::core::mem::drop(#error);
                                match #reclaimed {
                                    Ok(()) => {
                                        if let Err(#code) = #native.queue_status(#key, #code, #mode) {
                                            #native.reset(self.as_mut(), #key, #code, #mode);
                                        }
                                    }
                                    Err(#error) => { #credit_failed }
                                }
                            }
                            #fiber::dope::core::BranchError::Second(#error) => {
                                #core::life::Mode::diagnostic(#mode, &#error);
                                let #code = #h2::server::task::reject_code(
                                    <#codec as #core::body::Codec<'d>>::reject_join(&#error),
                                );
                                ::core::mem::drop(#error);
                                match #reclaimed {
                                    Ok(()) => #native.reset(self.as_mut(), #key, #code, #mode),
                                    Err(#error) => { #credit_failed }
                                }
                            }
                        }
                        return Ok(());
                    }
                };
                unsafe {
                    ::core::ptr::addr_of_mut!((*#layout).link).write(#h2::server::task::BuildLink::from(#core::o3::depot::queue::links::Index::from(#key)));
                    ::core::ptr::addr_of_mut!((*#layout).id).write(#id);
                    ::core::ptr::addr_of_mut!((*#layout).fields).write(#fields);
                    ::core::ptr::addr_of_mut!((*#layout).tag).write(#raw::#tag);
                }
                let #input = unsafe { #input.into_uninit().project(#pointer) };
                #continued
            }
        }
        serve::Mode::Sync => {
            let policy_codec =
                quote!(<<#schema as #core::route::Schema>::Body as #core::body::Policy>::Codec<'d>);
            match phase {
                Phase::Finished => {
                    let store = task_buffer_store(paths, spec, item);
                    quote! {
                        let mut #evidence = #core::life::Mode::body(#mode, #call);
                        let #value = #core::body::Body::admit(
                            unsafe { #vacant.project(#body) }, #ledger, &mut #evidence,
                        );
                        #core::body::credit::Evidence::build_ready(&mut #evidence);
                        ::core::mem::drop(#evidence);
                        #store
                    }
                }
                Phase::Open => {
                    let tag = body::tag(&format_ident!("{}BufferedOpen", item.prepared));
                    quote! {
                        let #pointer = #root_vacant.as_mut_ptr().cast::<Self::Incoming>();
                        let #layout = #pointer.cast::<#raw::Buffered<#head_type,
                            #core::body::Receiving<'d, #policy_codec>,
                        >>().as_ptr();
                        unsafe {
                            ::core::ptr::copy(#body.as_ptr(), ::core::ptr::addr_of_mut!((*#layout).body), 1);
                            ::core::ptr::addr_of_mut!((*#layout).head).write(#head);
                            ::core::ptr::addr_of_mut!((*#layout).tag).write(#raw::#tag);
                        }
                        ::core::mem::drop(#vacant);
                        ::core::mem::drop(unsafe { #root_vacant.assume_init() });
                        return Ok(());
                    }
                }
            }
        }
        serve::Mode::Duplex { .. } => {
            let tag = body::tag(&format_ident!("{}Duplex{suffix}", item.prepared));
            quote! {
                let #layout = #root_vacant.as_mut_ptr().cast::<#raw::Duplex<
                    #head_type, #core::o3::buffer::segments::Source<'d>,
                >>().as_ptr();
                unsafe {
                    ::core::ptr::copy(#body.as_ptr(), ::core::ptr::addr_of_mut!((*#layout).body), 1);
                    ::core::ptr::addr_of_mut!((*#layout).head).write(#head);
                    ::core::ptr::addr_of_mut!((*#layout).content_length).write(#length);
                    ::core::ptr::addr_of_mut!((*#layout).tag).write(#raw::#tag);
                }
                ::core::mem::drop(#vacant);
                let #input = unsafe { #root_vacant.assume_init() };
                if let Err(#code) = #native.queue_input(#key, #mode) {
                    #input.discard();
                    #native.reset(self.as_mut(), #key, #code, #mode);
                }
                return Ok(());
            }
        }
    }
}

fn task_guard(paths: &Paths, context: &handle::Context<'_, '_, '_>, h2: &Path) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let raw = Protocol::H2.raw(spec);
    let state = spec.state.ty();
    let [id_type, mode_type] = names.idents(["__ID", "__Mode"]);
    let admitted = names.lifetime("__guard_head");
    let failed_scope = names.lifetime("__guard_failed");
    let [
        input,
        root,
        pointer,
        layout,
        tag,
        head,
        body,
        vacant,
        native,
        mode,
        key,
        call,
        response,
        connection,
        target,
        result,
        staged,
        progress,
        error,
        code,
        report,
        this,
        length,
        accepted,
        head_output,
    ] = names.locals([
        "__input",
        "__root",
        "__pointer",
        "__layout",
        "__tag",
        "__head",
        "__body",
        "__vacant",
        "__native",
        "__mode",
        "__key",
        "__call",
        "__response",
        "__connection",
        "__target",
        "__result",
        "__staged",
        "__progress",
        "__error",
        "__code",
        "__report",
        "this",
        "__content_length",
        "__guard_staged",
        "__guard_response",
    ]);
    let [f_core, f_state] = ["core", "state"].map(crate::macros::tokens::local);
    let take = take_input(spec);
    let release_whole = task_release(paths, spec, h2);
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        let Some(guard) = handle::guard_type(&item.entry.guards) else {
            continue;
        };
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let projection = quote!(<#schema as #core::route::Schema>::Head);
        let method = item.entry.method.http_token(paths);
        let raw_head = quote!(#core::request::raw::Parsed<
            #core::request::Head<#http::field::metadata::section::storage::Bytes,
                <#schema as #core::route::Schema>::Frame>, #schema,
        >);
        let duplex = item.kind == spec::Kind::Duplex;
        let codec = body::codec(paths, &schema, item.kind, true);
        for phase in [Phase::Open, Phase::Finished] {
            let receiver = body::buffered_type(paths, &codec, matches!(phase, Phase::Finished));
            let variant = format_ident!(
                "{}Guarded{}",
                item.prepared,
                match phase {
                    Phase::Open => "Open",
                    Phase::Finished => "Finished",
                }
            );
            let layout_type = if duplex {
                quote!(#raw::GuardedDuplex<#raw_head, #core::o3::buffer::segments::Source<'d>>)
            } else {
                quote!(#raw::Guarded<#raw_head, #receiver>)
            };
            let length =
                duplex.then(|| quote!(let #length = unsafe { (*#layout).content_length };));
            let success = quote! {
                unsafe { #h2::server::task::commit_response(
                    #response, #staged, #head, #progress, #mode, #call,
                ) };
                return Ok(());
            };
            let failed = quote! {
                ::core::mem::drop(#head);
                match #progress {
                    ::core::ops::ControlFlow::Break(_) => ::core::mem::drop(#staged),
                    ::core::ops::ControlFlow::Continue(()) => ::core::mem::forget(#staged),
                }
                ::core::mem::drop(#response);
                let #code = #h2::server::task::PayloadError::Body(#core::body::Error::Credit(#error)).code();
                #native.reset(self.as_mut(), #key, #code, #mode);
                return Ok(());
            };
            let completed = guard_release(paths, spec, duplex, phase, &success, &failed);
            let rejected = guard_release(
                paths,
                spec,
                duplex,
                phase,
                &quote! {
                    #native.reset(self.as_mut(), #key, #code, #mode);
                    return Ok(());
                },
                &quote! {
                    let #code = #h2::server::task::PayloadError::Body(#core::body::Error::Credit(#error)).code();
                    #native.reset(self.as_mut(), #key, #code, #mode);
                    return Ok(());
                },
            );
            let continued = guard_continue(paths, context, item, phase, h2);
            arms.extend(quote! {
                #raw::AdmissionTag::#variant => {
                    #take
                    let #layout = #pointer.cast::<#layout_type>().as_ptr();
                    #length
                    let #this = self.as_ref().get_ref().#f_core.#f_state;
                    {
                        let Some((mut #response, #connection)) = #native.response_parts(#key) else {
                            let #code = #h2::frame::numbers::ErrorCode::EnhanceYourCalm;
                            #release_whole
                            #native.reset(self.as_mut(), #key, #code, #mode);
                            return Ok(());
                        };
                        let #target = unsafe { #h2::server::response::raw::destination(&mut #response) };
                        let #head = unsafe { ::core::ptr::addr_of!((*#layout).head).read() };
                        let #body = unsafe { ::core::ptr::NonNull::from(&mut (*#layout).body) };
                        let #vacant = #input.into_uninit();
                        let #head = #admitted: {
                            let #staged;
                            let #head_output;
                            let #result = #failed_scope: {
                                {
                                    let #result = #h2::server::task::Encoder::<_, _, #mode_type, _, _,
                                        #fiber::dope::manifold::network::listener::conn::Id<'d, #id_type>,
                                    >::new(#connection, #key, #target,
                                        #core::manifold::task::response::State::Complete(#core::life::Outcome::Rejected),
                                        #h2::server::task::ResponseCount::Settled, (), (),
                                    ).admit::<#schema, #guard, #state>(#head, &#method, #this);
                                    match #result {
                                        ::core::ops::ControlFlow::Continue(#head) => break #admitted #head,
                                        ::core::ops::ControlFlow::Break(#result) => match #result {
                                            Ok((#accepted, #head)) => {
                                                #staged = #accepted;
                                                #head_output = #head;
                                            },
                                            Err(#error) => break #failed_scope #error,
                                        },
                                    };
                                }
                                let #head = #head_output;
                                match #staged.connection.streams().headers().try_commit(#key) {
                                    Ok(#progress) => { #completed }
                                    Err(#error) => {
                                        ::core::mem::drop(#head);
                                        ::core::mem::drop(#staged);
                                        (#fiber::dope::core::BranchError::First(#error), #key)
                                    }
                                }
                            };
                            ::core::mem::drop(#response);
                            let (#error, #key) = #result;
                            let #code = match #error {
                                #fiber::dope::core::BranchError::First(#error) => #native.error(#key, #error, #mode, #report),
                                #fiber::dope::core::BranchError::Second(#code) => #code,
                            };
                            #rejected
                        };
                        ::core::mem::drop(#response);
                        let #head = <#projection as #core::request::raw::Read<#schema>>::project(#head);
                        #continued
                    }
                }
            });
        }
    }
    let stored = context
        .plan
        .entries
        .iter()
        .any(|item| item.kind != spec::Kind::Stream || !item.entry.guards.is_empty());
    let dispatch = if stored {
        quote! {
            let #tag = unsafe { #pointer.cast::<#raw::AdmissionTag>().as_ptr().read() };
            match #tag { #arms }
        }
    } else {
        quote!(match *unsafe { #pointer.as_ref() } {})
    };
    task_method(
        paths,
        spec,
        h2,
        "admit_incoming",
        &TokenStream::new(),
        &quote!(#h2::server::task::IncomingSlot<'_, Self::Incoming, #h2::server::task::Admission>),
        &TokenStream::new(),
        &quote! {
            let mut #root = #input.as_mut_ptr();
            let #key = unsafe { #root.as_ref() }.key();
            let #pointer = ::core::ptr::NonNull::from(unsafe { #root.as_mut() }.get_mut());
            let #call = #core::life::exchange::Id::new(#native.conn(), #key);
            #dispatch
        },
    )
}

fn task_emit(
    paths: &Paths,
    spec: &spec::Spec,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
    h2: &Path,
) -> TokenStream {
    let names = &spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let schema = item
        .entry
        .schema(paths, spec.state.ty(), &names.lifetime("env"));
    let codec = body::codec(paths, &schema, item.kind, false);
    let route = &item.entry.route;
    let state = spec.state.ty();
    let [
        head,
        value,
        error,
        code,
        response,
        response_vacant,
        native,
        key,
        writer,
        staged,
        place,
        target,
        this,
    ] = names.locals([
        "__head",
        "__value",
        "__error",
        "__code",
        "__response",
        "__response_vacant",
        "__native",
        "__key",
        "__writer",
        "__staged",
        "__place",
        "__target",
        "this",
    ]);
    let failed = names.lifetime("__dispatch_failed");
    let [f_core, f_state] = ["core", "state"].map(crate::macros::tokens::local);
    quote! {
        let #value = match #value.complete() {
            Ok(#value) => #value,
            Err(#error) => {
                let (#value, #error) = #error.into_parts();
                let #code = #h2::server::task::reject_code(
                    <#codec as #core::body::Buffered<'d>>::reject_buffered(&#error),
                );
                ::core::mem::drop(#head);
                ::core::mem::drop(#value);
                #response.discard();
                return #native.removed(self.as_mut(), #key, #fiber::dope::core::BranchError::Second(#code));
            }
        };
        let mut #response_vacant = #response.into_uninit();
        let #place = #response_vacant.as_mut_ptr();
        let #this = self.as_ref().get_ref().#f_core.#f_state;
        let (#error, #key) = #failed: {
            let #target;
            {
                let #writer = unsafe { #native.encoder(
                    &mut #response_vacant, #key,
                    #core::manifold::task::response::State::Complete(#core::life::Outcome::Completed),
                    #h2::server::task::ResponseCount::Pending, (), (),
                ) };
                match #writer.dispatch::<#route, #state>(#head, #value, #this) {
                    Ok((#staged, mut #head)) => {
                        #target = ::core::ptr::NonNull::from(#head.get_mut());
                        ::core::mem::drop(#head.into_uninit());
                        ::core::mem::forget(#staged);
                    }
                    Err(#error) => break #failed #error,
                };
            }
            unsafe { #place.as_ptr().cast::<u8>().write(#h2::server::task::response::raw::HEAD) };
            let #response = unsafe { #response_vacant.assume_init() };
            return unsafe { #native.head::<true, false>(self.as_mut(), #response, #place, #target) };
        };
        ::core::mem::drop(#response_vacant);
        #native.removed(self.as_mut(), #key, #error)
    }
}

fn task_response(paths: &Paths, context: &handle::Context<'_, '_, '_>, h2: &Path) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let incoming = Protocol::H2.name(spec);
    let raw = Protocol::H2.raw(spec);
    let state = spec.state.ty();
    let env = names.lifetime("env");
    let [id_type, origin, mode_type, fields_type, report_type] =
        names.idents(["__ID", "__Origin", "__Mode", "__Fields", "__Report"]);
    let [
        input,
        root,
        pointer,
        layout,
        head,
        body,
        value,
        ledger,
        native,
        response,
        key,
        call,
        evidence,
        root_vacant,
        length,
        session,
        view,
        error,
        this,
        ready,
        code,
    ] = names.locals([
        "__input",
        "__root",
        "__pointer",
        "__layout",
        "__head",
        "__body",
        "__value",
        "__ledger",
        "__native",
        "__response",
        "__key",
        "__call",
        "__evidence",
        "__root_vacant",
        "__content_length",
        "__session",
        "__view",
        "__error",
        "this",
        "__ready",
        "__code",
    ]);
    let [f_core, f_state] = ["core", "state"].map(crate::macros::tokens::local);
    let take = take_input(spec);
    let idle = quote! {
        ::core::mem::drop(#input.into_uninit());
        #core::manifold::schedule::ControlTurn::idle().apply(#response)
    };
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        let schema = item.entry.schema(paths, state, &env);
        let route = &item.entry.route;
        let projection = quote!(<#schema as #core::route::Schema>::Head);
        let policy = quote!(<#schema as #core::route::Schema>::Body);
        let codec = quote!(<#policy as #core::body::Policy>::Codec<'d>);
        let head_type = quote!(<#projection as #core::request::raw::Projection<#schema>>::Data<
            #http::field::metadata::section::storage::Bytes,
        >);
        if !item.entry.guards.is_empty() {
            let open = format_ident!("{}GuardedOpen", item.prepared);
            let finished = format_ident!("{}GuardedFinished", item.prepared);
            arms.extend(quote!(#incoming::#open { .. } | #incoming::#finished { .. } => { #idle }));
        }
        match &item.mode {
            serve::Mode::Sync => {
                let open = format_ident!("{}BufferedOpen", item.prepared);
                let finished = format_ident!("{}BufferedFinished", item.prepared);
                let ready_variant = format_ident!("{}BufferedReady", item.prepared);
                let emit = task_emit(paths, spec, item, h2);
                let finish =
                    body::buffered_finish(paths, spec, Protocol::H2, item, &quote!(&mut #evidence));
                arms.extend(quote! {
                    #incoming::#open { .. } => { #idle }
                    #incoming::#finished { .. } => {
                        #take
                        let mut #evidence = #core::life::Mode::body(#native.mode(), #call);
                        #finish
                        #core::body::credit::Evidence::build_ready(&mut #evidence);
                        ::core::mem::drop(#evidence);
                        ::core::mem::drop(#root_vacant);
                        #emit
                    }
                    #incoming::#ready_variant { .. } => {
                        #take
                        let #layout = #pointer.cast::<#raw::BufferedReady<#head_type,
                            #core::body::Body<'d, #codec>,
                        >>().as_ptr();
                        let (#head, #value) = unsafe {
                            (::core::ptr::addr_of!((*#layout).head).read(),
                             ::core::ptr::addr_of!((*#layout).body).read())
                        };
                        ::core::mem::drop(#input.into_uninit());
                        ::core::mem::drop(#root_vacant);
                        #emit
                    }
                });
            }
            serve::Mode::Fiber { .. } => {
                let open = format_ident!("{}ReceivingOpen", item.prepared);
                let finished = format_ident!("{}ReceivingFinished", item.prepared);
                arms.extend(
                    quote!(#incoming::#open { .. } | #incoming::#finished { .. } => { #idle }),
                );
            }
            serve::Mode::Duplex { family } => {
                let wrapped = context.plan.duplex.wrap(*family, true, quote!(#session));
                for phase in [Phase::Open, Phase::Finished] {
                    let finished = matches!(phase, Phase::Finished);
                    let variant = format_ident!(
                        "{}Duplex{}",
                        item.prepared,
                        if finished { "Finished" } else { "Open" }
                    );
                    let opened = if item.entry.upgrade {
                        quote! {
                            ::core::mem::drop(#head);
                            ::core::mem::drop(#body);
                            #native.status::<false>(self.as_mut(), #response.into_uninit(), #key,
                                #http::payload::response::status::Code::INTERNAL_SERVER_ERROR)
                        }
                    } else {
                        quote! {
                            if matches!(#length, Some(1..)) {
                                ::core::mem::drop(#head);
                                ::core::mem::drop(#body);
                                return #native.status::<false>(self.as_mut(), #response.into_uninit(), #key,
                                    #http::payload::response::status::Code::BAD_REQUEST);
                            }
                            let #this = self.as_ref().get_ref().#f_core.#f_state;
                            let #session = {
                                let #view = <#projection as #core::request::raw::Projection<#schema>>::borrow(&#head);
                                let #ready = <#policy as #core::body::Policy>::empty_at(&[]);
                                match <#schema as #core::route::Project>::try_view(&#view, #ready) {
                                    Ok(#view) => Ok(<#route as #core::duplex::Route<#env, #state>>::open(#view, #this)),
                                    Err(#error) => Err(<#schema as #core::route::Project>::reject(#error)),
                                }
                            };
                            ::core::mem::drop(#head);
                            match #session {
                                Ok(#session) => #native.open::<#finished>(
                                    self.as_mut(), #response.into_uninit(), #key, #wrapped, #body,
                                ),
                                Err(#error) => {
                                    let #code = #error.status();
                                    ::core::mem::drop(#body);
                                    #native.status::<false>(self.as_mut(), #response.into_uninit(), #key, #code)
                                }
                            }
                        }
                    };
                    arms.extend(quote! {
                        #incoming::#variant { .. } => {
                            #take
                            let #layout = #pointer.cast::<#raw::Duplex<
                                #head_type, #core::o3::buffer::segments::Source<'d>,
                            >>().as_ptr();
                            let (#head, #body, #length) = unsafe {
                                (::core::ptr::addr_of!((*#layout).head).read(),
                                 ::core::ptr::addr_of!((*#layout).body).read(), (*#layout).content_length)
                            };
                            ::core::mem::drop(#input.into_uninit());
                            ::core::mem::drop(#root_vacant);
                            #opened
                        }
                    });
                }
            }
            serve::Mode::Stream { .. } => {}
        }
    }
    let dispatch = if arms.is_empty() {
        quote!(match *unsafe { #pointer.as_ref() } {})
    } else {
        quote!(match unsafe { #pointer.as_mut() } { #arms })
    };
    quote! {
        fn respond_incoming<#origin, #mode_type, #fields_type, #report_type>(
            mut self: ::core::pin::Pin<&mut Self>,
            mut #input: #core::body::credit::Loan<
                #core::o3::mem::slot::Occupied<'_, #h2::server::task::IncomingSlot<'_, Self::Incoming>>,
                #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: &mut #h2::server::task::ResponseTurn<'_, 'd, #id_type, Self, #mode_type, #fields_type, #report_type>,
            #response: #h2::server::task::ResponseSlot<'_, 'd, Self::Duplex, Self::Fixed>,
        ) -> #core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
        where
            #origin: #core::body::credit::Origin,
            #mode_type: #h2::server::task::Transitions<#fiber::dope::manifold::network::listener::conn::Id<'d, #id_type>>,
            #fields_type: #http::field::metadata::section::rules::Policy,
            #report_type: #h2::server::app::Response<#fiber::dope::manifold::network::listener::conn::Id<'d, #id_type>>,
        {
            let mut #root = #input.as_mut_ptr();
            let #key = unsafe { #root.as_ref() }.key();
            let mut #pointer = ::core::ptr::NonNull::from(unsafe { #root.as_mut() }.get_mut());
            let #call = #core::life::exchange::Id::new(#native.conn(), #key);
            #dispatch
        }
    }
}

pub(in crate::app::serve::handle) fn sync(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, ()>],
    head_ident: &syn::Ident,
    h2: &Path,
    state_expr: &TokenStream,
) -> TokenStream {
    let begin = sync_begin(paths, spec, entries, head_ident, h2, state_expr);
    let push = sync_push(paths, spec, entries, h2);
    let finish = sync_finish(paths, spec, entries, h2);
    let respond = sync_respond(paths, spec, entries, h2, state_expr);
    quote!(#begin #push #finish #respond)
}

fn sync_take(spec: &spec::Spec) -> TokenStream {
    let names = &spec.state_generics;
    let [input, pointer, root_vacant] = names.locals(["__input", "__pointer", "__root_vacant"]);
    quote! {
        let mut #root_vacant = unsafe { #input.as_mut_ptr().as_ptr().read() }.into_uninit();
        let mut #input = unsafe { #input.project(#pointer) };
    }
}

fn sync_discard(
    paths: &Paths,
    spec: &spec::Spec,
    h2: &Path,
    terminal: &TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let [
        input,
        release,
        code,
        error,
        ledger,
        root_vacant,
        native,
        key,
    ] = spec.state_generics.locals([
        "__input",
        "__release",
        "__code",
        "__error",
        "__ledger",
        "__root_vacant",
        "__native",
        "__key",
    ]);
    quote! {
        let #code = match <Self::Incoming as #core::decode::incoming::Incoming>::release(#input) {
            Some(#release) => match #release.try_abandon(
                #ledger, &mut #core::body::credit::Disabled::new(),
            ) {
                Ok(()) => #code,
                Err(#error) => #h2::server::task::PayloadError::Body(
                    #core::body::Error::Credit(#error),
                ).code(),
            },
            None => #code,
        };
        ::core::mem::drop(#root_vacant);
        #native.reset(#key, #code);
        #terminal
    }
}

fn sync_value(
    paths: &Paths,
    spec: &spec::Spec,
    item: &serve::RouteSpec<'_, ()>,
    done: &TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let finish = body::buffered_finish(
        paths,
        spec,
        Protocol::H2Sync,
        item,
        &quote!(&mut #core::body::credit::Disabled::new()),
    );
    quote! {
        #finish
        #done
    }
}

fn sync_queue(
    paths: &Paths,
    spec: &spec::Spec,
    item: &serve::RouteSpec<'_, ()>,
    h2: &Path,
) -> TokenStream {
    let core = &paths.core;
    let [pointer, root_vacant, native, turn] =
        spec.state_generics
            .locals(["__pointer", "__root_vacant", "__native", "__turn"]);
    let stored = body::buffered_ready(paths, spec, Protocol::H2Sync, item, &quote!(#pointer));
    quote! {
        #stored
        let #turn = if #native.blocked() {
            #core::manifold::schedule::ControlTurn::blocked(#h2::conn::DataBlock::Egress)
        } else {
            #core::manifold::schedule::ControlTurn::progress(#core::manifold::schedule::WorkClass::Control)
        };
        #turn.apply(unsafe { #root_vacant.assume_init() });
        return;
    }
}

fn sync_emit(
    paths: &Paths,
    spec: &spec::Spec,
    item: &serve::RouteSpec<'_, ()>,
    h2: &Path,
    state_expr: &TokenStream,
) -> TokenStream {
    let names = &spec.state_generics;
    let core = &paths.core;
    let schema = item
        .entry
        .schema(paths, spec.state.ty(), &names.lifetime("env"));
    let route = &item.entry.route;
    let state = spec.state.ty();
    let codec = body::codec(paths, &schema, item.kind, false);
    let [
        head,
        value,
        error,
        code,
        root_vacant,
        root,
        target,
        writer,
        native,
        key,
        owner,
        report,
        staged,
        progress,
        entry,
    ] = names.locals([
        "__head",
        "__value",
        "__error",
        "__code",
        "__root_vacant",
        "__root",
        "__target",
        "__writer",
        "__native",
        "__key",
        "__owner",
        "__report",
        "__staged",
        "__progress",
        "__entry",
    ]);
    quote! {
        let #value = match #value.complete() {
            Ok(#value) => #value,
            Err(#error) => {
                let (#value, #error) = #error.into_parts();
                let #code = #h2::server::task::reject_code(
                    <#codec as #core::body::Buffered<'d>>::reject_buffered(&#error),
                );
                ::core::mem::drop(#head);
                ::core::mem::drop(#value);
                ::core::mem::drop(#root_vacant);
                return #h2::server::sync::removed::<Self, _, _>(
                    #native.connection(), #key,
                    #h2::server::sync::BranchError::Second(#code), #owner, #report,
                );
            }
        };
        let #root = #root_vacant.as_mut_ptr();
        let #target = unsafe { #h2::server::response::raw::destination(&mut #root_vacant) };
        let #writer = #h2::server::response::Encoder::<
            _, _, #core::life::mode::Disabled, _, _,
        >::new(
            #native.connection(), #key, #target,
            #core::manifold::task::response::State::Complete(#core::life::Outcome::Completed),
            #h2::server::response::Count::Pending, (), (),
        );
        let #error = match #writer.dispatch::<#route, #state>(#head, #value, #state_expr) {
            Ok((#staged, #head)) => match #staged.connection.streams().headers().try_commit(#key) {
                Ok(#progress) => {
                    ::core::mem::drop(#head.into_uninit());
                    unsafe { #root.as_ptr().cast::<u8>().write(#h2::server::sync::HEAD) };
                    let #entry = unsafe { #root_vacant.assume_init() };
                    ::core::mem::forget(#staged);
                    return unsafe {
                        #h2::server::sync::committed(
                            #native.connection(), #entry, #progress, #owner, #report,
                        )
                    };
                }
                Err(#error) => {
                    ::core::mem::drop(#head);
                    ::core::mem::drop(#staged);
                    #h2::server::sync::BranchError::First(#error)
                }
            },
            Err((#error, _)) => #error,
        };
        ::core::mem::drop(#root_vacant);
        #h2::server::sync::removed::<Self, _, _>(
            #native.connection(), #key, #error, #owner, #report,
        )
    }
}

fn sync_guard(
    paths: &Paths,
    spec: &spec::Spec,
    item: &serve::RouteSpec<'_, ()>,
    h2: &Path,
    state_expr: &TokenStream,
    phase: Phase,
) -> TokenStream {
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let raw = Protocol::H2Sync.raw(spec);
    let state = spec.state.ty();
    let schema = item.entry.schema(paths, state, &names.lifetime("env"));
    let projection = quote!(<#schema as #core::route::Schema>::Head);
    let policy = quote!(<#schema as #core::route::Schema>::Body);
    let codec = quote!(<#policy as #core::body::Policy>::Codec<'d>);
    let guard = handle::guard_type(&item.entry.guards);
    let method = item.entry.method.http_token(paths);
    let receiving = body::buffered_type(paths, &codec, matches!(phase, Phase::Finished));
    let receiver = match phase {
        Phase::Open => quote!(#core::body::Receiving),
        Phase::Finished => quote!(#core::body::Body),
    };
    let raw_head = quote!(#core::request::raw::Parsed<
        #core::request::Head<#http::field::metadata::section::storage::Bytes,
            <#schema as #core::route::Schema>::Frame>, #schema,
    >);
    let head_type = quote!(
        <#projection as #core::request::raw::Projection<#schema>>
            ::Data<#http::field::metadata::section::storage::Bytes>
    );
    let old = quote!(#raw::Guarded<#raw_head, #receiving>);
    let new = quote!(#raw::Buffered<#head_type, #receiving>);
    let tag = body::tag(&format_ident!(
        "{}Buffered{}",
        item.prepared,
        match phase {
            Phase::Open => "Open",
            Phase::Finished => "Finished",
        }
    ));
    let [
        input,
        vacant,
        pointer,
        layout,
        head,
        body,
        target,
        writer,
        result,
        staged,
        progress,
        release,
        ledger,
        native,
        key,
        code,
        error,
        root_vacant,
        owner,
        report,
    ] = names.locals([
        "__input",
        "__vacant",
        "__pointer",
        "__layout",
        "__head",
        "__body",
        "__target",
        "__writer",
        "__result",
        "__staged",
        "__progress",
        "__release",
        "__ledger",
        "__native",
        "__key",
        "__code",
        "__error",
        "__root_vacant",
        "__owner",
        "__report",
    ]);
    let continued = match phase {
        Phase::Open => quote! {
            ::core::mem::drop(#input.into_uninit());
            return #core::manifold::schedule::ControlTurn::idle()
                .apply(unsafe { #root_vacant.assume_init() });
        },
        Phase::Finished => {
            let emit = sync_emit(paths, spec, item, h2, state_expr);
            sync_value(paths, spec, item, &emit)
        }
    };
    quote! {
        const { assert!(::core::mem::offset_of!(#old, body) == ::core::mem::offset_of!(#new, body)); }
        let mut #vacant = #input.into_uninit();
        let #layout = #pointer.cast::<#old>().as_ptr();
        let (#head, #body) = unsafe {
            (::core::ptr::addr_of!((*#layout).head).read(),
             ::core::ptr::NonNull::from(&mut (*#layout).body))
        };
        let mut #target = ::core::mem::MaybeUninit::<#h2::server::response::Head<'d>>::uninit();
        let #writer = #h2::server::response::Encoder::<
            _, _, #core::life::mode::Disabled, _, _,
        >::new(
            #native.connection(), #key, #core::o3::mem::slot::Vacant::new(&mut #target),
            #core::manifold::task::response::State::Complete(#core::life::Outcome::Rejected),
            #h2::server::response::Count::Pending, (), (),
        );
        match #writer.admit::<#schema, #guard, #state>(#head, &#method, #state_expr) {
            ::core::ops::ControlFlow::Continue(#head) => {
                let #head = <#projection as #core::request::raw::Read<#schema>>::project(#head);
                let #layout = #pointer.cast::<#new>().as_ptr();
                unsafe {
                    ::core::ptr::addr_of_mut!((*#layout).head).write(#head);
                    ::core::ptr::addr_of_mut!((*#layout).tag).write(#raw::#tag);
                }
                let #input = unsafe { #vacant.project(#pointer) };
                #continued
            }
            ::core::ops::ControlFlow::Break(#result) => {
                let #error = match #result {
                    Ok((#staged, #head)) => match #staged.connection.streams().headers().try_commit(#key) {
                        Ok(#progress) => {
                            let #release = #receiver::release(unsafe { #vacant.project(#body) });
                            if let Err(#error) = #release.try_abandon(
                                #ledger, &mut #core::body::credit::Disabled::new(),
                            ) {
                                ::core::mem::drop(#head);
                                match #progress {
                                    ::core::ops::ControlFlow::Continue(()) => ::core::mem::forget(#staged),
                                    ::core::ops::ControlFlow::Break(_) => ::core::mem::drop(#staged),
                                }
                                ::core::mem::drop(#root_vacant);
                                #native.reset(#key, #h2::server::task::PayloadError::Body(
                                    #core::body::Error::Credit(#error),
                                ).code());
                                return #core::manifold::schedule::ControlTurn::idle();
                            }
                            if let Err(#code) = #h2::server::sync::guarded::<Self>(
                                Some(#root_vacant), #staged, #head, #progress,
                            ) {
                                #native.reset(#key, #code);
                            }
                            return #core::manifold::schedule::ControlTurn::idle();
                        }
                        Err(#error) => {
                            ::core::mem::drop(#head);
                            ::core::mem::drop(#staged);
                            #h2::server::sync::BranchError::First(#error)
                        }
                    },
                    Err((#error, _)) => #error,
                };
                let #code = #h2::server::sync::response(#error, #owner, #report);
                let #release = #receiver::release(unsafe { #vacant.project(#body) });
                let #code = match #release.try_abandon(
                    #ledger, &mut #core::body::credit::Disabled::new(),
                ) {
                    Ok(()) => #code,
                    Err(#error) => #h2::server::task::PayloadError::Body(
                        #core::body::Error::Credit(#error),
                    ).code(),
                };
                ::core::mem::drop(#root_vacant);
                #native.reset(#key, #code);
                return #core::manifold::schedule::ControlTurn::idle();
            }
        }
    }
}

fn sync_store(
    paths: &Paths,
    spec: &spec::Spec,
    item: &serve::RouteSpec<'_, ()>,
    h2: &Path,
    guarded: bool,
) -> TokenStream {
    let names = &spec.state_generics;
    let core = &paths.core;
    let [
        input,
        selected,
        root_vacant,
        root,
        pointer,
        vacant,
        head,
        native,
        key,
        start,
        track,
        error,
    ] = names.locals([
        "__input",
        "__selected",
        "__root_vacant",
        "__root",
        "__pointer",
        "__vacant",
        "__head",
        "__native",
        "__key",
        "__start",
        "__track",
        "__error",
    ]);
    let parked = quote! {
        ::core::mem::drop(#input.into_uninit());
        ::core::mem::drop(unsafe { #root_vacant.assume_init() });
        return;
    };
    let guard_wait = quote! {
        ::core::mem::drop(#input.into_uninit());
        #core::manifold::schedule::ControlTurn::blocked(#h2::conn::DataBlock::Egress)
            .apply(unsafe { #root_vacant.assume_init() });
        return;
    };
    let queued = sync_queue(paths, spec, item, h2);
    let completed = sync_value(paths, spec, item, &queued);
    let open = body::initialize(
        paths,
        spec,
        Protocol::H2Sync,
        item,
        guarded,
        false,
        if guarded { &guard_wait } else { &parked },
        &quote!(match #error {}),
    );
    let finished = body::initialize(
        paths,
        spec,
        Protocol::H2Sync,
        item,
        guarded,
        true,
        if guarded { &guard_wait } else { &completed },
        &quote!(match #error {}),
    );
    quote! {
        let #selected = unsafe { #input.as_mut_ptr().as_mut().take() };
        let Some(#root_vacant) = #selected else {
            ::core::mem::drop(#input);
            ::core::mem::drop(#head);
            #native.reset(#key, #h2::frame::numbers::ErrorCode::EnhanceYourCalm);
            return;
        };
        let mut #root_vacant = #root_vacant.into_inner();
        let #root = #root_vacant.as_mut_ptr();
        let #pointer = unsafe { #h2::server::sync::book::raw::input_ptr(#root) };
        let mut #vacant = unsafe {
            #input.into_uninit().project(#pointer.cast::<::core::mem::MaybeUninit<Self::Incoming>>())
        };
        unsafe { #root.as_ptr().cast::<u8>().write(#h2::server::sync::INPUT) };
        match #start {
            #core::body::admit::Start::Open(#track) => { #open }
            #core::body::admit::Start::Finished(#track) => { #finished }
        }
    }
}

fn sync_begin(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, ()>],
    head_ident: &syn::Ident,
    h2: &Path,
    state_expr: &TokenStream,
) -> TokenStream {
    let names = &spec.state_generics;
    let core = &paths.core;
    let state = spec.state.ty();
    let [origin, owner_type, report_type] = names.idents(["__Origin", "__Owner", "__Report"]);
    let [
        head,
        length,
        input,
        ledger,
        native,
        key,
        boundary,
        owner,
        report,
        start,
        error,
        code,
        target,
        writer,
        result,
        staged,
        progress,
        selected,
        vacant,
    ] = names.locals([
        "__head",
        "__content_length",
        "__input",
        "__ledger",
        "__native",
        "__key",
        "__boundary",
        "__owner",
        "__report",
        "__start",
        "__error",
        "__code",
        "__target",
        "__writer",
        "__result",
        "__staged",
        "__progress",
        "__selected",
        "__vacant",
    ]);
    let mut arms = TokenStream::new();
    for item in entries {
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let route = &item.entry.route;
        let variant = &item.prepared;
        let projection = quote!(<#schema as #core::route::Schema>::Head);
        let method = item.entry.method.http_token(paths);
        let guard = handle::guard_type(&item.entry.guards).map(|guard| {
            let deferred = sync_store(paths, spec, item, h2, true);
            quote! {
                if #native.blocked() || !#native.headers_ready() { #deferred }
                let mut #target = ::core::mem::MaybeUninit::<#h2::server::response::Head<'d>>::uninit();
                let #writer = #h2::server::response::Encoder::<
                    _, _, #core::life::mode::Disabled, _, _,
                >::new(
                    #native.connection(), #key, #core::o3::mem::slot::Vacant::new(&mut #target),
                    #core::manifold::task::response::State::Complete(#core::life::Outcome::Rejected),
                    #h2::server::response::Count::Pending, (), (),
                );
                let #head = match #writer.admit::<#schema, #guard, #state>(#head, &#method, #state_expr) {
                    ::core::ops::ControlFlow::Continue(#head) =>
                        <#projection as #core::request::raw::Read<#schema>>::project(#head),
                    ::core::ops::ControlFlow::Break(#result) => {
                        let #error = match #result {
                            Ok((#staged, #head)) => match #staged.connection.streams().headers().try_commit(#key) {
                                Ok(#progress) => {
                                    let #selected = unsafe { #input.as_mut_ptr().as_mut().take() };
                                    ::core::mem::drop(#input.into_uninit());
                                    let #vacant = match #selected {
                                        Some(#vacant) => Some(#vacant.into_inner()),
                                        None => None,
                                    };
                                    if let Err(#code) = #h2::server::sync::guarded::<Self>(
                                        #vacant, #staged, #head, #progress,
                                    ) {
                                        #native.reset(#key, #code);
                                    }
                                    return;
                                }
                                Err(#error) => {
                                    ::core::mem::drop(#head);
                                    ::core::mem::drop(#staged);
                                    #h2::server::sync::BranchError::First(#error)
                                }
                            },
                            Err((#error, _)) => #error,
                        };
                        ::core::mem::drop(#input);
                        let #code = #h2::server::sync::response(#error, #owner, #report);
                        #native.reset(#key, #code);
                        return;
                    }
                };
            }
        });
        let store = sync_store(paths, spec, item, h2, false);
        arms.extend(quote! {
            #head_ident::#variant(#head, #length) => {
                let #start = match #core::body::admit::Plan::new(
                    <#schema as #core::route::Schema>::BODY_RETENTION,
                    <#route>::MAX_BODY,
                    #core::body::admit::Length::from_option(#length),
                ).try_start(#native.limits().max_request_body_bytes, #boundary) {
                    Ok(#start) => #start,
                    Err(#error) => {
                        ::core::mem::drop(#input);
                        ::core::mem::drop(#head);
                        #native.reset(#key, #h2::server::task::PayloadError::Body(#error).code());
                        return;
                    }
                };
                #guard
                #store
            }
        });
    }
    quote! {
        fn begin<
            #origin: #core::body::credit::Origin,
            #owner_type: Copy,
            #report_type: #h2::server::app::Diagnostic<::core::convert::Infallible, #owner_type>,
        >(
            &self, #head: Self::Head,
            mut #input: #core::body::credit::Loan<
                #core::o3::mem::slot::Occupied<'_, Option<#h2::server::sync::InputVacant<'_, 'd, Self>>>,
                #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: &mut #h2::server::sync::Input<'_, 'd, Self, #origin>,
            #key: #h2::stream::Key,
            #boundary: #core::manifold::stream::Boundary,
            #owner: #owner_type,
            #report: &mut #report_type,
        ) {
            match #head { #arms }
        }
    }
}

fn sync_close(
    paths: &Paths,
    spec: &spec::Spec,
    item: &serve::RouteSpec<'_, ()>,
    h2: &Path,
    guarded: bool,
) -> TokenStream {
    let names = &spec.state_generics;
    let core = &paths.core;
    let [input, root_vacant, native, turn, code, error] = names.locals([
        "__input",
        "__root_vacant",
        "__native",
        "__turn",
        "__code",
        "__error",
    ]);
    let completed = if guarded {
        quote! {
            ::core::mem::drop(#input.into_uninit());
            let #turn = if #native.blocked() {
                #core::manifold::schedule::ControlTurn::blocked(#h2::conn::DataBlock::Egress)
            } else {
                #core::manifold::schedule::ControlTurn::progress(#core::manifold::schedule::WorkClass::Control)
            };
            #turn.apply(unsafe { #root_vacant.assume_init() });
            return;
        }
    } else {
        let queue = sync_queue(paths, spec, item, h2);
        sync_value(paths, spec, item, &queue)
    };
    let discard = sync_discard(paths, spec, h2, &quote!(return;));
    let failed = quote! {
        let #code = #h2::server::task::PayloadError::Body(#error).code();
        #discard
    };
    body::close(
        paths,
        spec,
        Protocol::H2Sync,
        item,
        guarded,
        &sync_take(spec),
        &completed,
        &failed,
    )
}

fn sync_push(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, ()>],
    h2: &Path,
) -> TokenStream {
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let raw = Protocol::H2Sync.raw(spec);
    let incoming = Protocol::H2Sync.name(spec);
    let [origin, owner_type, report_type] = names.idents(["__Origin", "__Owner", "__Report"]);
    let [
        input,
        entry,
        pointer,
        layout,
        body,
        loan,
        ledger,
        native,
        key,
        data,
        boundary,
        source,
        permit,
        max,
        limits,
        code,
        error,
        rejected,
    ] = names.locals([
        "__input",
        "__entry",
        "__pointer",
        "__layout",
        "__body",
        "__loan",
        "__ledger",
        "__native",
        "__key",
        "__data",
        "__boundary",
        "__source",
        "__permit",
        "__max",
        "__limits",
        "__code",
        "__error",
        "__rejected",
    ]);
    let mut arms = TokenStream::new();
    for item in entries {
        let schema = item
            .entry
            .schema(paths, spec.state.ty(), &names.lifetime("env"));
        let policy = quote!(<#schema as #core::route::Schema>::Body);
        let codec = quote!(<#policy as #core::body::Policy>::Codec<'d>);
        for guarded in [false, true] {
            if guarded && item.entry.guards.is_empty() {
                continue;
            }
            let family = if guarded { "Guarded" } else { "Buffered" };
            let open = format_ident!("{}{family}Open", item.prepared);
            let finished = format_ident!("{}{family}Finished", item.prepared);
            let head_type = if guarded {
                quote!(#core::request::raw::Parsed<
                    #core::request::Head<#http::field::metadata::section::storage::Bytes,
                        <#schema as #core::route::Schema>::Frame>, #schema,
                >)
            } else {
                quote!(
                    <<#schema as #core::route::Schema>::Head as #core::request::raw::Projection<#schema>>
                        ::Data<#http::field::metadata::section::storage::Bytes>
                )
            };
            let receiving = quote!(#core::body::Receiving<'d, #codec>);
            let layout_type = if guarded {
                quote!(#raw::Guarded<#head_type, #receiving>)
            } else {
                quote!(#raw::Buffered<#head_type, #receiving>)
            };
            let close = sync_close(paths, spec, item, h2, guarded);
            arms.extend(quote! {
                #incoming::#open { .. } => {
                    let #layout = #pointer.cast::<#layout_type>().as_ptr();
                    let #body = unsafe { ::core::ptr::NonNull::from(&mut (*#layout).body) };
                    let #max = unsafe { #body.as_ref() }.max_body();
                    let #limits = #native.limits();
                    let (#source, #permit) = #core::manifold::stream::Payload::into_parts(#data);
                    let mut #loan = unsafe { #input.reborrow().project(#body) };
                    match #core::body::Receiving::join(
                        &mut #loan, #ledger, &mut #core::body::credit::Disabled::new(),
                        #source, #limits.request(#max), #limits.connection(),
                    ) {
                        Ok(()) => {
                            ::core::mem::drop(#permit);
                            if matches!(#boundary, #core::manifold::stream::Boundary::End) {
                                #close
                            } else {
                                ::core::mem::drop(#input.into_uninit());
                                return;
                            }
                        }
                        Err(#core::body::PushError::Body(#error)) => {
                            ::core::mem::drop(#permit);
                            #h2::server::task::PayloadError::Body(#error).code()
                        }
                        Err(#core::body::PushError::Codec(#rejected)) => {
                            let (#source, #error) = #rejected.into_parts();
                            let #code = #h2::server::task::reject_code(
                                <#codec as #core::body::Codec<'d>>::reject_join(&#error),
                            );
                            ::core::mem::drop(#source);
                            ::core::mem::drop(#permit);
                            ::core::mem::drop(#error);
                            #code
                        }
                    }
                }
                #incoming::#finished { .. } => {
                    #data.discard();
                    #h2::server::task::PayloadError::Body(#core::body::Error::InputFinished).code()
                }
            });
        }
        let ready = format_ident!("{}BufferedReady", item.prepared);
        arms.extend(quote! {
            #incoming::#ready { .. } => {
                #data.discard();
                ::core::mem::drop(#input.into_uninit());
                return;
            }
        });
    }
    let execute = if arms.is_empty() {
        quote!(match *unsafe { #pointer.as_ref() } {})
    } else {
        quote!(match unsafe { #pointer.as_mut() } { #arms })
    };
    quote! {
        fn push<
            #origin: #core::body::credit::Origin,
            #owner_type: Copy,
            #report_type: #h2::server::app::Diagnostic<::core::convert::Infallible, #owner_type>,
        >(
            &self,
            mut #input: #core::body::credit::Loan<
                #core::o3::mem::slot::Occupied<'_, #h2::server::sync::InputSlot<'_, 'd, Self>>,
                #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: &mut #h2::server::sync::Input<'_, 'd, Self, #origin>,
            #data: #h2::conn::event::DataPayload<'d>,
            #boundary: #core::manifold::stream::Boundary,
            _: #owner_type, _: &mut #report_type,
        ) {
            let #entry = unsafe { #input.as_mut_ptr().as_mut() };
            let #key = #entry.key();
            let mut #pointer = match #entry.get_mut() {
                #h2::server::sync::Phase::Input(#input) => ::core::ptr::NonNull::from(#input),
                #h2::server::sync::Phase::Status(_)
                | #h2::server::sync::Phase::Head(_)
                | #h2::server::sync::Phase::Body(_) => {
                    #data.discard();
                    ::core::mem::drop(#input.into_uninit());
                    return;
                }
            };
            let #code = #execute;
            let #code = match #native.discard(#input, #ledger) {
                Ok(()) => #code,
                Err(#error) => #error.code(),
            };
            #native.reset(#key, #code);
        }
    }
}

fn sync_finish(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, ()>],
    h2: &Path,
) -> TokenStream {
    let names = &spec.state_generics;
    let core = &paths.core;
    let incoming = Protocol::H2Sync.name(spec);
    let [origin, owner_type, report_type] = names.idents(["__Origin", "__Owner", "__Report"]);
    let [input, entry, pointer, ledger, native, key] = names.locals([
        "__input",
        "__entry",
        "__pointer",
        "__ledger",
        "__native",
        "__key",
    ]);
    let mut arms = TokenStream::new();
    for item in entries {
        let open = format_ident!("{}BufferedOpen", item.prepared);
        let finished = format_ident!("{}BufferedFinished", item.prepared);
        let ready = format_ident!("{}BufferedReady", item.prepared);
        let close = sync_close(paths, spec, item, h2, false);
        arms.extend(quote! {
            #incoming::#open { .. } => { #close }
            #incoming::#finished { .. } | #incoming::#ready { .. } => {
                ::core::mem::drop(#input.into_uninit());
            }
        });
        if !item.entry.guards.is_empty() {
            let open = format_ident!("{}GuardedOpen", item.prepared);
            let finished = format_ident!("{}GuardedFinished", item.prepared);
            let close = sync_close(paths, spec, item, h2, true);
            arms.extend(quote! {
                #incoming::#open { .. } => { #close }
                #incoming::#finished { .. } => { ::core::mem::drop(#input.into_uninit()); }
            });
        }
    }
    let execute = if arms.is_empty() {
        quote!(match *unsafe { #pointer.as_ref() } {})
    } else {
        quote!(match unsafe { #pointer.as_mut() } { #arms })
    };
    quote! {
        fn finish<
            #origin: #core::body::credit::Origin,
            #owner_type: Copy,
            #report_type: #h2::server::app::Diagnostic<::core::convert::Infallible, #owner_type>,
        >(
            &self,
            mut #input: #core::body::credit::Loan<
                #core::o3::mem::slot::Occupied<'_, #h2::server::sync::InputSlot<'_, 'd, Self>>,
                #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: &mut #h2::server::sync::Input<'_, 'd, Self, #origin>,
            _: #owner_type, _: &mut #report_type,
        ) {
            let #entry = unsafe { #input.as_mut_ptr().as_mut() };
            let #key = #entry.key();
            let mut #pointer = match #entry.get_mut() {
                #h2::server::sync::Phase::Input(#input) => ::core::ptr::NonNull::from(#input),
                #h2::server::sync::Phase::Status(_)
                | #h2::server::sync::Phase::Head(_)
                | #h2::server::sync::Phase::Body(_) => {
                    ::core::mem::drop(#input.into_uninit());
                    return;
                }
            };
            #execute
        }
    }
}

fn sync_respond(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, ()>],
    h2: &Path,
    state_expr: &TokenStream,
) -> TokenStream {
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let incoming = Protocol::H2Sync.name(spec);
    let raw = Protocol::H2Sync.raw(spec);
    let [origin, owner_type, report_type] = names.idents(["__Origin", "__Owner", "__Report"]);
    let [
        input,
        root,
        entry,
        pointer,
        layout,
        head,
        value,
        ledger,
        native,
        key,
        owner,
        report,
    ] = names.locals([
        "__input",
        "__root",
        "__entry",
        "__pointer",
        "__layout",
        "__head",
        "__value",
        "__ledger",
        "__native",
        "__key",
        "__owner",
        "__report",
    ]);
    let take = sync_take(spec);
    let idle = quote! {
        let #entry = unsafe { #input.as_mut_ptr().as_ptr().read() };
        ::core::mem::drop(#input.into_uninit());
        return #core::manifold::schedule::ControlTurn::idle().apply(#entry);
    };
    let gated = quote! {
        if #native.blocked() || !#native.headers_ready() {
            let #entry = unsafe { #input.as_mut_ptr().as_ptr().read() };
            ::core::mem::drop(#input.into_uninit());
            return #core::manifold::schedule::ControlTurn::blocked(
                #h2::conn::DataBlock::Egress,
            ).apply(#entry);
        }
    };
    let mut arms = TokenStream::new();
    for item in entries {
        let schema = item
            .entry
            .schema(paths, spec.state.ty(), &names.lifetime("env"));
        let policy = quote!(<#schema as #core::route::Schema>::Body);
        let codec = quote!(<#policy as #core::body::Policy>::Codec<'d>);
        let head_type = quote!(
            <<#schema as #core::route::Schema>::Head as #core::request::raw::Projection<#schema>>
                ::Data<#http::field::metadata::section::storage::Bytes>
        );
        let open = format_ident!("{}BufferedOpen", item.prepared);
        let finished = format_ident!("{}BufferedFinished", item.prepared);
        let ready = format_ident!("{}BufferedReady", item.prepared);
        let emit = sync_emit(paths, spec, item, h2, state_expr);
        let completed = sync_value(paths, spec, item, &emit);
        arms.extend(quote! {
            #incoming::#open { .. } => { #idle }
            #incoming::#finished { .. } => { #gated #take #completed }
            #incoming::#ready { .. } => {
                #gated
                #take
                let #layout = #pointer.cast::<#raw::BufferedReady<
                    #head_type, #core::body::Body<'d, #codec>,
                >>().as_ptr();
                let (#head, #value) = unsafe {
                    (::core::ptr::addr_of!((*#layout).head).read(),
                     ::core::ptr::addr_of!((*#layout).body).read())
                };
                ::core::mem::drop(#input.into_uninit());
                #emit
            }
        });
        if !item.entry.guards.is_empty() {
            for phase in [Phase::Open, Phase::Finished] {
                let variant = format_ident!(
                    "{}Guarded{}",
                    item.prepared,
                    match phase {
                        Phase::Open => "Open",
                        Phase::Finished => "Finished",
                    }
                );
                let guarded = sync_guard(paths, spec, item, h2, state_expr, phase);
                arms.extend(quote! {
                    #incoming::#variant { .. } => { #gated #take #guarded }
                });
            }
        }
    }
    let execute = if arms.is_empty() {
        quote!(match *unsafe { #pointer.as_ref() } {})
    } else {
        quote!(match unsafe { #pointer.as_mut() } { #arms })
    };
    quote! {
        fn respond<
            #origin: #core::body::credit::Origin,
            #owner_type: Copy,
            #report_type: #h2::server::app::Diagnostic<::core::convert::Infallible, #owner_type>,
        >(
            &self,
            mut #input: #core::body::credit::Loan<
                #core::o3::mem::slot::Occupied<'_, #h2::server::sync::InputSlot<'_, 'd, Self>>,
                #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #native: &mut #h2::server::sync::Input<'_, 'd, Self, #origin>,
            #owner: #owner_type,
            #report: &mut #report_type,
        ) -> #core::manifold::schedule::ControlTurn<#h2::conn::DataBlock> {
            let mut #root = #input.as_mut_ptr();
            let #entry = unsafe { #root.as_mut() };
            let #key = #entry.key();
            let mut #pointer = match #entry.get_mut() {
                #h2::server::sync::Phase::Input(#input) => ::core::ptr::NonNull::from(#input),
                #h2::server::sync::Phase::Status(_)
                | #h2::server::sync::Phase::Head(_)
                | #h2::server::sync::Phase::Body(_) => {
                    ::core::mem::drop(#input.into_uninit());
                    return #core::manifold::schedule::ControlTurn::idle();
                }
            };
            #execute
        }
    }
}
