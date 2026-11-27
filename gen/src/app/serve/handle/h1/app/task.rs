use proc_macro2::TokenStream;
use quote::quote;

use crate::runtime::paths::Paths;

pub(super) fn park(
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    key: TokenStream,
) -> TokenStream {
    let active = context.plan.spec.state_generics.local("active");
    if plan.streaming {
        let ty = &plan.state.active;
        quote!(*#active = #ty::Task { key: #key };)
    } else {
        quote!(*#active = Some(#key);)
    }
}

pub(super) fn clear_active(
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
) -> TokenStream {
    let active = context.plan.spec.state_generics.local("active");
    if plan.streaming {
        let ty = &plan.state.active;
        quote!(*#active = #ty::Idle;)
    } else {
        quote!(*#active = None;)
    }
}

pub(super) fn pending_fields(
    paths: &Paths,
    names: &crate::types::Generics,
    initialized: bool,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let [active, active_tag, pending_slot, value] =
        names.locals(["active", "active_tag", "pending_slot", "value"]);
    let claim = initialized.then(|| {
        quote! {
            *#active_tag = 1;
            let #value = unsafe {
                #http::o3::mem::slot::Vacant::new(#pending_slot).assume_init()
            };
        }
    });
    quote! {
        let (#active_tag, #pending_slot) = unsafe {
            #h1::session::raw::pending(&mut *#active)
        };
        #claim
    }
}

pub(super) fn borrow_member(
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    idle: TokenStream,
    failed: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let [active, task_key, tasks, member] = names.locals(["active", "task_key", "tasks", "member"]);
    let key = if plan.streaming {
        let ty = &plan.state.active;
        quote! {
            let #task_key = match &*#active {
                #ty::Idle => { #idle }
                #ty::Task { key } | #ty::Pending { key, .. } => key,
            };
        }
    } else {
        quote!(let Some(#task_key) = #active.as_ref() else { #idle };)
    };
    quote! {
        #key
        let Some(mut #member) = #tasks.entry(#task_key) else { #failed };
    }
}

pub(super) fn pending_type(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
) -> TokenStream {
    let fiber = &paths.fiber;
    let core = &paths.core;
    let h1 = &paths.h1;
    let names = &context.plan.spec.state_generics;
    let mode = names.ident("__M");
    let id = names.ident("__ID");
    let bound = &plan.egress_bound;
    quote!((
        #fiber::dope::manifold::network::connection::egress::NonEmpty<
            #h1::server::payload::Frame<'d>, #bound
        >,
        <#mode as #core::life::sequence::Mode<
            #fiber::dope::manifold::network::listener::conn::Id<'d, #id>
        >>::TransportTag,
    ))
}

pub(super) fn ready(
    paths: &Paths,
    names: &crate::types::Generics,
    fresh: bool,
    slots: usize,
) -> TokenStream {
    let core = &paths.core;
    let [lifecycle, exchange, observer] = names.locals(["lifecycle", "exchange", "observer"]);
    let event = fresh.then(|| {
        quote! {
            #core::life::Mode::observe(
                #lifecycle, #core::life::Event::TaskPollReady(#exchange),
            );
        }
    });
    let audit = (!fresh || slots != 0).then(|| {
        quote! {
            if let Some(#observer) = #core::life::Mode::observer(#lifecycle) {
                #core::life::Observer::audit(
                    #observer, #exchange.connection(),
                    #core::life::audit::Snapshot::default().task_slots(#slots),
                );
            }
        }
    });
    quote!(#event #audit)
}

pub(super) fn response_arm(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    task: crate::app::serve::Task<'_, '_>,
    stored: bool,
    emit: TokenStream,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let h1 = &paths.h1;
    let phase = crate::app::serve::flat::name(spec, false);
    let projection = quote::format_ident!("{}Projection", phase);
    let future = task.phase("Future");
    let head = task.phase("Head");
    let [
        child,
        id,
        response,
        completed,
        parent,
        member,
        lifecycle,
        exchange,
        poll_future,
        ctx,
        driver,
        cx,
        native_slot,
        native,
        cause,
        quotas,
        deferred,
        deferred_action,
    ] = names.locals([
        "child",
        "id",
        "response",
        "completed",
        "parent",
        "member",
        "lifecycle",
        "exchange",
        "poll_future",
        "ctx",
        "driver",
        "cx",
        "native_slot",
        "native",
        "cause",
        "quotas",
        "deferred",
        "deferred_action",
    ]);
    let mode = names.ident("__M");
    let activation = names.ident("__ACTIVATE_ONLY");
    let clear = clear_active(context, plan);
    let credit = task.quota().map(|index| quote!(#quotas[#index] += 1;));
    let staged = ready(paths, names, !stored, 1);
    let rejected = ready(paths, names, !stored, 0);
    let failed_drop = if stored {
        quote!(#member.discard();)
    } else {
        quote! {
            drop(#completed);
            unsafe { #member.discard_uninit(); }
        }
    };
    let stash = (!stored).then(|| {
        quote! {
            unsafe {
                ::core::ptr::write(#parent.as_ptr(), #phase::#head {
                    completed: #completed, id: #id, response: #response,
                });
            }
        }
    });
    let admitted = names.local("admitted");
    let reserved = names.lifetime("reserved");
    let reserve = quote! {
        let mut #native_slot = ::core::mem::MaybeUninit::uninit();
        let #native = #reserved: {
            let #cause = {
                let #admitted = #ctx.try_output(#driver, &mut #native_slot);
                match #admitted {
                    Ok(#native) => break #reserved #native,
                    Err(#cause) => #cause,
                }
            };
            match #cause {
                #fiber::dope::manifold::network::listener::conn::write::error::Admission::Deferred(_) => {
                    #stash
                    #staged
                    return ::core::ops::ControlFlow::Break(());
                }
                #fiber::dope::manifold::network::listener::conn::write::error::Admission::Closed => {
                    #failed_drop
                    #clear
                    #credit
                    if matches!(*#deferred, #h1::wire::head::Connection::Close) {
                        #ctx.close_after();
                    }
                    #rejected
                    #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
                    return ::core::ops::ControlFlow::Break(());
                }
                #fiber::dope::manifold::network::listener::conn::write::error::Admission::Rejected(#cause) => {
                    #failed_drop
                    #clear
                    #credit
                    #ctx.reject_write(
                        #fiber::dope::manifold::network::listener::conn::write::body::Failure::Capacity(#cause),
                    );
                    #rejected
                    #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
                    return ::core::ops::ControlFlow::Break(());
                }
            }
        };
    };
    if stored {
        quote! {
            #projection::#head { completed: #completed, id: #id, response: #response } => {
                if !#activation && #deferred_action.is_some() {
                    return ::core::ops::ControlFlow::Continue(());
                }
                let #id = *#id;
                let #response = *#response;
                if !#poll_future
                    && #ctx.pending_output() ==
                        #fiber::dope::manifold::network::connection::egress::Pending::Present
                {
                    return ::core::ops::ControlFlow::Break(());
                }
                #reserve
                let #completed = unsafe { ::core::ptr::read(#completed) };
                #emit
            }
        }
    } else {
        quote! {
            #projection::#future { future: mut #child, id: #id, response: #response } => {
                if !#activation && #deferred_action.is_some() {
                    return ::core::ops::ControlFlow::Continue(());
                }
                let #id = *#id;
                let #response = *#response;
                if !#poll_future {
                        return ::core::ops::ControlFlow::Break(());
                }
                if <#mode as #core::life::Mode<_, u64>>::ENABLED
                    && #ctx.work().remaining() == 0
                {
                        #ctx.wake_target().wake();
                    return ::core::ops::ControlFlow::Break(());
                }
                let #completed = {
                    let mut #cx = ::core::pin::pin!(
                        #fiber::dope_fiber::context::Context::new(
                            #ctx.wake_target(), #ctx.work(), #driver,
                        )
                    );
                    unsafe {
                        #fiber::dope_fiber::context::raw::Live::new(#child.as_mut())
                    }.poll(#cx.as_mut())
                };
                let ::core::task::Poll::Ready(#completed) = #completed else {
                        #core::life::Mode::observe(
                        #lifecycle, #core::life::Event::TaskPollPending(#exchange),
                    );
                    return ::core::ops::ControlFlow::Break(());
                };
                unsafe { ::core::ptr::drop_in_place(#child.get_unchecked_mut()); }
                #reserve
                #emit
            }
        }
    }
}

pub(super) fn response_projection(
    names: &crate::types::Generics,
    flat: &crate::app::serve::flat::Flat,
) -> TokenStream {
    let [member, parent] = names.locals(["member", "parent"]);
    let ty = &flat.ty;
    quote! {
        let #parent: ::core::ptr::NonNull<#ty> = ::core::ptr::NonNull::from(unsafe {
            #member.value()
                .get_unchecked_mut()
        });
    }
}

pub(super) fn task_publication(
    paths: &Paths,
    names: &crate::types::Generics,
    fresh: bool,
    external: bool,
    inline_len: TokenStream,
    release: TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let [
        native,
        capture,
        record,
        fact,
        lifecycle,
        exchange,
        session,
        len,
        charge,
        linked,
        tag,
        deferred,
        ctx,
        cause,
    ] = names.locals([
        "native",
        "capture",
        "record",
        "fact",
        "lifecycle",
        "exchange",
        "session",
        "len",
        "charge",
        "linked",
        "tag",
        "deferred",
        "ctx",
        "cause",
    ]);
    let observed = ready(paths, names, fresh, 0);
    let submitted = if external {
        quote! {
            if let Err(#cause) =
                #fiber::dope::manifold::network::listener::conn::write::Output::try_publish(
                    #native, #tag, (*#deferred).into(),
                )
            {
                #ctx.reject_write(#cause);
                #observed
                #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
                return ::core::ops::ControlFlow::Break(());
            }
        }
    } else {
        quote! {
            #fiber::dope::manifold::network::listener::conn::write::Output::finish(
                #native, (*#deferred).into(),
            );
        }
    };
    let tag = external.then(|| {
        quote! {
            let #tag = if #charge.resident_bytes != 0 {
                #core::life::sequence::Mode::tag(#lifecycle, #exchange, #charge)
            } else {
                ::core::default::Default::default()
            };
        }
    });
    let measure = if external {
        quote! {
            let (#native, #charge) =
                #fiber::dope::manifold::network::listener::conn::write::Output::measure_observed(
                    #native,
                );
            let #len = #native.charge().bytes().get();
            let #linked = match #fact {
                #core::life::response::Record::Linked => #charge,
                #core::life::response::Record::Copied(_)
                | #core::life::response::Record::None =>
                    ::core::default::Default::default(),
            };
        }
    } else {
        quote! {
            let #len = #inline_len;
            let #charge = ::core::default::Default::default();
            let #linked = ::core::default::Default::default();
        }
    };
    let unobserved_tag = external.then(|| {
        let tag = names.local("tag");
        quote!(let #tag = ::core::default::Default::default();)
    });
    quote! {
        match #core::life::response::Capture::record(&mut #capture) {
            None => {
                #unobserved_tag
                #release
                #submitted
                #observed
                #exchange.retire(#lifecycle, #core::life::Outcome::Completed);
            }
            Some(#record) => {
                let #fact = ::core::mem::take(#record);
                #h1::session::drive::copied(#lifecycle, #exchange, #fact);
                #measure
                #tag
                #release
                #submitted
                #observed
                #core::life::sequence::Mode::commit_link(
                    #lifecycle, #session, #exchange, #len, #charge, #linked,
                );
                #core::life::sequence::Mode::accept(
                    #lifecycle, #session, #exchange, #charge,
                );
                #exchange.retire(#lifecycle, #core::life::Outcome::Completed);
            }
        }
        return ::core::ops::ControlFlow::Break(());
    }
}

pub(super) fn task_response(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    task: crate::app::serve::Task<'_, '_>,
    stored: bool,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let h1 = &paths.h1;
    let route = task.route();
    let mode = names.ident("__M");
    let id_type = names.ident("__ID");
    let transaction = names.ident("__Transaction");
    let impossible_native = names.local("_native");
    let value = names.local("value");
    let inline_label = names.lifetime("inline");
    let fixed_label = names.lifetime("fixed");
    let external_label = names.lifetime("external");
    let stream_label = names.lifetime("stream");
    let [
        native,
        output,
        response,
        id,
        capture,
        completed,
        date,
        parent,
        member,
        quotas,
        deferred,
        lifecycle,
        exchange,
        session,
        ctx,
        response_body,
        cause,
        error,
        checkpoint,
        fact,
        copy,
        empty,
    ] = names.locals([
        "native",
        "output",
        "response",
        "id",
        "capture",
        "completed",
        "date",
        "parent",
        "member",
        "quotas",
        "deferred",
        "lifecycle",
        "exchange",
        "session",
        "ctx",
        "response_body",
        "cause",
        "error",
        "checkpoint",
        "fact",
        "copy",
        "empty",
    ]);
    let conn_id = quote!(
        #fiber::dope::manifold::network::listener::conn::Id<'d, #id_type>
    );
    let credit = task.quota().map(|index| quote!(#quotas[#index] += 1;));
    let clear = clear_active(context, plan);
    let release = quote! {
        unsafe { #member.discard_uninit(); }
        #clear
        #credit
    };
    let early = (!task.is_stream()).then_some(&release);
    let late = task.is_stream().then_some(&release);
    let source = if task.is_stream() {
        let slot = task.slot();
        let destination = super::super::transaction::destination(&transaction);
        quote!(#destination::<_, #slot> {
            storage: #parent,
        })
    } else {
        quote!(())
    };
    let fixed_body = quote!(#response_body);
    let inline_len = quote! {
        match #fact {
            #core::life::response::Record::Copied(#copy) => #copy.written,
            #core::life::response::Record::Linked
            | #core::life::response::Record::None => 0,
        }
    };
    let inline = task_publication(paths, names, !stored, false, inline_len, quote!(#late));
    let inline_fixed = task_publication(
        paths,
        names,
        !stored,
        false,
        quote!(#response_body.len()),
        quote!(#late),
    );
    let external = task_publication(
        paths,
        names,
        !stored,
        true,
        TokenStream::new(),
        quote!(#late),
    );
    let stream_ready = ready(paths, names, !stored, 1);
    let ready = ready(paths, names, !stored, 0);
    let stream = if task.is_stream() {
        quote! {
            #h1::wire::output::Continuation::Stream(#native, ()) =>
                break #stream_label #native,
        }
    } else {
        quote!(#h1::wire::output::Continuation::Stream(#impossible_native, never) => match never {},)
    };
    let selected = quote! {
        let mut #native = {
            let #output = match #completed {
                Err(#error) => #h1::wire::output::Continuation::Rejected(
                    #native, #h1::wire::Failure::Route(#error.into()),
                ),
                Ok(#completed) =>
                    <_ as #http::payload::response::dispatch::Response<'d, 'd, #route>>::consume(
                    #completed,
                    #transaction {
                        native: #native,
                        date: #h1::wire::output::Headers {
                            value: &#date,
                            dated: <#route as #h1::route::PolicyOf>::POLICY.date,
                            server: <#route as #h1::route::PolicyOf>::POLICY.server,
                            response: #response,
                        },
                        mode: #h1::wire::output::Mode::new::<false>(
                            <#route as #h1::route::PolicyOf>::POLICY.mode,
                            #response.coding(), &mut (),
                        ),
                        slot: #http::owner::handoff::Slot::ready(Some(#id)),
                        capture: &mut #capture,
                        stream: #source,
                    },
                ),
            };
            #early
            match #output {
                #h1::wire::output::Continuation::Inline(#native) =>
                    break #inline_label #native,
                #h1::wire::output::Continuation::Fixed(#native, #value) => {
                    #response_body = #value;
                    break #fixed_label #native;
                }
                #h1::wire::output::Continuation::External(#native) =>
                    break #external_label #native,
                #stream
                #h1::wire::output::Continuation::Deferred(#impossible_native, never) =>
                    match never {},
                #h1::wire::output::Continuation::Rejected(#native, #cause) => {
                    #error = #cause;
                    #native
                }
            }
        };
        #native.get_mut().truncate(#checkpoint);
        if !matches!(#error, #h1::wire::Failure::Route(_)) {
            #core::life::Mode::diagnostic(#lifecycle, &#error);
        }
        *#deferred = #h1::wire::head::Connection::Close;
        let #response_body = #error.body();
        #late
        if #response_body.is_empty() {
            #fiber::dope::manifold::network::listener::conn::write::Output::finish(
                #native, (*#deferred).into(),
            );
        } else {
            let #native =
                #fiber::dope::manifold::network::listener::conn::write::Output::stage(
                    #native, #fixed_body,
                );
            if let Err(#cause) =
                #fiber::dope::manifold::network::listener::conn::write::Output::try_publish(
                    #native, ::core::default::Default::default(), (*#deferred).into(),
                )
            {
                #ctx.reject_write(#cause);
            }
        }
        #ready
        #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
        return ::core::ops::ControlFlow::Break(());
    };
    let selected = if task.is_stream() {
        quote! {
            let #native = #stream_label: { #selected };
            #fiber::dope::manifold::network::listener::conn::write::Output::finish(
                #native, (*#deferred).into(),
            );
            #ctx.wake_target().wake();
            #stream_ready
            let #empty = ::core::default::Default::default();
            #core::life::sequence::Mode::commit(
                #lifecycle, #session, #exchange, 0, #empty,
            );
            #core::life::sequence::Mode::accept(
                #lifecycle, #session, #exchange, #empty,
            );
            return ::core::ops::ControlFlow::Break(());
        }
    } else {
        selected
    };
    quote! {
        let #checkpoint = #native.len();
        let #date = #date.load();
        let #response = #response.with_connection(*#deferred);
        let mut #capture =
            <<#mode as #core::life::sequence::Mode<#conn_id>>::Response
                as ::core::default::Default>::default();
        let #response_body;
        let #error;
        let #native = #inline_label: {
            let mut #native = #fixed_label: {
                let #native = #external_label: { #selected };
                #external
            };
            if #http::o3::buffer::write::Sink::write_slice(
                &mut #native.get_mut().header(), #response_body.as_slice(),
            ).is_ok() {
                #inline_fixed
            }
            let #native =
                #fiber::dope::manifold::network::listener::conn::write::Output::stage(
                    #native, #fixed_body,
                );
            #external
        };
        #inline
    }
}

pub(super) fn stream_pending(
    paths: &Paths,
    names: &crate::types::Generics,
    deferred_observe: TokenStream,
    accepted: TokenStream,
    failed: TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let admitted = names.local("admitted");
    let admitted_label = names.lifetime("admitted");
    let [
        value,
        charge,
        ctx,
        driver,
        error,
        cause,
        active_tag,
        deferred,
        tag,
        owner,
        lifecycle,
        session,
        exchange,
    ] = names.locals([
        "value",
        "charge",
        "ctx",
        "driver",
        "error",
        "cause",
        "active_tag",
        "deferred",
        "tag",
        "owner",
        "lifecycle",
        "session",
        "exchange",
    ]);
    quote! {
        let #charge = #value.0.as_inner().retention();
        #admitted_label: {
            let #error = {
                let #admitted = #ctx.admit(#value, #driver);
                match #admitted {
                    Ok(()) => break #admitted_label,
                    Err(#error) => #error,
                }
            };
            let (#value, #cause) = #error.into_parts();
            match #cause {
                #fiber::dope::manifold::network::listener::conn::write::body::Error::Deferred(_) => {
                    ::core::mem::forget(#value.into_uninit());
                    *#active_tag = 2;
                    #deferred_observe
                    return ::core::ops::ControlFlow::Break(());
                }
                #fiber::dope::manifold::network::listener::conn::write::body::Error::Closed => {}
                #fiber::dope::manifold::network::listener::conn::write::body::Error::Rejected(#cause) => {
                    #ctx.reject_write(
                        #fiber::dope::manifold::network::listener::conn::write::body::Failure::Capacity(#cause),
                    );
                }
                #fiber::dope::manifold::network::listener::conn::write::body::Error::Unavailable(#cause) => {
                    #ctx.reject_write(
                        #fiber::dope::manifold::network::listener::conn::write::body::Failure::Reserve(#cause),
                    );
                }
            }
            *#deferred = #h1::wire::head::Connection::Close;
            #ctx.close_after();
            let #tag = #value.1;
            drop(#value);
            if let Some((#owner, #charge)) =
                #core::life::sequence::Mode::transport(
                    #lifecycle, #ctx.id(), #tag,
                )
            {
                #core::life::sequence::Mode::unstage(
                    #lifecycle, #session, #owner, #charge,
                );
            }
            #failed
        }
        #core::life::sequence::Mode::accept(
            #lifecycle, #session, #exchange, #charge,
        );
        #accepted
    }
}

pub(super) fn stream_retire(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    task: crate::app::serve::Task<'_, '_>,
    readiness: Option<bool>,
    outcome: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let h1 = &paths.h1;
    let [member, quotas, deferred, ctx, lifecycle, exchange] = names.locals([
        "member",
        "quotas",
        "deferred",
        "ctx",
        "lifecycle",
        "exchange",
    ]);
    let credit = task.quota().map(|index| quote!(#quotas[#index] += 1;));
    let clear = clear_active(context, plan);
    let observe = match readiness {
        Some(fresh) => ready(paths, names, fresh, 0),
        None => quote! {
            #core::life::Mode::observe(
                #lifecycle, #core::life::Event::TaskCancelled(#exchange),
            );
        },
    };
    quote! {
        #member.discard();
        #clear
        #credit
        if matches!(*#deferred, #h1::wire::head::Connection::Close) {
            #ctx.close_after();
        }
        #observe
        #exchange.retire(#lifecycle, #outcome);
        return ::core::ops::ControlFlow::Continue(());
    }
}

pub(super) fn stream_frame(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    frame: TokenStream,
    admission: TokenStream,
    failed: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let bound = &plan.egress_bound;
    let fields = pending_fields(paths, names, false);
    let http = &paths.http;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let h1 = &paths.h1;
    let [
        value,
        charge,
        tag,
        lifecycle,
        exchange,
        session,
        error,
        cause,
        ctx,
        deferred,
        owner,
        pending_slot,
    ] = names.locals([
        "value",
        "charge",
        "tag",
        "lifecycle",
        "exchange",
        "session",
        "error",
        "cause",
        "ctx",
        "deferred",
        "owner",
        "pending_slot",
    ]);
    let release = quote! {
        *#deferred = #h1::wire::head::Connection::Close;
        #ctx.close_after();
        drop(#value);
        if let Some((#owner, #charge)) =
            #core::life::sequence::Mode::transport(#lifecycle, #ctx.id(), #tag)
        {
            #core::life::sequence::Mode::unstage(
                #lifecycle, #session, #owner, #charge,
            );
        }
        #failed
    };
    quote! {
        let #value = #frame;
        let #charge = #value.retention();
        let #tag = #core::life::sequence::Mode::tag(
            #lifecycle, #exchange, #charge,
        );
        #core::life::sequence::Mode::stage(
            #lifecycle, #session, #exchange, #charge,
        );
        let #value = match #fiber::dope::manifold::network::listener::conn::write::body::prepare::<_, #bound>(#value) {
            Ok(#value) => #value,
            Err(#error) => {
                let (#value, #cause) = #error.into_parts();
                #ctx.reject_write(#cause);
                #release
            }
        };
        #fields
        let #value = #http::o3::mem::slot::Vacant::new(#pending_slot).insert((#value, #tag));
        #admission
    }
}
pub(super) fn stream_arm(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    task: crate::app::serve::Task<'_, '_>,
    ended: bool,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let h1 = &paths.h1;
    let phase = crate::app::serve::flat::name(context.plan.spec, false);
    let projection = quote::format_ident!("{}Projection", phase);
    let body = task.phase("Body");
    let end = crate::app::serve::flat::end(task);
    let mode = names.ident("__M");
    let activation = names.ident("__ACTIVATE_ONLY");
    let [
        child,
        active,
        ctx,
        driver,
        cx,
        permit,
        admit,
        receipt,
        polled,
        item,
        error,
        parent,
        lifecycle,
        exchange,
        deferred,
    ] = names.locals([
        "child",
        "active",
        "ctx",
        "driver",
        "cx",
        "permit",
        "admit",
        "receipt",
        "polled",
        "item",
        "error",
        "parent",
        "lifecycle",
        "exchange",
        "deferred",
    ]);
    let gate = quote! {
        if #activation
            && #ctx.pending_output() == #fiber::dope::manifold::network::connection::egress::Pending::Present
        {
            return ::core::ops::ControlFlow::Break(());
        }
    };
    let active_type = &plan.state.active;
    let pending = pending_fields(paths, names, true);
    let completed = quote!(#core::life::Outcome::Completed);
    let rejected = quote!(#core::life::Outcome::Rejected);
    let fresh = !ended && !task.is_stream();
    let end_accepted = stream_retire(paths, context, plan, task, Some(fresh), completed);
    let end_failed = stream_retire(paths, context, plan, task, Some(fresh), rejected.clone());
    let end_observe = ready(paths, names, fresh, 1);
    let end_admit = stream_pending(paths, names, end_observe, end_accepted, end_failed.clone());
    let body_failed = stream_retire(
        paths,
        context,
        plan,
        task,
        task.is_stream().then_some(false),
        rejected.clone(),
    );
    let body_admit = stream_pending(
        paths,
        names,
        TokenStream::new(),
        TokenStream::new(),
        body_failed.clone(),
    );
    let chunk = stream_frame(
        paths,
        context,
        plan,
        quote!(#h1::server::payload::Frame::chunk(#item)),
        body_admit.clone(),
        body_failed,
    );
    let terminator = stream_frame(
        paths,
        context,
        plan,
        quote!(#h1::server::payload::Frame::terminator()),
        end_admit.clone(),
        end_failed,
    );
    if ended {
        return quote! {
            #projection::#end {} => {
                #gate
                if matches!(&*#active, #active_type::Pending { .. }) {
                    #pending
                    #end_admit
                }
                #terminator
            }
        };
    }
    let item_failed = stream_retire(
        paths,
        context,
        plan,
        task,
        Some(!task.is_stream()),
        rejected,
    );
    quote! {
        #projection::#body { stream: mut #child } => {
            #gate
            if matches!(&*#active, #active_type::Pending { .. }) {
                #pending
                #body_admit
            }
            loop {
                if <#mode as #core::life::Mode<_, u64>>::ENABLED
                    && #ctx.work().remaining() == 0
                {
                    #ctx.wake_target().wake();
                    return ::core::ops::ControlFlow::Break(());
                }
                let #polled = {
                    let mut #cx = ::core::pin::pin!(
                        #fiber::dope_fiber::context::Context::new(
                            #ctx.wake_target(), #ctx.work(), #driver,
                        )
                    );
                    match #cx.as_ref().try_continue() {
                        #fiber::dope_fiber::context::Continue::Exhausted =>
                            ::core::task::Poll::Pending,
                        #fiber::dope_fiber::context::Continue::Permit(#permit) => {
                            let (#admit, #receipt) = #cx.as_mut().admitted(#permit);
                            let #polled = unsafe {
                                #fiber::dope_fiber::context::raw::Live::new(#child.as_mut())
                            }.admitted_next(#admit);
                            let #polled = match #polled {
                                ::core::task::Poll::Pending => ::core::task::Poll::Pending,
                                ::core::task::Poll::Ready(Some(#item)) =>
                                    ::core::task::Poll::Ready(Some(
                                        ::core::convert::TryInto::try_into(#item),
                                    )),
                                ::core::task::Poll::Ready(None) => {
                                    unsafe {
                                        ::core::ptr::drop_in_place(#child.as_mut().get_unchecked_mut());
                                        ::core::ptr::write(#parent.as_ptr(), #phase::#end {});
                                    }
                                    ::core::task::Poll::Ready(None)
                                }
                            };
                            #receipt.settle(
                                #fiber::dope::core::driver::schedule::app::step::Flow::Batch,
                            );
                            #polled
                        }
                    }
                };
                match #polled {
                    ::core::task::Poll::Pending => {
                            #core::life::Mode::observe(
                            #lifecycle, #core::life::Event::TaskPollPending(#exchange),
                        );
                        return ::core::ops::ControlFlow::Break(());
                    }
                    ::core::task::Poll::Ready(Some(Ok(#item))) => { #chunk }
                    ::core::task::Poll::Ready(Some(Err(#error))) => {
                        #core::life::Mode::diagnostic(#lifecycle, &#error);
                        *#deferred = #h1::wire::head::Connection::Close;
                        #ctx.close_after();
                        #item_failed
                    }
                    ::core::task::Poll::Ready(None) => { #terminator }
                }
            }
        }
    }
}

pub(super) fn task_drive(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    flat: &crate::app::serve::flat::Flat,
) -> TokenStream {
    if context.exec.tasks().is_empty() {
        return TokenStream::new();
    }
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let [ctx, lifecycle, exchange, parent] =
        names.locals(["ctx", "lifecycle", "exchange", "parent"]);
    let mut arms = Vec::new();
    let mut ends = Vec::new();
    for task in context.exec.tasks().iter().copied() {
        if matches!(task.route.mode, crate::app::serve::Mode::Fiber { .. }) {
            for stored in [false, true] {
                let emit = task_response(paths, context, plan, task, stored);
                arms.push(response_arm(paths, context, plan, task, stored, emit));
            }
        }
        if task.is_stream() || matches!(task.route.mode, crate::app::serve::Mode::Stream { .. }) {
            arms.push(stream_arm(paths, context, plan, task, false));
            let end = crate::app::serve::flat::end(task);
            if !ends.contains(&end) {
                arms.push(stream_arm(paths, context, plan, task, true));
                ends.push(end);
            }
        }
    }
    let projection = response_projection(names, flat);
    let entry = borrow_member(
        context,
        plan,
        quote!(return ::core::ops::ControlFlow::Continue(());),
        quote! {
            #ctx.close_after();
            #core::life::Mode::observe(
                #lifecycle, #core::life::Event::TaskCancelled(#exchange),
            );
            #exchange.retire(#lifecycle, #core::life::Outcome::Cancelled);
            return ::core::ops::ControlFlow::Break(());
        },
    );
    quote! {
        #entry
        #projection
        match unsafe {
            ::core::pin::Pin::new_unchecked(&mut *#parent.as_ptr())
        }.project() {
            #(#arms)*
        }
    }
}

pub(super) fn task_close(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    flat: &crate::app::serve::flat::Flat,
) -> TokenStream {
    if context.exec.tasks().is_empty() {
        return TokenStream::new();
    }
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let phase = crate::app::serve::flat::name(context.plan.spec, false);
    let projection = quote::format_ident!("{}Projection", phase);
    let label = names.lifetime("active_close");
    let [
        active,
        member,
        parent,
        lifecycle,
        session,
        id,
        exchange,
        value,
        tag,
        owner,
        charge,
        quotas,
    ] = names.locals([
        "active",
        "member",
        "parent",
        "lifecycle",
        "session",
        "id",
        "exchange",
        "value",
        "tag",
        "owner",
        "charge",
        "quotas",
    ]);
    let clear = clear_active(context, plan);
    let cancelled = quote! {
        #core::life::Mode::observe(
            #lifecycle, #core::life::Event::TaskCancelled(#exchange),
        );
    };
    let retire = |observe: TokenStream| {
        quote! {
            if let Some(#exchange) = #exchange {
                #observe
                #exchange.retire(#lifecycle, #core::life::Outcome::Cancelled);
            }
        }
    };
    let missing = retire(cancelled.clone());
    let entry = borrow_member(
        context,
        plan,
        quote!(break #label;),
        quote! { #clear #missing break #label; },
    );
    let pending = plan.streaming.then(|| {
        let active_type = &plan.state.active;
        let fields = pending_fields(paths, names, true);
        quote! {
            if matches!(&*#active, #active_type::Pending { .. }) {
                #fields
                let #tag = #value.1;
                drop(#value);
                if let Some((#owner, #charge)) =
                    #core::life::sequence::Mode::transport(#lifecycle, #id, #tag)
                {
                    #core::life::sequence::Mode::unstage(
                        #lifecycle, #session, #owner, #charge,
                    );
                }
            }
        }
    });
    let mut arms = Vec::new();
    let mut ends = Vec::new();
    for task in context.exec.tasks().iter().copied() {
        let credit = task.quota().map(|index| quote!(#quotas[#index] += 1;));
        let mut phases = Vec::new();
        if matches!(task.route.mode, crate::app::serve::Mode::Fiber { .. }) {
            phases.push((task.phase("Future"), false));
            phases.push((task.phase("Head"), true));
        }
        if task.is_stream() || matches!(task.route.mode, crate::app::serve::Mode::Stream { .. }) {
            phases.push((task.phase("Body"), task.is_stream()));
            let end = crate::app::serve::flat::end(task);
            if !ends.contains(&end) {
                phases.push((end.clone(), true));
                ends.push(end);
            }
        }
        for (variant, staged) in phases {
            let observe = if staged {
                ready(paths, names, false, 0)
            } else {
                cancelled.clone()
            };
            let retire = retire(observe);
            arms.push(quote! {
                #projection::#variant { .. } => {
                    #member.discard();
                    #clear
                    #credit
                    #retire
                }
            });
        }
    }
    let projection = response_projection(names, flat);
    quote! {
        let #exchange = #core::life::sequence::Mode::current(
            #lifecycle, #session, #id,
        );
        #label: {
            #pending
            #entry
            #projection
            match unsafe {
                ::core::pin::Pin::new_unchecked(&mut *#parent.as_ptr())
            }.project() {
                #(#arms)*
            }
        }
    }
}

pub(super) fn methods(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    flat: &crate::app::serve::flat::Flat,
    connection: &TokenStream,
    native: &TokenStream,
    cancel: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let h1 = &paths.h1;
    let id_type = names.ident("__ID");
    let mode = names.ident("__M");
    let activation = names.ident("__ACTIVATE_ONLY");
    let [
        this,
        date,
        app_state,
        ctx,
        driver,
        lifecycle,
        session,
        active,
        deferred,
        tasks,
        quotas,
        exchange,
        id,
        poll_future,
        deferred_action,
    ] = names.locals([
        "this",
        "date",
        "app_state",
        "ctx",
        "driver",
        "lifecycle",
        "session",
        "active",
        "deferred",
        "tasks",
        "quotas",
        "exchange",
        "id",
        "poll_future",
        "deferred_action",
    ]);
    let [f_tasks, f_quotas] = ["tasks", "quotas"].map(crate::macros::tokens::local);
    let request = names.local("request");
    let empty = &plan.state.name;
    let has_tasks = !context.exec.tasks().is_empty();
    let quota = context
        .exec
        .tasks()
        .iter()
        .any(|task| task.quota().is_some())
        .then(|| quote!(let #quotas = #this.#f_quotas;));
    let fields = quote! {
        let mut #tasks = #this.#f_tasks.as_mut().scope();
        #quota
        let #active = &mut #app_state.active;
        let #session = &mut #app_state.session;
    };
    let drive = if has_tasks {
        let drive = task_drive(paths, context, plan, flat);
        quote! {
            let mut #this = self.project();
            #fields
            let #deferred = &mut #app_state.deferred;
            let #deferred_action = &mut #app_state.deferred_action;
            let Some(#exchange) = #core::life::sequence::Mode::current(
                #lifecycle, #session, #ctx.id(),
            ) else { return ::core::ops::ControlFlow::Break(()); };
            #drive
        }
    } else {
        quote!(::core::ops::ControlFlow::Continue(()))
    };
    let poll = quote! {
        fn poll<const #activation: bool>(
            self: ::core::pin::Pin<&mut Self>,
            #app_state: &mut #connection,
            #lifecycle: &mut #mode,
            #date: &#h1::server::date::Clock,
            #ctx: &mut #native,
            #driver: &mut #fiber::dope::core::driver::Local<'d>,
            #poll_future: bool,
        ) -> ::core::ops::ControlFlow<()> { #drive }
    };
    let close = has_tasks.then(|| {
        let close = task_close(paths, context, plan, flat);
        quote! {
            let mut #this = self.project();
            #fields
            #close
        }
    });
    quote! {
        #poll
        fn cancel(
            self: ::core::pin::Pin<&mut Self>,
            #app_state: &mut #connection,
            #lifecycle: &mut #mode,
            #id: #fiber::dope::manifold::network::listener::conn::Id<'d, #id_type>,
        ) {
            {
                let #request = &mut #app_state.request.state;
                #cancel
            }
            #close
            #app_state.request.state = #empty::Empty;
            #app_state.request.ranges.clear();
        }
    }
}
