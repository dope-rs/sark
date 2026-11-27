use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{runtime::paths::Paths, types::Generics};

pub(super) enum NativeBody {
    Inline,
    Fixed,
    External,
}

pub(super) fn rejected(
    paths: &Paths,
    names: &Generics,
    head: bool,
    reason: TokenStream,
    release: TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let [
        native,
        output,
        checkpoint,
        lifecycle,
        exchange,
        deferred_action,
        capture,
    ] = names.locals([
        "native",
        "output",
        "checkpoint",
        "lifecycle",
        "exchange",
        "deferred_action",
        "capture",
    ]);
    quote! {
        #h1::session::drive::reject::<_, _, #head>(
            #lifecycle, #exchange, #reason, #deferred_action,
        );
        #release
        #native = #output;
        #native.get_mut().truncate(#checkpoint);
        *#capture = ::core::default::Default::default();
        return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
    }
}

pub(super) fn complete(
    paths: &Paths,
    names: &Generics,
    body: NativeBody,
    head: bool,
    advance: TokenStream,
    discarded: TokenStream,
    next: TokenStream,
    release_complete: TokenStream,
    release_error: TokenStream,
    repeat: TokenStream,
    fixed_body: TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let [
        native,
        output,
        rest,
        payload_ranges,
        discard_remaining,
        connection,
        discard,
        lifecycle,
        exchange,
        capture,
        error,
        response_body,
    ] = names.locals([
        "native",
        "output",
        "rest",
        "payload_ranges",
        "discard_remaining",
        "connection",
        "discard",
        "lifecycle",
        "exchange",
        "capture",
        "error",
        "response_body",
    ]);
    let finish_output = names.local("finish_output");
    let empty_terminal = terminal(names, quote!(#h1::session::drive::Finish::Flush));
    let owned_terminal = terminal(names, quote!(#finish_output));
    let input_finished = head.then(|| {
        quote! {
            #core::life::Mode::observe(#lifecycle, #core::life::Event::InputFinished(#exchange));
        }
    });
    let retired = quote! {
        #exchange.retire(#lifecycle, #core::life::Outcome::Completed);
        #release_complete
        *#capture = ::core::default::Default::default();
    };
    let clear = matches!(body, NativeBody::External).then(|| {
        quote! {
            let #output =
                #fiber::dope::manifold::network::listener::conn::write::Output::clear(#output);
        }
    });
    let failure = rejected(
        paths,
        names,
        head,
        quote!(#h1::wire::parsing::Rejection::Failed(#h1::wire::Failure::Input(#error))),
        quote! { #release_error #clear },
    );
    let inline = quote! {
        if #discard == 0 || *#discard_remaining == 0 {
            #native = #output;
            #repeat
            return ::core::ops::ControlFlow::Continue(#native);
        }
        let #native = #output;
        #empty_terminal
    };
    let after = match body {
        NativeBody::Inline => quote! { #retired #inline },
        NativeBody::Fixed => quote! {
            #retired
            if #http::o3::buffer::write::Sink::write_slice(
                &mut #output.get_mut().header(), #response_body.as_slice(),
            ).is_ok() {
                #inline
            }
            let #native =
                #fiber::dope::manifold::network::listener::conn::write::Output::stage(
                    #output, #fixed_body,
                );
            #owned_terminal
        },
        NativeBody::External => quote! {
            #retired
            let #native = #output;
            #owned_terminal
        },
    };
    let success = commit(paths, names, body, after);
    quote! {
        if let Err(#error) = #advance {
            #payload_ranges.clear();
            #failure
        }
        let #discard = #discarded;
        if #discard != 0 {
            *#discard_remaining = #discard - #rest.consume_max(#discard);
        }
        #payload_ranges.clear();
        *#connection = #connection.join(#next);
        #input_finished
        #success
    }
}

fn commit(paths: &Paths, names: &Generics, body: NativeBody, after: TokenStream) -> TokenStream {
    let core = &paths.core;
    let fiber = &paths.fiber;
    let [
        output,
        lifecycle,
        session,
        exchange,
        capture,
        record,
        fact,
        len,
        charge,
        linked,
        response_body,
    ] = names.locals([
        "output",
        "lifecycle",
        "session",
        "exchange",
        "capture",
        "record",
        "fact",
        "len",
        "charge",
        "linked",
        "response_body",
    ]);
    let h1 = &paths.h1;
    let finish_output = names.local("finish_output");

    match body {
        NativeBody::Inline => {
            quote! {
                #h1::session::drive::commit_inline(
                    #lifecycle, #session, #exchange, #capture,
                );
                #after
            }
        }
        NativeBody::Fixed => {
            quote! {
                #h1::session::drive::commit_fixed(
                    #lifecycle, #session, #exchange, #capture, &#response_body,
                );
                let #finish_output = #h1::session::drive::Finish::Owned;
                #after
            }
        }
        NativeBody::External => quote! {
            match #core::life::response::Capture::record(#capture) {
                None => {
                    let #finish_output = #h1::session::drive::Finish::Owned;
                    #after
                }
                Some(#record) => {
                    let #fact = ::core::mem::take(#record);
                    #h1::session::drive::copied(#lifecycle, #exchange, #fact);
                    let (#output, #charge) =
                        #fiber::dope::manifold::network::listener::conn::write::Output::measure_observed(
                            #output,
                        );
                    let #len = #output.charge().bytes().get();
                    let #linked = match #fact {
                        #core::life::response::Record::Linked => #charge,
                        #core::life::response::Record::Copied(_)
                        | #core::life::response::Record::None =>
                            ::core::default::Default::default(),
                    };
                    #core::life::sequence::Mode::commit_link(
                        #lifecycle, #session, #exchange, #len, #charge, #linked,
                    );
                    let #finish_output = #h1::session::drive::Finish::Observed;
                    #after
                }
            }
        },
    }
}

fn terminal(names: &Generics, kind: TokenStream) -> TokenStream {
    let native = names.local("native");
    quote! {
        return ::core::ops::ControlFlow::Break(#kind(#native));
    }
}

pub(super) enum BodyInput {
    Empty(TokenStream),
    Borrowed(TokenStream),
    Owned {
        normalize: TokenStream,
        release: TokenStream,
    },
}

fn policy_failed(
    paths: &Paths,
    names: &Generics,
    head: bool,
    classify: TokenStream,
    before: TokenStream,
    after: TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    let [
        native,
        output,
        checkpoint,
        lifecycle,
        exchange,
        error,
        deferred_action,
        capture,
    ] = names.locals([
        "native",
        "output",
        "checkpoint",
        "lifecycle",
        "exchange",
        "error",
        "deferred_action",
        "capture",
    ]);
    let rejected = if head {
        quote!(#core::life::sequence::Mode::reject(#lifecycle, #exchange);)
    } else {
        quote!(#exchange.retire(#lifecycle, #core::life::Outcome::Rejected);)
    };
    quote! {
        #before
        #rejected
        #core::life::Mode::diagnostic(#lifecycle, &#error);
        *#deferred_action = Some(#h1::wire::Failure::Route(#classify).body());
        #after
        #native = #output;
        #native.get_mut().truncate(#checkpoint);
        *#capture = ::core::default::Default::default();
        return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
    }
}

pub(super) fn nonfiber_body(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    task: Option<crate::app::serve::Task<'_, '_>>,
    input_kind: BodyInput,
    fresh: bool,
    projection: TokenStream,
    application: TokenStream,
    compression: TokenStream,
    date: TokenStream,
    advance: TokenStream,
    discarded: TokenStream,
    next: TokenStream,
    release_head: TokenStream,
    repeat: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let route = &context.plan.entries[index].entry.route;
    let state = context.plan.spec.state.ty();
    let request = quote!(<#route as #core::manifold::Route<#state>>::Request);
    let policy = quote!(<#request as #core::route::Schema>::Body);
    let transaction = names.ident("__Transaction");
    let streaming = task.is_some();
    let [
        native,
        output,
        capture,
        response,
        projected,
        ready,
        value,
        error,
        input,
        completion,
        response_body,
        record,
        selected,
        reply,
        header,
        mode,
        declared_head,
        admission,
        tasks,
        quotas,
        key,
    ] = names.locals([
        "native",
        "output",
        "capture",
        "response",
        "projected",
        "ready",
        "value",
        "error",
        "request_view",
        "completion",
        "response_body",
        "record",
        "selected",
        "reply",
        "header",
        "mode",
        "declared_head",
        "admission",
        "tasks",
        "quotas",
        "key",
    ]);
    let release_projected = fresh.then(|| quote!(drop(#projected);));
    let release_input = match &input_kind {
        BodyInput::Owned { release, .. } => release.clone(),
        _ => TokenStream::new(),
    };
    let invoke_label = names.lifetime("invoke");
    let fixed_body = quote!(#response_body);
    let inline = if streaming {
        stream_completion(
            paths,
            names,
            fresh,
            false,
            advance.clone(),
            next.clone(),
            TokenStream::new(),
            release_head.clone(),
        )
    } else {
        complete(
            paths,
            names,
            NativeBody::Inline,
            fresh,
            advance.clone(),
            discarded.clone(),
            next.clone(),
            release_head.clone(),
            release_head.clone(),
            TokenStream::new(),
            fixed_body.clone(),
        )
    };
    let fixed = complete(
        paths,
        names,
        NativeBody::Fixed,
        fresh,
        advance.clone(),
        discarded.clone(),
        next.clone(),
        release_head.clone(),
        release_head.clone(),
        TokenStream::new(),
        fixed_body.clone(),
    );
    let external = complete(
        paths,
        names,
        NativeBody::External,
        fresh,
        advance.clone(),
        discarded.clone(),
        next.clone(),
        release_head.clone(),
        release_head.clone(),
        TokenStream::new(),
        fixed_body,
    );
    let declared_complete = complete(
        paths,
        names,
        NativeBody::Inline,
        fresh,
        advance.clone(),
        discarded.clone(),
        next.clone(),
        release_head.clone(),
        release_head.clone(),
        repeat,
        TokenStream::new(),
    );

    let (reserve, stream_state, stream_install) = if let Some(task) = task {
        let quota = task.quota();
        let available = match quota {
            Some(index) => quote!(if #quotas[#index] == 0 { None } else { #tasks.admit() }),
            None => quote!(#tasks.admit()),
        };
        let failure = rejected(
            paths,
            names,
            fresh,
            quote!(#h1::wire::parsing::Rejection::Close(
                #http::h1::codec::canned::SERVICE_UNAVAILABLE,
            )),
            TokenStream::new(),
        );
        let reserve = quote! {
            let mut #admission = match #response.method() {
                #http::payload::response::Method::Head => None,
                #http::payload::response::Method::Other
                | #http::payload::response::Method::Connect => match #available {
                    Some(#admission) => Some(#admission),
                    None => {
                        #release_input
                        #release_projected
                        #release_head
                        let #output = #native;
                        #failure
                    }
                }
            };
        };
        let slot = task.slot();
        let destination = super::super::transaction::destination(&transaction);
        let stream_state = quote!(#destination::<_, #slot> {
            storage: #admission,
        });
        let debit = quota.map(|index| quote!(#quotas[#index] -= 1;));
        let park = super::task::park(context, plan, quote!(#key));
        (reserve, stream_state, quote!(#debit #park))
    } else {
        (TokenStream::new(), quote!(()), TokenStream::new())
    };
    let capture_ref = if streaming {
        quote!(&mut ())
    } else {
        quote!(#capture)
    };
    let optional_gzip = !streaming;
    let compression_slot = names.local("plain_compression");
    let compression_local = streaming.then(|| quote!(let mut #compression_slot = ();));
    let response_compression = if streaming {
        quote!(&mut #compression_slot)
    } else {
        compression
    };
    let release_admission = streaming.then(|| quote!(.inspect_err(|_| drop(#admission.take()))));
    let branches =
        [false, true].map(|owned| {
            let release_value = owned.then(|| quote!(drop(#value);));
            let ready_value = if owned {
                quote!(let #ready = <#policy as #core::body::Policy>::borrow(&#value);)
            } else if let BodyInput::Empty(origin) = &input_kind {
                quote!(let #ready = <#policy as #core::body::Policy>::empty_at(#origin);)
            } else {
                TokenStream::new()
            };
            let slot = if owned && !streaming {
                quote!(<#policy as #core::body::Policy>::input(&#value))
            } else {
                quote!(#http::owner::handoff::Slot::ready(None))
            };
            let deferred = if owned && !streaming {
                quote! {
                    #h1::wire::output::Continuation::Deferred(#output, #selected) => {
                        let #response_body =
                            <#policy as #core::body::Policy>::into_body(#value, &#selected);
                        if let Some(#record) = #core::life::response::Capture::record(#capture) {
                            *#record = #core::life::response::Record::Linked;
                        }
                        let #output =
                            #fiber::dope::manifold::network::listener::conn::write::Output::stage(
                                #output, #response_body,
                            );
                        #external
                    }
                }
            } else {
                quote!(#h1::wire::output::Continuation::Deferred(_, never) => match never {},)
            };
            let stream_branch = if streaming {
                let complete = stream_completion(
                    paths,
                    names,
                    fresh,
                    true,
                    advance.clone(),
                    next.clone(),
                    stream_install.clone(),
                    quote!(#release_value #release_head),
                );
                quote!(#h1::wire::output::Continuation::Stream(#output, #key) => { #complete })
            } else {
                quote!(#h1::wire::output::Continuation::Stream(_, never) => match never {},)
            };
            let reject_normalized = {
                let after = if streaming {
                    TokenStream::new()
                } else if fresh {
                    release_head.clone()
                } else {
                    quote!(#release_value #release_head)
                };
                let failure = rejected(
                    paths,
                    names,
                    fresh,
                    quote!(#h1::wire::parsing::Rejection::Failed(#error)),
                    after,
                );
                let before = if streaming {
                    quote!(#release_value #release_head)
                } else if fresh {
                    quote!(#release_value)
                } else {
                    TokenStream::new()
                };
                quote!(#before #failure)
            };
            let declared = (!streaming).then(|| quote! {
            if let Some(#declared_head) =
                <<#route as #core::manifold::Route<#state>>::Response<'_, 'd>
                    as #http::payload::response::dispatch::Response<'_, 'd, #route>>::DECLARED
                && #header.try_declared(
                    &#declared_head, &#mode, #native.get_mut().header(), #capture,
                )
            {
                drop(#reply);
                drop(#projected);
                #release_value
                let mut #output = #native;
                #declared_complete
            }
        });
            quote! {
                let #completion = #invoke_label: {
                    let #projected = #projection;
                    #ready_value
                    let #input = match <#request as #core::route::Project>::try_view(
                        &#projected, #ready,
                    ) #release_admission .map_err(#h1::wire::Failure::route::<#request>) {
                        Ok(#input) => #input,
                        Err(#error) => {
                            break #invoke_label #h1::wire::output::Continuation::Rejected(
                                #native, #error,
                            );
                        }
                    };
                    let #reply: <#route as #core::manifold::Route<#state>>::Response<'_, 'd> =
                        <#route as #core::manifold::Route<#state>>::invoke(#input, #application);
                    let #header = #h1::wire::output::Headers {
                        value: #date,
                        dated: <#route as #h1::route::PolicyOf>::POLICY.date,
                        server: <#route as #h1::route::PolicyOf>::POLICY.server,
                        response: #response,
                    };
                    #compression_local
                    let #mode = #h1::wire::output::Mode::new::<#optional_gzip>(
                        <#route as #h1::route::PolicyOf>::POLICY.mode,
                        #response.coding(), #response_compression,
                    );
                    #declared
                    <_ as #http::payload::response::dispatch::Response<'_, 'd, #route>>::consume(
                        #reply, #transaction {
                            native: #native, date: #header, mode: #mode, slot: #slot,
                            capture: #capture_ref, stream: #stream_state,
                        },
                    )
                };
                match #completion {
                    #h1::wire::output::Continuation::Inline(mut #output) => {
                        #release_value
                        #inline
                    }
                    #h1::wire::output::Continuation::Fixed(mut #output, #response_body) => {
                        #release_value
                        #fixed
                    }
                    #h1::wire::output::Continuation::External(#output) => {
                        #release_value
                        #external
                    }
                    #deferred
                    #stream_branch
                    #h1::wire::output::Continuation::Rejected(#output, #error) => {
                        #reject_normalized
                    }
                }
            }
        });
    let [borrowed, owned] = branches;
    match input_kind {
        BodyInput::Empty(_) => quote!(#reserve #borrowed),
        BodyInput::Borrowed(normalize) => {
            let before = streaming.then(|| quote!(#release_head));
            let after = (!streaming).then(|| quote!(#release_head));
            let failure = policy_failed(
                paths,
                names,
                fresh,
                quote!(<#policy as #core::body::Policy>::reject_fresh(&#error)),
                quote!(#release_projected #before),
                quote!(#after),
            );
            quote! {
                #reserve
                match #normalize {
                    Ok(::core::ops::ControlFlow::Continue(#ready)) => { #borrowed }
                    Ok(::core::ops::ControlFlow::Break(#value)) => { #owned }
                    Err(#error) => { let #output = #native; #failure }
                }
            }
        }
        BodyInput::Owned { normalize, .. } => {
            let before = if streaming {
                quote!(drop(#value); #release_head)
            } else if fresh {
                quote!(drop(#value);)
            } else {
                TokenStream::new()
            };
            let after = if streaming {
                TokenStream::new()
            } else if fresh {
                release_head
            } else {
                quote!(drop(#value); #release_head)
            };
            let failure = policy_failed(
                paths,
                names,
                fresh,
                quote!(<<#policy as #core::body::Policy>::Codec<'d>
                    as #core::body::Buffered<'d>>::reject_buffered(&#error)),
                quote!(#release_projected #before),
                after,
            );
            quote! {
                #reserve
                match #normalize {
                    Ok(#value) => { #owned }
                    Err(#error) => {
                        let (#value, #error) = #error.into_parts();
                        let #output = #native;
                        #failure
                    }
                }
            }
        }
    }
}

pub(super) fn stream_completion(
    paths: &Paths,
    names: &Generics,
    head: bool,
    installed: bool,
    advance: TokenStream,
    next: TokenStream,
    install: TokenStream,
    release: TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    let [
        native,
        output,
        payload_ranges,
        connection,
        lifecycle,
        session,
        exchange,
        capture,
        error,
        checkpoint,
        deferred_action,
    ] = names.locals([
        "native",
        "output",
        "payload_ranges",
        "connection",
        "lifecycle",
        "session",
        "exchange",
        "capture",
        "error",
        "checkpoint",
        "deferred_action",
    ]);
    let input_finished = head.then(|| {
        quote! {
            #core::life::Mode::observe(
                #lifecycle, #core::life::Event::InputFinished(#exchange),
            );
        }
    });
    let event = if installed {
        quote! {
            #core::life::Mode::observe(
                #lifecycle, #core::life::Event::TaskAdmitted(#exchange),
            );
        }
    } else {
        quote! {
            #exchange.retire(#lifecycle, #core::life::Outcome::Completed);
        }
    };
    let finish = if installed {
        quote! {
            return ::core::ops::ControlFlow::Break(
                #h1::session::drive::Finish::Stream(#output),
            );
        }
    } else {
        quote! {
            #native = #output;
            return ::core::ops::ControlFlow::Continue(#native);
        }
    };
    quote! {
        #install
        #release
        #input_finished
        #core::life::sequence::Mode::commit(
            #lifecycle, #session, #exchange, 0,
            ::core::default::Default::default(),
        );
        #event
        if let Err(#error) = #advance {
            #payload_ranges.clear();
            let #error = #h1::wire::Failure::Input(#error);
            #core::life::Mode::diagnostic(#lifecycle, &#error);
            *#deferred_action = Some(#error.body());
            #native = #output;
            #native.get_mut().truncate(#checkpoint);
            *#capture = ::core::default::Default::default();
            return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
        }
        #payload_ranges.clear();
        *#connection = #connection.join(#next);
        *#capture = ::core::default::Default::default();
        #finish
    }
}

fn sync_abandon(
    paths: &Paths,
    names: &Generics,
    receiving: &TokenStream,
    codec: &TokenStream,
    event: TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let http = &paths.http;
    let [request_tag, body, fields, owner, amount] =
        names.locals(["request_tag", "body", "fields", "owner", "amount"]);
    quote! {
        *#request_tag = 0;
        let #owner = unsafe {
            #http::o3::mem::slot::Vacant::new(
                &mut *::core::ptr::from_mut(&mut *#body).cast(),
            ).assume_init()
        };
        if <#codec as #core::body::Codec<'d>>::INTAKE == #core::body::Intake::Scan {
            unsafe { ::core::ptr::drop_in_place(#fields); }
            drop(#owner);
        } else {
            let #amount = <#receiving>::release_buffered(#owner);
            #core::body::credit::Evidence::released(
                #event, #amount, #core::body::credit::Disposition::Discarded,
            );
            unsafe { ::core::ptr::drop_in_place(#fields); }
        }
    }
}

fn release_ingress(names: &Generics) -> TokenStream {
    let payload = names.local("payload");
    quote! {
        unsafe { ::core::ptr::drop_in_place(#payload); }
    }
}

fn sync_pending(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    schema: &TokenStream,
    storage: &TokenStream,
    line_type: &TokenStream,
    fixed: bool,
    continued: &TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let index = plan.operations[index];
    let route = &context.plan.entries[index].entry.route;
    let tag = &plan.state.tag;
    let (codec, receiving, raw_type) =
        receiving_types(paths, names, tag, schema, None, false, fixed);
    let phase = if fixed { "Fixed" } else { "Chunked" };
    let input_tag = format_ident!("{tag}Input{phase}{index:04}");
    let [
        selected,
        owner,
        projected,
        head_loan,
        head_len,
        layout,
        params,
        raw,
        open,
        body_slot,
        receiver,
        decoder,
        declared,
        frame,
        response,
        exchange,
        request_tag,
        fields,
        body,
        parts,
        proof,
        error,
        failure,
        payload,
        rest,
        used,
        expectation,
        capture,
        native,
        never,
    ] = names.locals([
        "selected",
        "owner",
        "projected",
        "head_loan",
        "head_len",
        "layout",
        "params",
        "raw",
        "open",
        "body_slot",
        "receiver",
        "decoder",
        "declared",
        "frame",
        "response",
        "exchange",
        "request_tag",
        "fields",
        "body",
        "parts",
        "proof",
        "error",
        "failure",
        "payload",
        "rest",
        "used",
        "expectation",
        "capture",
        "native",
        "never",
    ]);
    let head = names.lifetime("head");
    let admit = if fixed {
        quote!(#core::body::admit::Track::<#core::body::admit::Open,
        ::core::num::NonZero<usize>>::try_fixed(
            #declared, <#route>::MAX_BODY,
            <#schema as #core::route::Schema>::BODY_RETENTION,
        ))
    } else {
        quote!(#core::body::admit::Plan::new(
            <#schema as #core::route::Schema>::BODY_RETENTION,
            <#route>::MAX_BODY, #core::body::admit::Length::Unknown,
        ).try_open(<#route>::MAX_BODY))
    };
    let abandon = sync_abandon(paths, names, &receiving, &codec, quote!(&mut #proof));
    let payload_owner = names.local("payload_owner");
    let release_ingress = release_ingress(names);
    quote! {
        let #owner = match <#storage as #h1::wire::head::Storage<
            #schema, #line_type,
        >>::retain(#head_loan, #head_len) {
            Ok(#owner) => #owner,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(#error),
        };
        let #projected = match unsafe {
            <#storage as #h1::wire::head::Storage<#schema, #line_type>>::owned(
                #owner, #layout, #params, #raw,
            )
        } {
            Ok(#projected) => #projected,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(#error),
        };
        let #open = match #admit {
            Ok(#open) => #open,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(
                #h1::wire::Failure::Admission(#error),
            ),
        };
        let #selected = #selected.cast::<#raw_type>();
        let #body_slot = unsafe {
            #http::o3::mem::slot::Vacant::new(&mut *
                ::core::ptr::addr_of_mut!((*#selected).body).cast())
        };
        let #receiver = match <#receiving>::start(#body_slot, (), #decoder, #open) {
            Ok(#receiver) => #receiver,
            Err(#never) => match #never {},
        };
        drop(#receiver.into_uninit());
        unsafe {
            ::core::ptr::addr_of_mut!((*#selected).fields).write(#projected);
            ::core::ptr::addr_of_mut!((*#selected).response).write(#response);
            ::core::ptr::addr_of_mut!((*#selected).exchange).write(#exchange);
            ::core::ptr::addr_of_mut!((*#selected).id).write(());
            ::core::ptr::addr_of_mut!((*#selected).account).write(());
            ::core::ptr::addr_of_mut!((*#selected).frame).write(#frame);
        }
        drop(#payload_owner.into_uninit());
        unsafe { ::core::ptr::addr_of_mut!((*#selected).tag).write(#input_tag); }
        let #h1::session::raw::Input {
            tag: #request_tag, fields: #fields, body: #body, ingress: #payload, ..
        } = unsafe { &mut *#selected };
        if <#codec as #core::body::Codec<'d>>::INTAKE == #core::body::Intake::Retain {
            if let Err(#error) = #payload.append_to(#body, &mut #proof) {
                let #failure = match #error {
                    #core::body::flow::PushError::Body(#error) =>
                        #h1::wire::Failure::Admission(#error),
                    #core::body::flow::PushError::Codec(#error) => {
                        let (#parts, #error) = #error.into_parts();
                        drop(#parts);
                        #h1::wire::Failure::Assembly(#error)
                    }
                };
                #abandon
                #release_ingress
                break #head #h1::wire::parsing::Rejection::Failed(#failure);
            }
        }
        drop(#proof);
        #rest.consume_max(#used);
        if #expectation.is_continue() { #continued }
        *#capture = ::core::default::Default::default();
        return ::core::ops::ControlFlow::Break(
            #h1::session::drive::Finish::Idle(#native),
        );
    }
}

fn sync_input(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    schema: &TokenStream,
    fixed: bool,
    finish: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let payload_ranges = names.local("payload_ranges");
    let http = &paths.http;
    let h1 = &paths.h1;
    let route = &context.plan.entries[index].entry.route;
    let state = &plan.state.name;
    let (codec, receiving, layout) =
        receiving_types(paths, names, &plan.state.tag, schema, None, false, fixed);
    let phase = if fixed { "Fixed" } else { "Chunked" };
    let variant = format_ident!("Input{phase}{index:04}");
    let [
        request,
        selected,
        request_tag,
        fields,
        body,
        head,
        frame,
        response,
        exchange,
        chunked,
        payload,
        rest,
        body_progress,
        complete,
        parts,
        proof,
        owner,
        amount,
        source,
        error,
        failure,
        lifecycle,
        deferred_action,
        native,
        output,
        clock,
        date,
        used,
        body_len,
    ] = names.locals([
        "request",
        "selected",
        "request_tag",
        "fields",
        "body",
        "head",
        "frame",
        "response",
        "exchange",
        "chunked",
        "payload",
        "rest",
        "body_progress",
        "complete",
        "parts",
        "proof",
        "owner",
        "amount",
        "body_source",
        "error",
        "failure",
        "lifecycle",
        "deferred_action",
        "native",
        "output",
        "clock",
        "date",
        "used",
        "body_len",
    ]);
    let wire = if fixed {
        quote!(unsafe { #frame.resume::<#codec>(
            #rest.as_slice(), #body.declared(), #body.scan(), #payload, #payload_ranges,
        ) })
    } else {
        quote!(unsafe { #chunked.resume::<#codec>(
            #rest.as_slice(),
            &const { #http::h1::chunk::Limit::with_body(<#route>::MAX_BODY) },
            #body.scan(), #payload, #payload_ranges,
        ) })
    };
    let wire_error = if fixed {
        quote!(#h1::wire::Failure::Fixed(#error))
    } else {
        quote!(#h1::wire::Failure::Chunk(#error))
    };
    let wire_cancel = sync_abandon(
        paths,
        names,
        &receiving,
        &codec,
        quote!(&mut #core::life::Mode::body(#lifecycle, #exchange)),
    );
    let append_cancel = sync_abandon(paths, names, &receiving, &codec, quote!(&mut #proof));
    let release_ingress = release_ingress(names);
    let close_failed = rejected(
        paths,
        names,
        false,
        quote!(#h1::wire::parsing::Rejection::Failed(
            #h1::wire::Failure::Admission(#error),
        )),
        quote!(drop(#head); #release_ingress),
    );
    quote! {
        #state::#variant { .. } => {
            let #selected = ::core::ptr::from_mut(&mut *#request).cast::<#layout>();
            let #h1::session::raw::Input {
                tag: #request_tag, fields: #fields, body: #body, frame: #frame,
                response: #response, exchange: #exchange, ingress: #payload, ..
            } = unsafe { &mut *#selected };
            let #exchange = *#exchange;
            let #response = *#response;
            let #complete = match #wire {
                Ok(#complete) => #complete,
                Err(#error) => {
                    let #error = #wire_error;
                    #wire_cancel
                    #exchange.retire(#lifecycle, #core::life::Outcome::Cancelled);
                    #release_ingress
                    #payload_ranges.clear();
                    #core::life::Mode::diagnostic(#lifecycle, &#error);
                    *#deferred_action = Some(#error.body());
                    return ::core::ops::ControlFlow::Break(
                        #h1::session::drive::Finish::Idle(#native),
                    );
                }
            };
            *#body_progress = #h1::server::deadline::Body::Progress;
            if #complete.is_none() { #rest.consume_max(usize::MAX); }
            let mut #proof = #core::life::Mode::body(#lifecycle, #exchange);
            if <#codec as #core::body::Codec<'d>>::INTAKE == #core::body::Intake::Retain {
                if let Err(#error) = #payload.append_to(#body, &mut #proof) {
                    let #failure = match #error {
                        #core::body::flow::PushError::Body(#error) =>
                            #h1::wire::Failure::Admission(#error),
                        #core::body::flow::PushError::Codec(#error) => {
                            let (#parts, #error) = #error.into_parts();
                            drop(#parts);
                            #h1::wire::Failure::Assembly(#error)
                        }
                    };
                    #append_cancel
                    drop(#proof);
                    #core::life::Mode::diagnostic(#lifecycle, &#failure);
                    #core::life::sequence::Mode::reject(#lifecycle, #exchange);
                    #release_ingress
                    #payload_ranges.clear();
                    *#deferred_action = Some(#failure.body());
                    return ::core::ops::ControlFlow::Break(
                        #h1::session::drive::Finish::Idle(#native),
                    );
                }
            }
            drop(#proof);
            let Some(#complete) = #complete else {
                return ::core::ops::ControlFlow::Break(
                    #h1::session::drive::Finish::Idle(#native),
                );
            };
            let #date = #clock.load();
            #core::life::Mode::observe(
                #lifecycle, #core::life::Event::InputFinished(#exchange),
            );
            let #used = #complete.consumed;
            let #body_len = #complete.body_len;
            *#request_tag = 0;
            let #head = unsafe {
                #http::o3::mem::slot::Vacant::new(
                    &mut *::core::ptr::from_mut(&mut *#fields).cast(),
                ).assume_init()
            };
            let #owner = unsafe {
                #http::o3::mem::slot::Vacant::new(
                    &mut *::core::ptr::from_mut(&mut *#body).cast(),
                ).assume_init()
            };
            let #source = match <#receiving>::into_buffered(#owner, #body_len) {
                Ok(#source) => #source,
                Err(#error) => {
                    let (#owner, #error) = #error.into_parts();
                    let #amount = <#receiving>::release_buffered(#owner);
                    if <#codec as #core::body::Codec<'d>>::INTAKE != #core::body::Intake::Scan {
                        #core::body::credit::Evidence::released(
                            &mut #core::life::Mode::body(#lifecycle, #exchange),
                            #amount, #core::body::credit::Disposition::Discarded,
                        );
                    }
                    let #output = #native;
                    #close_failed
                }
            };
            #release_ingress
            let #amount = #source.retained();
            if <#codec as #core::body::Codec<'d>>::INTAKE != #core::body::Intake::Scan {
                #core::body::credit::Evidence::released(
                    &mut #core::life::Mode::body(#lifecycle, #exchange),
                    #amount, #core::body::credit::Disposition::Admitted,
                );
            }
            #finish
        }
    }
}

pub(super) fn duplex_body(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    index: usize,
    environment: TokenStream,
    input_kind: BodyInput,
    fresh: bool,
    projection: TokenStream,
    application: TokenStream,
    wrap: TokenStream,
    upgrade: bool,
    wire: TokenStream,
    target: TokenStream,
    authority: TokenStream,
    admission: TokenStream,
    advance: TokenStream,
    release_head: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let route = &context.plan.entries[index].entry.route;
    let state = context.plan.spec.state.ty();
    let request = quote!(<#route as #core::duplex::Route<#environment, #state>>::Request);
    let policy = quote!(<#request as #core::route::Schema>::Body);
    let [
        native,
        output,
        value,
        projected,
        ready,
        input,
        raw,
        error,
        response,
        payload_ranges,
        exchange,
        lifecycle,
        session,
        handoff,
        transitions,
        staged,
        capture,
        checkpoint,
        deferred_action,
        response_body,
    ] = names.locals([
        "native",
        "output",
        "value",
        "projected",
        "ready",
        "input",
        "raw",
        "error",
        "response",
        "payload_ranges",
        "exchange",
        "lifecycle",
        "session",
        "handoff",
        "transitions",
        "staged",
        "capture",
        "checkpoint",
        "deferred_action",
        "response_body",
    ]);
    let release_projected = fresh.then(|| quote!(drop(#projected);));
    let opening_label = names.lifetime("opening");
    let projected_view = upgrade.then(|| {
        quote! {
            let #projected = <<#request as #core::route::Schema>::Head
                as #core::request::raw::Read<#request>>::view(&#projected);
        }
    });
    let empty_terminal = terminal(names, quote!(#h1::session::drive::Finish::Flush));
    let owned_terminal = terminal(names, quote!(#h1::session::drive::Finish::Owned));
    let fixed = quote!(#response_body);

    let kind = if upgrade {
        quote!(#http::h1::switch::Kind::Upgrade)
    } else {
        quote!(#http::h1::switch::Kind::Connect)
    };
    let input_finished = fresh.then(|| {
        quote! {
            #core::life::Mode::observe(
                #lifecycle, #core::life::Event::InputFinished(#exchange),
            );
        }
    });
    let route_rejected = rejected(
        paths,
        names,
        fresh,
        quote!(#h1::wire::parsing::Rejection::Failed(
            #error,
        )),
        TokenStream::new(),
    );
    let opening = if upgrade {
        let rejection = rejected(paths, names, fresh, quote!(#error), TokenStream::new());
        quote! {
            // SAFETY: these admission spans belong to the unchanged full head.
            if let Err(#error) = unsafe {
                #h1::wire::head::open_upgrade(
                    &#raw, #native.get_mut().header(), #admission,
                    #wire, #target, #authority,
                )
            } {
                drop(#raw);
                #release_head
                let #output = #native;
                #rejection
            }
        }
    } else {
        TokenStream::new()
    };
    let finish = if upgrade {
        quote!(#empty_terminal)
    } else {
        quote! {
            let #response_body = #http::payload::fixed::Body::new(
                #response.version().connect(),
            );
            if #http::o3::buffer::write::Sink::write_slice(
                &mut #native.get_mut().header(), #response_body.as_slice(),
            ).is_ok() {
                #empty_terminal
            }
            let #native =
                #fiber::dope::manifold::network::listener::conn::write::Output::stage(
                    #native, #fixed,
                );
            #owned_terminal
        }
    };
    let branches = [false, true].map(|owned| {
        let release_value = owned.then(|| quote!(drop(#value);));
        let ready_value = if owned {
            quote!(let #ready = <#policy as #core::body::Policy>::borrow(&#value);)
        } else if let BodyInput::Empty(origin) = &input_kind {
            quote!(let #ready = <#policy as #core::body::Policy>::empty_at(#origin);)
        } else { TokenStream::new() };
        quote! {
            let #raw = #opening_label: {
                let #error = {
                    let #projected = #projection;
                    #projected_view
                    #ready_value
                    let #error = match <#request as #core::route::Project>::try_view(&#projected, #ready) {
                        Ok(#input) => break #opening_label
                            <#route as #core::duplex::Route<#environment, #state>>::open(
                                #input, #application,
                            ),
                        Err(#error) => #h1::wire::Failure::route::<#request>(#error),
                    };
                    #error
                };
                #release_value
                #release_head
                let #output = #native;
                #route_rejected
            };
            #release_value
            #opening
            let #raw = #core::duplex::machine::Machine::new(#wrap);
            #release_head
            #input_finished
            #core::life::sequence::Mode::commit(
                #lifecycle, #session, #exchange, 0,
                ::core::default::Default::default(),
            );
            #exchange.retire(#lifecycle, #core::life::Outcome::Completed);
            if let Err(#error) = #advance {
                #payload_ranges.clear();
                let #error = #h1::wire::Failure::Input(#error);
                #core::life::Mode::diagnostic(#lifecycle, &#error);
                *#deferred_action = Some(#error.body());
                drop(#raw);
                #native.get_mut().truncate(#checkpoint);
                *#capture = ::core::default::Default::default();
                return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
            }
            #payload_ranges.clear();
            match #h1::switch::Engine::try_stage(
                #transitions, #h1::switch::Transition::new(#kind, #raw),
            ) {
                Ok(#staged) => *#handoff = Ok(Some(#staged)),
                Err(#error) => {
                    *#handoff = Err(#h1::pump::Reject::Switch {
                        actual: #error.mode(),
                        attempted: #error.attempted(),
                    });
                    drop(#error);
                    #native.get_mut().truncate(#checkpoint);
                    *#capture = ::core::default::Default::default();
                    return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
                }
            }
            *#capture = ::core::default::Default::default();
            #finish
        }
    });
    let [borrowed, owned] = branches;
    match input_kind {
        BodyInput::Empty(_) => borrowed,
        BodyInput::Borrowed(normalize) => {
            let failure = policy_failed(
                paths,
                names,
                fresh,
                quote!(<#policy as #core::body::Policy>::reject_fresh(&#error)),
                quote!(#release_projected #release_head),
                TokenStream::new(),
            );
            quote! {
                match #normalize {
                    Ok(::core::ops::ControlFlow::Continue(#ready)) => { #borrowed }
                    Ok(::core::ops::ControlFlow::Break(#value)) => { #owned }
                    Err(#error) => {
                        let #output = #native;
                        #failure
                    }
                }
            }
        }
        BodyInput::Owned { normalize, .. } => {
            let failure = policy_failed(
                paths,
                names,
                fresh,
                quote!(<<#policy as #core::body::Policy>::Codec<'d>
                    as #core::body::Buffered<'d>>::reject_buffered(&#error)),
                quote!(drop(#value); #release_projected #release_head),
                TokenStream::new(),
            );
            quote! {
                match #normalize {
                    Ok(#value) => { #owned }
                    Err(#error) => {
                        let (#value, #error) = #error.into_parts();
                        let #output = #native;
                        #failure
                    }
                }
            }
        }
    }
}

fn receiving_types(
    paths: &Paths,
    names: &Generics,
    tag: &syn::Ident,
    schema: &TokenStream,
    task: Option<&crate::app::serve::Fiber<'_>>,
    finished: bool,
    fixed: bool,
) -> (TokenStream, TokenStream, TokenStream) {
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let identity = names.ident("__ID");
    let (fields, codec, id, account, amount) = if let Some(task) = task {
        let account = if matches!(task.body, crate::app::inputs::Body::Discarded) {
            quote!(())
        } else {
            quote!(#core::body::credit::raw::Account)
        };
        (
            quote!(<#schema as #core::route::Own>::Fields<'d>),
            quote!(<#schema as #core::route::Own>::Codec<'d>),
            quote!(#http::request::Id<'d>),
            account,
            quote!(<<#schema as #core::route::Own>::Codec<'d>
                as #core::body::Codec<'d>>::Credit),
        )
    } else {
        (
            quote!(<<#schema as #core::route::Schema>::Head
                as #core::request::raw::Projection<#schema>>::Data<
                    #http::o3::buffer::storage::Shared>),
            quote!(<<#schema as #core::route::Schema>::Body
                as #core::body::Policy>::Codec<'d>),
            quote!(()),
            quote!(()),
            quote!(<<<#schema as #core::route::Schema>::Body
                as #core::body::Policy>::Codec<'d> as #core::body::Codec<'d>>::Parts),
        )
    };
    let phase = if finished {
        quote!(#core::body::admit::Finished)
    } else {
        quote!(#core::body::admit::Open)
    };
    let bound = (fixed && !finished).then(|| quote!(, ::core::num::NonZero<usize>));
    let body = quote!(#core::body::Receiving<'d, #codec, #phase, #amount #bound>);
    let frame = if fixed {
        quote!(#h1::wire::body::fixed::Fixed)
    } else {
        quote!(())
    };
    let raw = if finished {
        quote!(#h1::session::raw::Receiving)
    } else {
        quote!(#h1::session::raw::Input)
    };
    let ingress = (!finished).then(|| {
        quote!(#core::body::ingress::Ingress<'d,
        <#codec as #core::body::Codec<'d>>::Buffer>,)
    });
    let layout = quote!(#raw<#tag,
        #fields, #h1::wire::response::Context,
        #core::life::exchange::Id<
            #fiber::dope::manifold::network::listener::conn::Id<'d, #identity>, u64>,
        #id, #account, #body, #ingress #frame>);
    (codec, body, layout)
}

fn task_abandon(
    paths: &Paths,
    names: &Generics,
    receiving: &TokenStream,
    owned: bool,
    after: TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let [
        fields,
        request_tag,
        ledger,
        proof,
        loan,
        release,
        reason,
        error,
    ] = names.locals([
        "fields",
        "request_tag",
        "ledger",
        "proof",
        "loan",
        "release",
        "reason",
        "error",
    ]);
    let consume = (!owned).then(|| quote!(let #loan = unsafe { #loan.into_slot() };));
    quote! {
        *#request_tag = 0;
        #consume
        let #release = <#receiving>::release(#loan);
        unsafe { ::core::ptr::drop_in_place(#fields); }
        let #reason = match #release.try_abandon(&mut #ledger, #proof) {
            Ok(()) => #reason,
            Err(#error) => #h1::wire::Failure::task_credit(#error),
        };
        #after
        return Err(#reason);
    }
}

fn task_push(
    paths: &Paths,
    names: &Generics,
    receiving: &TokenStream,
    codec: &TokenStream,
    retained: bool,
    after: TokenStream,
) -> TokenStream {
    if !retained {
        return TokenStream::new();
    }
    let core = &paths.core;
    let h1 = &paths.h1;
    let [
        body,
        ledger,
        proof,
        loan,
        payload,
        limits,
        error,
        owner,
        reason,
    ] = names.locals([
        "body", "ledger", "proof", "loan", "payload", "limits", "error", "owner", "reason",
    ]);
    let abandon = task_abandon(paths, names, receiving, false, after);
    quote! {
        let #limits = #core::body::credit::Limits::new(
            #body.max_body(), #core::body::DEFAULT_MAX_REQUEST_CHUNKS,
        );
        let mut #loan = unsafe { #ledger.bind_mut(&mut *#body) };
        if let Err(#error) = #payload.push_to(
            &mut #loan, &mut #ledger, &mut #proof, #limits, #limits,
        ) {
            let #reason = match #error {
                #core::body::flow::PushError::Body(#error) =>
                    #h1::wire::Failure::task_body(#error),
                #core::body::flow::PushError::Codec(#error) => {
                    let (#owner, #error) = #error.into_parts();
                    drop(#owner);
                    #h1::wire::Failure::Route(
                        <#codec as #core::body::Codec<'d>>::reject_push(&#error),
                    ).body()
                }
            };
            #abandon
        }
    }
}

fn task_pending(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    fiber_plan: &crate::app::serve::Fiber<'_>,
    storage: &TokenStream,
    line_type: &TokenStream,
    fixed: bool,
    continued: &TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let index = plan.operations[index];
    let route = &context.plan.entries[index].entry.route;
    let app = context.plan.spec.state.ty();
    let schema = quote!(
        <#route as #fiber::manifold::runtime::TaskRoute<'d, #app>>::Request
    );
    let tag = &plan.state.tag;
    let (codec, receiving, raw_type) =
        receiving_types(paths, names, tag, &schema, Some(fiber_plan), false, fixed);
    let phase = if fixed { "Fixed" } else { "Chunked" };
    let input_tag = format_ident!("{tag}Input{phase}{index:04}");
    let work_tag = format_ident!("{tag}Work{phase}{index:04}");
    let [
        selected,
        owner,
        projected,
        head_loan,
        head_len,
        layout,
        params,
        raw,
        fields,
        request_id,
        open,
        body_slot,
        receiver,
        decoder,
        declared,
        frame,
        response,
        exchange,
        request_tag,
        body,
        account,
        ledger,
        proof,
        loan,
        error,
        reason,
        outcome,
        payload,
        rest,
        used,
        expectation,
        capture,
        native,
    ] = names.locals([
        "selected",
        "owner",
        "projected",
        "head_loan",
        "head_len",
        "layout",
        "params",
        "raw",
        "fields",
        "request_id",
        "open",
        "body_slot",
        "receiver",
        "decoder",
        "declared",
        "frame",
        "response",
        "exchange",
        "request_tag",
        "body",
        "account",
        "ledger",
        "proof",
        "loan",
        "error",
        "reason",
        "outcome",
        "payload",
        "rest",
        "used",
        "expectation",
        "capture",
        "native",
    ]);
    let head = names.lifetime("head");
    let admit = if fixed {
        quote!(#core::body::admit::Track::<#core::body::admit::Open,
        ::core::num::NonZero<usize>>::try_fixed(
            #declared, <#route>::MAX_BODY,
            <#schema as #core::route::Schema>::BODY_RETENTION,
        ))
    } else {
        quote!(#core::body::admit::Plan::new(
            <#schema as #core::route::Schema>::BODY_RETENTION,
            <#route>::MAX_BODY, #core::body::admit::Length::Unknown,
        ).try_open(<#route>::MAX_BODY))
    };
    let retained = !matches!(fiber_plan.body, crate::app::inputs::Body::Discarded);
    let release_ingress = release_ingress(names);
    let payload_owner = names.local("payload_owner");
    let push = task_push(
        paths,
        names,
        &receiving,
        &codec,
        retained,
        release_ingress.clone(),
    );
    let abandon = task_abandon(paths, names, &receiving, false, release_ingress);
    let poll = matches!(fiber_plan.body, crate::app::inputs::Body::Json).then(|| {
        quote! {
            let #loan = unsafe { #ledger.bind_mut(&mut *#body) };
            match <#receiving>::step_open(
                #loan, &mut #ledger, &mut #proof,
                #core::body::DEFAULT_BUILD_STEP_BUDGET,
            ) {
                ::core::task::Poll::Pending => *#request_tag = #work_tag,
                ::core::task::Poll::Ready(Ok(())) => {}
                ::core::task::Poll::Ready(Err(#error)) => {
                    let #reason = #h1::wire::Failure::Route(
                        <#codec as #core::body::Codec<'d>>::reject(&#error),
                    ).body();
                    let #loan = unsafe { #ledger.bind_mut(&mut *#body) };
                    #abandon
                }
            }
        }
    });
    let account_init = if retained {
        quote!(#core::body::credit::raw::Account::new())
    } else {
        quote!(())
    };
    let initial = if retained {
        quote! {
            let #h1::session::raw::Input {
                tag: #request_tag, fields: #fields, body: #body, account: #account,
                ingress: #payload, ..
            } = unsafe { &mut *#selected };
            let #outcome = #account.scope(|mut #ledger| {
                let mut #proof = #proof;
                #push
                #poll
                Ok(())
            });
            if let Err(#reason) = #outcome {
                break #head #h1::wire::parsing::Rejection::Close(#reason);
            }
        }
    } else {
        quote!(drop(#proof);)
    };
    quote! {
        let #owner = match <#storage as #h1::wire::head::Storage<
            #schema, #line_type,
        >>::retain(#head_loan, #head_len) {
            Ok(#owner) => #owner,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(#error),
        };
        let #projected = match unsafe {
            <#storage as #h1::wire::head::Storage<#schema, #line_type>>::owned(
                #owner, #layout, #params, #raw,
            )
        } {
            Ok(#projected) => #projected,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(#error),
        };
        let #open = match #admit {
            Ok(#open) => #open,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(
                #h1::wire::Failure::Admission(#error),
            ),
        };
        let #fields = match <#schema as #core::route::Own>::fields(
            #projected, #request_id,
        ) {
            Ok(#fields) => #fields,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Close(
                #h1::wire::Failure::Route(
                    <#schema as #core::route::Own>::reject(#error),
                ).body(),
            ),
        };
        let #selected = #selected.cast::<#raw_type>();
        let #body_slot = unsafe {
            #http::o3::mem::slot::Vacant::new(&mut *
                ::core::ptr::addr_of_mut!((*#selected).body).cast())
        };
        let #receiver = match <#receiving>::start(
            #body_slot, <#codec as #core::body::Codec<'d>>::context(#request_id),
            #decoder, #open,
        ) {
            Ok(#receiver) => #receiver,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Close(
                #h1::wire::Failure::Route(
                    <#codec as #core::body::Codec<'d>>::reject_init(&#error),
                ).body(),
            ),
        };
        drop(#receiver.into_uninit());
        unsafe {
            ::core::ptr::addr_of_mut!((*#selected).fields).write(#fields);
            ::core::ptr::addr_of_mut!((*#selected).response).write(#response);
            ::core::ptr::addr_of_mut!((*#selected).exchange).write(#exchange);
            ::core::ptr::addr_of_mut!((*#selected).id).write(#request_id);
            ::core::ptr::addr_of_mut!((*#selected).account)
                .write(#account_init);
            ::core::ptr::addr_of_mut!((*#selected).frame).write(#frame);
        }
        drop(#payload_owner.into_uninit());
        unsafe { ::core::ptr::addr_of_mut!((*#selected).tag).write(#input_tag); }
        #initial
        #rest.consume_max(#used);
        if #expectation.is_continue() { #continued }
        *#capture = ::core::default::Default::default();
        return ::core::ops::ControlFlow::Break(
            #h1::session::drive::Finish::Idle(#native),
        );
    }
}

fn task_complete(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    task_plan: crate::app::serve::Task<'_, '_>,
    fiber_plan: &crate::app::serve::Fiber<'_>,
    receiving: &TokenStream,
    consumed: Option<TokenStream>,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let route = &context.plan.entries[index].entry.route;
    let app = context.plan.spec.state.ty();
    let schema = quote!(
        <#route as #fiber::manifold::runtime::TaskRoute<'d, #app>>::Request
    );
    let flat = crate::app::serve::flat::name(context.plan.spec, false);
    let future_variant = task_plan.phase("Future");
    let maker_index = syn::Index::from(fiber_plan.slot);
    let [
        fields,
        request_tag,
        loan,
        ready,
        value,
        release,
        input,
        body_len,
        ledger,
        proof,
        request_id,
        tasks,
        destination,
        future,
        task,
        makers,
        application_state,
        timer,
        quotas,
        exchange,
        lifecycle,
        capture,
        rest,
        payload_ranges,
        connection,
        reply_context,
    ] = names.locals([
        "fields",
        "request_tag",
        "loan",
        "ready",
        "value",
        "release",
        "input",
        "body_len",
        "ledger",
        "proof",
        "request_id",
        "tasks",
        "destination",
        "future",
        "task",
        "makers",
        "application_state",
        "timer",
        "quotas",
        "exchange",
        "lifecycle",
        "capture",
        "rest",
        "payload_ranges",
        "connection",
        "reply_context",
    ]);
    let discarded = matches!(fiber_plan.body, crate::app::inputs::Body::Discarded);
    let input_scope = names.lifetime("input_body");
    let exit = if discarded {
        quote!(break #input_scope)
    } else {
        quote!(return)
    };
    let unavailable = quote! {
        drop(#input);
        #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
        *#capture = ::core::default::Default::default();
        #exit Err(#http::h1::codec::canned::SERVICE_UNAVAILABLE);
    };
    let check = task_plan.quota().map(|index| {
        quote! {
            if #quotas[#index] == 0 { #unavailable }
        }
    });
    let debit = task_plan.quota().map(|index| quote!(#quotas[#index] -= 1;));
    let advance = consumed.map(|consumed| {
        quote! {
            #rest.consume_max(#consumed);
            #payload_ranges.clear();
        }
    });
    let park = super::task::park(context, plan, quote!(#task));
    let finish = if discarded {
        quote!(let #value = <#receiving>::finish_buffered(#loan, #ready);)
    } else {
        quote!(let (#value, #release) = <#receiving>::finish(#loan, #ready);)
    };
    let admit = if discarded {
        quote!(#core::body::credit::Evidence::released(&mut #proof,
            ::core::default::Default::default(),
            #core::body::credit::Disposition::Admitted);)
    } else {
        quote!(#core::body::credit::Admitted::admit(#release, &mut #ledger, &mut #proof);)
    };
    quote! {
        let #fields = unsafe { ::core::ptr::read(#fields) };
        *#request_tag = 0;
        #finish
        let #input: <#schema as #core::route::Own>::Input<'d> =
            <#schema as #core::route::Own>::finish(
                #fields, #value, #body_len, #request_id,
            ).into();
        #core::body::credit::Evidence::build_ready(&mut #proof);
        #admit
        drop(#proof);
        #check
        let Some(#destination) = #tasks.admit() else { #unavailable };
        let #future = (#makers.#maker_index)((#input, #application_state, #timer));
        let #task = #destination.insert(#flat::#future_variant {
            future: #future, id: #request_id, response: #reply_context,
        });
        #debit
        #park
        #core::life::Mode::observe(
            #lifecycle, #core::life::Event::TaskAdmitted(#exchange),
        );
        #advance
        *#connection = #connection.join(#reply_context.connection());
        *#capture = ::core::default::Default::default();
        Ok(::core::task::Poll::Ready(()))
    }
}

fn task_work(
    paths: &Paths,
    names: &Generics,
    state: &syn::Ident,
    variant: &syn::Ident,
    input_tag: &syn::Ident,
    layout: &TokenStream,
    receiving: &TokenStream,
    codec: &TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    let payload = names.local("payload");
    let payload_ranges = names.local("payload_ranges");
    let release_ingress = release_ingress(names);
    let [
        request,
        selected,
        request_tag,
        fields,
        body,
        account,
        exchange,
        ledger,
        proof,
        loan,
        error,
        reason,
        outcome,
        lifecycle,
        deferred_action,
        rest,
        native,
    ] = names.locals([
        "request",
        "selected",
        "request_tag",
        "fields",
        "body",
        "account",
        "exchange",
        "ledger",
        "proof",
        "loan",
        "error",
        "reason",
        "outcome",
        "lifecycle",
        "deferred_action",
        "rest",
        "native",
    ]);
    let abandon = task_abandon(
        paths,
        names,
        receiving,
        false,
        quote! {
            #core::life::sequence::Mode::reject(#lifecycle, #exchange);
            #release_ingress
            #payload_ranges.clear();
        },
    );
    quote! {
        #state::#variant { .. } => {
            let #selected = ::core::ptr::from_mut(&mut *#request).cast::<#layout>();
            let #h1::session::raw::Input {
                tag: #request_tag, fields: #fields, body: #body, account: #account,
                exchange: #exchange, ingress: #payload, ..
            } = unsafe { &mut *#selected };
            let #exchange = *#exchange;
            let #outcome = #account.scope(|mut #ledger| {
                let mut #proof = #core::life::Mode::body(#lifecycle, #exchange);
                let #loan = unsafe { #ledger.bind_mut(&mut *#body) };
                match <#receiving>::step_open(
                    #loan, &mut #ledger, &mut #proof,
                    #core::body::DEFAULT_BUILD_STEP_BUDGET,
                ) {
                    ::core::task::Poll::Pending => Ok(::core::task::Poll::Pending),
                    ::core::task::Poll::Ready(Ok(())) => {
                        *#request_tag = #input_tag;
                        Ok(::core::task::Poll::Ready(()))
                    }
                    ::core::task::Poll::Ready(Err(#error)) => {
                        let #reason = #h1::wire::Failure::Route(
                            <#codec as #core::body::Codec<'d>>::reject(&#error),
                        ).body();
                        let #loan = unsafe { #ledger.bind_mut(&mut *#body) };
                        #abandon
                    }
                }
            });
            match #outcome {
                Err(#reason) => {
                    *#deferred_action = Some(#reason);
                    return ::core::ops::ControlFlow::Break(
                        #h1::session::drive::Finish::Idle(#native),
                    );
                }
                Ok(::core::task::Poll::Pending) => return ::core::ops::ControlFlow::Break(
                    #h1::session::drive::Finish::Idle(#native),
                ),
                Ok(::core::task::Poll::Ready(())) => {
                    if #rest.as_slice().is_empty() {
                        return ::core::ops::ControlFlow::Break(
                            #h1::session::drive::Finish::Idle(#native),
                        );
                    }
                    return ::core::ops::ControlFlow::Continue(#native);
                }
            }
        }
    }
}

fn task_finish(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    task_plan: crate::app::serve::Task<'_, '_>,
    fiber_plan: &crate::app::serve::Fiber<'_>,
    state: &syn::Ident,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let route = &context.plan.entries[index].entry.route;
    let app = context.plan.spec.state.ty();
    let schema = quote!(<#route as #fiber::manifold::runtime::TaskRoute<'d, #app>>::Request);
    let (codec, receiving, layout) = receiving_types(
        paths,
        names,
        &plan.state.tag,
        &schema,
        Some(fiber_plan),
        true,
        false,
    );
    let variant = format_ident!("Finish{index:04}");
    let [
        request,
        selected,
        request_tag,
        fields,
        body,
        account,
        response,
        reply_context,
        exchange,
        request_id,
        ledger,
        proof,
        loan,
        ready,
        body_len,
        reason,
        error,
        outcome,
        lifecycle,
        capture,
        deferred_action,
        rest,
        native,
        active,
    ] = names.locals([
        "request",
        "selected",
        "request_tag",
        "fields",
        "body",
        "account",
        "response",
        "reply_context",
        "exchange",
        "request_id",
        "ledger",
        "proof",
        "loan",
        "ready",
        "body_len",
        "reason",
        "error",
        "outcome",
        "lifecycle",
        "capture",
        "deferred_action",
        "rest",
        "native",
        "active",
    ]);
    let failed = task_abandon(
        paths,
        names,
        &receiving,
        false,
        quote! {
            #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
            *#capture = ::core::default::Default::default();
        },
    );
    let complete = task_complete(
        paths, context, plan, index, task_plan, fiber_plan, &receiving, None,
    );
    let present = plan.active_present(quote!(&*#active));
    quote! {
        #state::#variant { .. } => {
            let #selected = ::core::ptr::from_mut(&mut *#request).cast::<#layout>();
            let #h1::session::raw::Receiving {
                tag: #request_tag, fields: #fields, body: #body, account: #account,
                response: #response, exchange: #exchange, id: #request_id, ..
            } = unsafe { &mut *#selected };
            let #exchange = *#exchange;
            let #request_id = *#request_id;
            let #reply_context = *#response;
            let #outcome = #account.scope(|mut #ledger| {
                let mut #proof = #core::life::Mode::body(#lifecycle, #exchange);
                let #loan = unsafe { #ledger.bind_mut(&mut *#body) };
                let #ready = match <#receiving>::step_finished(
                    #loan, &mut #ledger, &mut #proof,
                    #core::body::DEFAULT_BUILD_STEP_BUDGET,
                ) {
                    ::core::task::Poll::Pending => return Ok(::core::task::Poll::Pending),
                    ::core::task::Poll::Ready(Ok(#ready)) => #ready,
                    ::core::task::Poll::Ready(Err(#error)) => {
                        let #reason = #h1::wire::Failure::Route(
                            <#codec as #core::body::Codec<'d>>::reject(&#error),
                        ).body();
                        let #loan = unsafe { #ledger.bind_mut(&mut *#body) };
                        #failed
                    }
                };
                let #body_len = #body.len();
                let #loan = unsafe { #ledger.bind_mut(&mut *#body).into_slot() };
                #complete
            });
            match #outcome {
                Err(#reason) => {
                    *#deferred_action = Some(#reason);
                    return ::core::ops::ControlFlow::Break(
                        #h1::session::drive::Finish::Idle(#native),
                    );
                }
                Ok(::core::task::Poll::Pending) => return ::core::ops::ControlFlow::Break(
                    #h1::session::drive::Finish::Idle(#native),
                ),
                Ok(::core::task::Poll::Ready(())) => {
                    if #present || #rest.as_slice().is_empty() {
                        return ::core::ops::ControlFlow::Break(
                            #h1::session::drive::Finish::Idle(#native),
                        );
                    }
                    return ::core::ops::ControlFlow::Continue(#native);
                }
            }
        }
    }
}

fn task_input(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    task_plan: crate::app::serve::Task<'_, '_>,
    fiber_plan: &crate::app::serve::Fiber<'_>,
    state: &syn::Ident,
    fixed: bool,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let payload_ranges = names.local("payload_ranges");
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let route = &context.plan.entries[index].entry.route;
    let app = context.plan.spec.state.ty();
    let schema = quote!(<#route as #fiber::manifold::runtime::TaskRoute<'d, #app>>::Request);
    let tag = &plan.state.tag;
    let request_type = &plan.state.ty;
    let (codec, receiving, layout) =
        receiving_types(paths, names, tag, &schema, Some(fiber_plan), false, fixed);
    let (_, finished, finished_layout) =
        receiving_types(paths, names, tag, &schema, Some(fiber_plan), true, false);
    let phase = if fixed { "Fixed" } else { "Chunked" };
    let variant = format_ident!("Input{phase}{index:04}");
    let work_tag = format_ident!("{tag}Work{phase}{index:04}");
    let finish_tag = format_ident!("{tag}Finish{index:04}");
    let [
        request,
        selected,
        destination,
        request_tag,
        fields,
        body,
        account,
        response,
        reply_context,
        exchange,
        request_id,
        frame,
        chunked,
        payload,
        rest,
        body_progress,
        complete,
        ledger,
        proof,
        loan,
        error,
        reason,
        ready,
        used,
        body_len,
        release,
        outcome,
        lifecycle,
        capture,
        deferred_action,
        native,
        active,
    ] = names.locals([
        "request",
        "selected",
        "destination",
        "request_tag",
        "fields",
        "body",
        "account",
        "response",
        "reply_context",
        "exchange",
        "request_id",
        "frame",
        "chunked",
        "payload",
        "rest",
        "body_progress",
        "complete",
        "ledger",
        "proof",
        "loan",
        "error",
        "reason",
        "ready",
        "used",
        "body_len",
        "release",
        "outcome",
        "lifecycle",
        "capture",
        "deferred_action",
        "native",
        "active",
    ]);
    let wire = if fixed {
        quote!(unsafe { #frame.resume::<#codec>(
            #rest.as_slice(), #body.declared(), #body.scan(), #payload, #payload_ranges,
        ) })
    } else {
        quote!(unsafe { #chunked.resume::<#codec>(
            #rest.as_slice(),
            &const { #http::h1::chunk::Limit::with_body(<#route>::MAX_BODY) },
            #body.scan(), #payload, #payload_ranges,
        ) })
    };
    let wire_error = if fixed {
        quote!(#h1::wire::Failure::Fixed(#error))
    } else {
        quote!(#h1::wire::Failure::Chunk(#error))
    };
    let retained = !matches!(fiber_plan.body, crate::app::inputs::Body::Discarded);
    let input_scope = names.lifetime("input_body");
    let exit = if retained {
        quote!(return)
    } else {
        quote!(break #input_scope)
    };
    let release_ingress = release_ingress(names);
    let reject_partial = quote! {
        #core::life::sequence::Mode::reject(#lifecycle, #exchange);
        #release_ingress
        #payload_ranges.clear();
    };
    let push = task_push(
        paths,
        names,
        &receiving,
        &codec,
        retained,
        reject_partial.clone(),
    );
    let abandon_open = task_abandon(paths, names, &receiving, false, reject_partial);
    let terminal_error = quote! {
        #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
        *#capture = ::core::default::Default::default();
    };
    let close_error = if retained {
        task_abandon(paths, names, &receiving, true, terminal_error.clone())
    } else {
        quote! {
            drop(#loan);
            unsafe { ::core::ptr::drop_in_place(#fields); }
            #core::body::credit::Evidence::released(&mut #proof,
                ::core::default::Default::default(),
                #core::body::credit::Disposition::Discarded);
            drop(#proof);
            #terminal_error
            #exit Err(#reason);
        }
    };
    let finish_error = task_abandon(paths, names, &finished, true, terminal_error);
    let input_done = if matches!(fiber_plan.body, crate::app::inputs::Body::Json) {
        quote! {
            let #loan = unsafe { #ledger.bind_mut(&mut *#body) };
            let #complete = match (
                <#receiving>::step_open(#loan, &mut #ledger, &mut #proof,
                    #core::body::DEFAULT_BUILD_STEP_BUDGET),
                #complete,
            ) {
                (::core::task::Poll::Ready(Err(#error)), _) => {
                    let #reason = #h1::wire::Failure::Route(
                        <#codec as #core::body::Codec<'d>>::reject(&#error),
                    ).body();
                    let #loan = unsafe { #ledger.bind_mut(&mut *#body) };
                    #abandon_open
                }
                (::core::task::Poll::Pending, None) => {
                    *#request_tag = #work_tag;
                    return Ok(::core::task::Poll::Pending);
                }
                (::core::task::Poll::Ready(Ok(())), None) =>
                    return Ok(::core::task::Poll::Pending),
                (::core::task::Poll::Pending, Some(#complete))
                | (::core::task::Poll::Ready(Ok(())), Some(#complete)) => #complete,
            };
        }
    } else {
        quote! {
            let Some(#complete) = #complete else {
                #exit Ok(::core::task::Poll::Pending);
            };
        }
    };
    let end_work = matches!(
        fiber_plan.body,
        crate::app::inputs::Body::Json | crate::app::inputs::Body::Contiguous
    );
    let ready = if end_work {
        quote! {
            let #ready = match <#finished>::step_finished(
                #loan.reborrow(), &mut #ledger, &mut #proof,
                #core::body::DEFAULT_BUILD_STEP_BUDGET,
            ) {
                ::core::task::Poll::Pending => {
                    drop(#loan.into_uninit());
                    unsafe {
                        ::core::ptr::addr_of_mut!(
                            (*#selected.cast::<#finished_layout>()).frame
                        ).write(());
                    }
                    *#request_tag = #finish_tag;
                    drop(#proof);
                    #rest.consume_max(#used);
                    #payload_ranges.clear();
                    *#capture = ::core::default::Default::default();
                    return Ok(::core::task::Poll::Pending);
                }
                ::core::task::Poll::Ready(Ok(#ready)) => #ready,
                ::core::task::Poll::Ready(Err(#error)) => {
                    let #reason = #h1::wire::Failure::Route(
                        <#codec as #core::body::Codec<'d>>::reject(&#error),
                    ).body();
                    #finish_error
                }
            };
        }
    } else {
        quote!(let #ready = ();)
    };
    let complete_task = task_complete(
        paths,
        context,
        plan,
        index,
        task_plan,
        fiber_plan,
        &finished,
        Some(quote!(#used)),
    );
    let present = plan.active_present(quote!(&*#active));
    let body_owner = if retained {
        quote!(unsafe { #ledger.bind_mut(&mut *#body).into_slot() })
    } else {
        quote!(unsafe {
            #http::o3::mem::slot::Vacant::new(&mut *
                ::core::ptr::from_mut(&mut *#body)
                    .cast::<::core::mem::MaybeUninit<#receiving>>()).assume_init()
        })
    };
    let wire_drop = if retained {
        quote! {
            let #release = <#receiving>::release(#loan);
            unsafe { ::core::ptr::drop_in_place(#fields); }
            #release.discard(#proof);
        }
    } else {
        quote! {
            drop(#loan);
            unsafe { ::core::ptr::drop_in_place(#fields); }
            #core::body::credit::Evidence::released(&mut #proof,
                ::core::default::Default::default(),
                #core::body::credit::Disposition::Discarded);
            drop(#proof);
        }
    };
    let mutable_proof = (!retained).then(|| quote!(mut));
    let close = if retained {
        quote!(<#receiving>::close_exact_at)
    } else {
        quote!(<#receiving>::close_buffered_exact_at)
    };
    let process = quote! {
        let #complete = match #wire {
            Ok(#complete) => #complete,
            Err(#error) => {
                let #error = #wire_error;
                let #mutable_proof #proof = #core::life::Mode::body(#lifecycle, #exchange);
                *#request_tag = 0;
                let #loan = #body_owner;
                #wire_drop
                #exchange.retire(#lifecycle, #core::life::Outcome::Cancelled);
                #release_ingress
                #payload_ranges.clear();
                #core::life::Mode::diagnostic(#lifecycle, &#error);
                #exit Err(#error.body());
            }
        };
        *#body_progress = #h1::server::deadline::Body::Progress;
        if #complete.is_none() { #rest.consume_max(usize::MAX); }
        let mut #proof = #core::life::Mode::body(#lifecycle, #exchange);
        #push
        #input_done
        drop(#proof);
        #core::life::Mode::observe(
            #lifecycle, #core::life::Event::InputFinished(#exchange),
        );
        let mut #proof = #core::life::Mode::body(#lifecycle, #exchange);
        let #used = #complete.consumed;
        let #body_len = #complete.body_len;
        *#request_tag = 0;
        #release_ingress
        let #loan = #body_owner;
        let mut #loan = match unsafe { #close(#loan, #destination, #body_len) } {
            Ok(#loan) => #loan,
            Err(#error) => {
                let (#loan, #error) = #error.into_parts();
                let #reason = #h1::wire::Failure::task_body(#error);
                #close_error
            }
        };
        #ready
        #complete_task
    };
    let process = if retained {
        quote!(#account.scope(|mut #ledger| { #process }))
    } else {
        quote!(#input_scope: { #process })
    };
    quote! {
        #state::#variant { .. } => {
            const {
                assert!(::core::mem::size_of::<#request_type>()
                    >= ::core::mem::size_of::<#finished_layout>());
                assert!(::core::mem::align_of::<#request_type>()
                    >= ::core::mem::align_of::<#finished_layout>());
                assert!(::core::mem::offset_of!(#layout, body)
                    == ::core::mem::offset_of!(#finished_layout, body));
            }
            let #selected = ::core::ptr::from_mut(&mut *#request).cast::<#layout>();
            let #destination = unsafe {
                ::core::ptr::addr_of_mut!((*#selected.cast::<#finished_layout>()).body)
                    .cast::<::core::mem::MaybeUninit<#finished>>()
            };
            let #h1::session::raw::Input {
                tag: #request_tag, fields: #fields, body: #body, account: #account,
                response: #response, exchange: #exchange, id: #request_id,
                ingress: #payload, frame: #frame,
            } = unsafe { &mut *#selected };
            let #exchange = *#exchange;
            let #request_id = *#request_id;
            let #reply_context = *#response;
            let #outcome = #process;
            match #outcome {
                Err(#reason) => {
                    *#deferred_action = Some(#reason);
                    return ::core::ops::ControlFlow::Break(
                        #h1::session::drive::Finish::Idle(#native),
                    );
                }
                Ok(::core::task::Poll::Pending) => return ::core::ops::ControlFlow::Break(
                    #h1::session::drive::Finish::Idle(#native),
                ),
                Ok(::core::task::Poll::Ready(())) => {
                    if #present || #rest.as_slice().is_empty() {
                        return ::core::ops::ControlFlow::Break(
                            #h1::session::drive::Finish::Idle(#native),
                        );
                    }
                    return ::core::ops::ControlFlow::Continue(#native);
                }
            }
        }
    }
}

pub(super) fn fiber_body(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    task_plan: crate::app::serve::Task<'_, '_>,
    fiber_plan: &crate::app::serve::Fiber<'_>,
    storage: TokenStream,
    line_type: TokenStream,
    fresh: bool,
    admit_query: TokenStream,
    continue100: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let native = names.local("native");
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let operation = plan.operations[index];
    let entry = &context.plan.entries[operation];
    let route = &entry.entry.route;
    let application = context.plan.spec.state.ty();
    let request_type = quote!(
        <#route as #fiber::manifold::runtime::TaskRoute<'d, #application>>::Request
    );
    let codec = quote!(<#request_type as #core::route::Own>::Codec<'d>);
    let [payload_owner, decoder] = names.locals(["payload_owner", "decoder"]);
    let flat = crate::app::serve::flat::name(context.plan.spec, false);
    let future_variant = task_plan.phase("Future");
    let maker_index = syn::Index::from(fiber_plan.slot);
    let [
        response,
        exchange,
        request_id,
        reply_context,
        proof,
        payload_ranges,
        rest,
        ready,
        error,
        reason,
        capture,
        input,
        tasks,
        destination,
        future,
        task,
        makers,
        application_state,
        timer,
        quotas,
        lifecycle,
        connection,
        deferred_action,
        owner,
        head_loan,
        head_len,
        layout,
        params,
        raw,
        consumed,
        len,
        received,
        track,
        source,
        hold,
        ranges,
        head,
        body,
        start,
        value,
        rejection,
    ] = names.locals([
        "response",
        "exchange",
        "request_id",
        "reply_context",
        "proof",
        "payload_ranges",
        "rest",
        "ready",
        "error",
        "reason",
        "capture",
        "input",
        "tasks",
        "destination",
        "future",
        "task",
        "makers",
        "application_state",
        "timer",
        "quotas",
        "lifecycle",
        "connection",
        "deferred_action",
        "owner",
        "head_loan",
        "head_len",
        "layout",
        "params",
        "raw",
        "consumed",
        "len",
        "received",
        "track",
        "source",
        "hold",
        "ranges",
        "head",
        "body",
        "start",
        "value",
        "rejection",
    ]);
    let park = super::task::park(context, plan, quote!(#task));
    let head_label = names.lifetime("head");
    let input_label = names.lifetime("input");
    let fresh_quota_check = task_plan.quota().map(|index| {
        quote! {
            if #quotas[#index] == 0 {
                drop(#input);
                break #head_label #h1::wire::parsing::Rejection::Close(
                    #http::h1::codec::canned::SERVICE_UNAVAILABLE,
                );
            }
        }
    });
    let quota_debit = task_plan.quota().map(|index| quote!(#quotas[#index] -= 1;));
    let install = quote! {
    #fresh_quota_check
    let Some(#destination) = #tasks.admit() else {
        drop(#input);
        break #head_label #h1::wire::parsing::Rejection::Close(#http::h1::codec::canned::SERVICE_UNAVAILABLE);
    };
    let #future = (#makers.#maker_index)((
        #input,
        #application_state,
        #timer,
    ));
    let #task = #destination.insert(#flat::#future_variant {
        future: #future,
        id: #request_id,
        response: #reply_context,
    });
    #quota_debit
    #park
    #core::life::Mode::observe(#lifecycle, #core::life::Event::InputFinished(#exchange));
    #core::life::Mode::observe(#lifecycle, #core::life::Event::TaskAdmitted(#exchange));
    #rest.consume_max(#consumed);
    #payload_ranges.clear();
    *#connection = #connection.join(#reply_context.connection());
    *#capture = ::core::default::Default::default();
    return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));


        };
    let body = if entry.empty_body() {
        quote! {

        let #consumed = #start;
        let #input: <#request_type as #core::route::Own>::Input<'d> = match <#request_type as #core::route::Own>::empty_task() {
            Some(#ready) => {
                if let Err(#error) = unsafe {
                    <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::borrowed(
                        #head_loan, #head_len, #layout, #params, #raw,
                    )
                } {
                    break #head_label #h1::wire::parsing::Rejection::Failed(#error);
                }
                #ready.into()
            }
            None => {
                let #track = match #core::body::admit::Plan::new(
                    <#request_type as #core::route::Schema>::BODY_RETENTION,
                    <#route>::MAX_BODY,
                    #core::body::admit::Length::Known(0),
                ).try_admit(<#route>::MAX_BODY, 0) {
                    Ok(#track) => #track,
                    Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#h1::wire::Failure::Admission(#error)),
                };
                let #owner = match <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::retain(
                    #head_loan, #head_len,
                ) {
                    Ok(#owner) => #owner,
                    Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#error),
                };
                let #head = match unsafe {
                    <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::owned(
                        #owner, #layout, #params, #raw,
                    )
                } {
                    Ok(#head) => #head,
                    Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#error),
                };
                let #body = match #core::body::Body::<'d, #codec>::try_new(
                    #track, #http::o3::buffer::segments::Source::<'d>::EMPTY,
                ) {
                    Ok(#body) => #body,
                    Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#h1::wire::Failure::Bind(
                        #core::request::BindError::Body(#error.discard()),
                    )),
                };
                <#request_type as #core::route::Own>::buffered(#head, #request_id, #body)
            }
        };
        drop(#proof);

        #install

                }
    } else {
        let inline_retained = if fresh {
            quote! {
                match <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::retain_inline(
                    #input, #start, #consumed,
                ) {
                    Ok(#value) => #value,
                    Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#error),
                }
            }
        } else {
            quote! {
                {
                    let #hold = match #input.try_retain_prefix(#consumed) {
                        Ok(#hold) => #hold,
                        Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(
                            #h1::wire::Failure::Input(#error),
                        ),
                    };
                    let #owner = match <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::retain(
                        #head_loan, #head_len,
                    ) {
                        Ok(#owner) => #owner,
                        Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#error),
                    };
                    let #body = #http::o3::buffer::segments::Source::from(
                        #http::o3::buffer::resident::Shared::from(#hold),
                    );
                    (#owner, #body)
                }
            }
        };
        let chunk_head = if fresh {
            quote!(<#storage as #h1::wire::head::Storage<#request_type, #line_type>>::shared(
                &#hold, #head_len,
            ))
        } else {
            quote!(<#storage as #h1::wire::head::Storage<#request_type, #line_type>>::retain(
                #head_loan, #head_len,
            ))
        };
        let partial_fixed = task_pending(
            paths,
            context,
            plan,
            index,
            fiber_plan,
            &storage,
            &line_type,
            true,
            &continue100,
        );
        let partial_chunked = task_pending(
            paths,
            context,
            plan,
            index,
            fiber_plan,
            &storage,
            &line_type,
            false,
            &continue100,
        );
        let complete = quote! {

        let #len = #received.len();
        let #track = match #core::body::admit::Plan::new(
            <#request_type as #core::route::Schema>::BODY_RETENTION,
            <#route>::MAX_BODY,
            #received.length(),
        ).try_admit(<#route>::MAX_BODY, #len) {
            Ok(#track) => #track,
            Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#h1::wire::Failure::Admission(#error)),
        };
        let #input = #input_label: {
            if matches!(#received, #h1::wire::body::Payload::Inline(_) | #h1::wire::body::Payload::Chunked(_) | #h1::wire::body::Payload::Discarded(_))
                && (#len == 0 || #track.retention() == #core::body::admit::Retention::Discarded)
                && let Some(#ready) = <#request_type as #core::route::Own>::empty_task()
            {
                if let Err(#error) = unsafe {
                    <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::borrowed(
                        #head_loan, #head_len, #layout, #params, #raw,
                    )
                } {
                    break #head_label #h1::wire::parsing::Rejection::Failed(#error);
                }
                break #input_label #ready.into();
            }
            let (#owner, #source) = match (#received, #track.retention()) {
                (#h1::wire::body::Payload::Inline(#len), #core::body::admit::Retention::Retained) if #len != 0 =>  #inline_retained
        ,
                (#h1::wire::body::Payload::Chunked(#body), #core::body::admit::Retention::Retained) => {
                    let #hold = match #input.try_retain_prefix(#consumed) {
                        Ok(#hold) => #hold,
                        Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#h1::wire::Failure::Input(#error)),
                    };
                    let #ranges = unsafe {
                        #http::o3::buffer::hold::ranges::Set::from_parts(&#hold, #body.into_ranges(), #len)
                    };
                    let #source = match #ranges.try_retain() {
                        Ok(#source) => #source,
                        Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#h1::wire::Failure::View(#error)),
                    };
                    let #owner = match #chunk_head {
                        Ok(#owner) => #owner,
                        Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#error),
                    };
                    (#owner, #source)
                }
                (#h1::wire::body::Payload::Streamed(#body), _) => {
                    let #owner = match <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::retain(
                        #head_loan, #head_len,
                    ) {
                        Ok(#owner) => #owner,
                        Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#error),
                    };
                    let #head = match unsafe {
                        <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::owned(
                            #owner, #layout, #params, #raw,
                        )
                    } {
                        Ok(#head) => #head,
                        Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#error),
                    };
                    let #body = match #body.into_body::<#codec, _>(#track, #decoder) {
                        Ok(#body) => #body,
                        Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(
                            #h1::wire::Failure::Bind(#core::request::BindError::Body(#error)),
                        ),
                    };
                    break #input_label <#request_type as #core::route::Own>::buffered(
                        #head, #request_id, #body,
                    );
                }
                (#h1::wire::body::Payload::Inline(_)
                    | #h1::wire::body::Payload::Chunked(_)
                    | #h1::wire::body::Payload::Discarded(_), _) => {
                    let #owner = match <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::retain(
                        #head_loan, #head_len,
                    ) {
                        Ok(#owner) => #owner,
                        Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#error),
                    };
                    (#owner, #http::o3::buffer::segments::Source::EMPTY)
                }
            };
            let #head = match unsafe {
                <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::owned(
                    #owner, #layout, #params, #raw,
                )
            } {
                Ok(#head) => #head,
                Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#error),
            };
            let #body = match #core::body::Body::<'d, #codec>::try_new(#track, #source) {
                Ok(#body) => #body,
                Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#h1::wire::Failure::Bind(
                    #core::request::BindError::Body(#error.discard()),
                )),
            };
            <#request_type as #core::route::Own>::buffered(#head, #request_id, #body)
        };
        drop(#payload_owner);
        drop(#proof);

        #install

                };
        let (_, _, fixed_layout) = receiving_types(
            paths,
            names,
            &plan.state.tag,
            &request_type,
            Some(fiber_plan),
            false,
            true,
        );
        let (_, _, chunked_layout) = receiving_types(
            paths,
            names,
            &plan.state.tag,
            &request_type,
            Some(fiber_plan),
            false,
            false,
        );
        let grammar = body_frame(
            paths,
            names,
            &codec,
            route,
            &plan.state.ty,
            &fixed_layout,
            &chunked_layout,
            false,
            partial_fixed,
            partial_chunked,
        );
        quote! { #grammar #complete }
    };
    quote! {
            let #reply_context = #response;
            let #rejection = #head_label: {
                #admit_query
                #body
            };

    #payload_ranges.clear();
    #core::life::sequence::Mode::reject(#lifecycle, #exchange);
    *#deferred_action = Some(match #rejection {
        #h1::wire::parsing::Rejection::Close(#reason) => #reason,
        #h1::wire::parsing::Rejection::Failed(#error) => {
            #core::life::Mode::diagnostic(#lifecycle, &#error);
            #error.body()
        }
    });
    *#capture = ::core::default::Default::default();
    return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));

        }
}

pub(super) fn cancel(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let environment = names.lifetime("env");
    let app = context.plan.spec.state.ty();
    let state = &plan.state.name;
    let [
        request,
        selected,
        request_tag,
        fields,
        body,
        account,
        exchange,
        ledger,
        loan,
        proof,
        release,
        lifecycle,
    ] = names.locals([
        "request",
        "selected",
        "request_tag",
        "fields",
        "body",
        "account",
        "exchange",
        "ledger",
        "loan",
        "proof",
        "release",
        "lifecycle",
    ]);
    let mut arms = TokenStream::new();
    for (index, item) in plan
        .heads()
        .filter(|(_, item)| !item.entry.upgrade && !item.empty_body())
    {
        let schema = item.entry.schema(paths, app, &environment);
        let task = if let crate::app::serve::Mode::Fiber { fiber, .. } = &item.mode {
            Some(fiber)
        } else {
            None
        };
        let discarded =
            task.is_some_and(|fiber| matches!(fiber.body, crate::app::inputs::Body::Discarded));
        for &(phase, finished, fixed) in super::super::plan::State::waits(item) {
            let variant = format_ident!("{phase}{index:04}");
            let (codec, receiving, layout) = receiving_types(
                paths,
                names,
                &plan.state.tag,
                &schema,
                task,
                finished,
                fixed,
            );
            let raw = if finished {
                quote!(#h1::session::raw::Receiving)
            } else {
                quote!(#h1::session::raw::Input)
            };
            let drop_ingress = (!finished).then(|| {
                quote! {
                    unsafe { ::core::ptr::drop_in_place(
                        ::core::ptr::addr_of_mut!((*#selected).ingress),
                    ); }
                }
            });
            let cleanup = if discarded {
                quote! {
                    *#request_tag = 0;
                    let mut #proof = #core::life::Mode::body(#lifecycle, #exchange);
                    let #loan = unsafe {
                        #http::o3::mem::slot::Vacant::new(&mut *
                            ::core::ptr::from_mut(&mut *#body)
                                .cast::<::core::mem::MaybeUninit<#receiving>>()).assume_init()
                    };
                    drop(#loan);
                    unsafe { ::core::ptr::drop_in_place(#fields); }
                    #core::body::credit::Evidence::released(&mut #proof,
                        ::core::default::Default::default(),
                        #core::body::credit::Disposition::Discarded);
                    drop(#proof);
                }
            } else if task.is_some() {
                quote! {
                    *#request_tag = 0;
                    #account.scope(|mut #ledger| {
                        let #proof = #core::life::Mode::body(#lifecycle, #exchange);
                        let #loan = unsafe { #ledger.bind_mut(&mut *#body).into_slot() };
                        let #release = <#receiving>::release(#loan);
                        unsafe { ::core::ptr::drop_in_place(#fields); }
                        #release.discard(#proof);
                    });
                }
            } else {
                sync_abandon(
                    paths,
                    names,
                    &receiving,
                    &codec,
                    quote!(&mut #core::life::Mode::body(#lifecycle, #exchange)),
                )
            };
            arms.extend(quote! {
                #state::#variant { .. } => {
                    let #selected = ::core::ptr::from_mut(&mut *#request).cast::<#layout>();
                    {
                        let #raw {
                            tag: #request_tag, fields: #fields, body: #body,
                            account: #account, exchange: #exchange, ..
                        } = unsafe { &mut *#selected };
                        let #exchange = *#exchange;
                        #cleanup
                        #exchange.retire(#lifecycle, #core::life::Outcome::Cancelled);
                    }
                    #drop_ingress
                }
            });
        }
    }
    quote! {
        match &mut *#request {
            #arms
            _ => {}
        }
    }
}

pub(super) fn guard(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    index: usize,
    transaction: &syn::Ident,
    line: TokenStream,
    input: TokenStream,
    advance: TokenStream,
    release: TokenStream,
) -> TokenStream {
    let entry = context.plan.entries[index].entry;
    let Some(guards) = crate::app::serve::handle::guard_type(&entry.guards) else {
        return TokenStream::new();
    };
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let state = context.plan.spec.state.ty();
    let method = entry.method.http_token(paths);
    let [
        native,
        output,
        capture,
        response,
        date,
        line_value,
        guard_head,
        guard_method,
        guard_form,
        application_state,
        completion,
        writer,
        lifecycle,
        session,
        id,
        exchange,
        error,
        response_body,
        connection,
        payload_ranges,
        deferred_action,
        checkpoint,
        never,
    ] = names.locals([
        "native",
        "output",
        "capture",
        "response",
        "date",
        "guard_line",
        "guard_head",
        "guard_method",
        "guard_form",
        "application_state",
        "completion",
        "writer",
        "lifecycle",
        "session",
        "id",
        "exchange",
        "error",
        "response_body",
        "connection",
        "payload_ranges",
        "deferred_action",
        "checkpoint",
        "never",
    ]);
    let finish_output = names.local("finish_output");
    let owned_terminal = terminal(names, quote!(#finish_output));
    let fixed_body = quote!(#response_body);

    let finish = |body: NativeBody| {
        let clear = matches!(body, NativeBody::External).then(|| {
            quote! {
                let #output =
                    #fiber::dope::manifold::network::listener::conn::write::Output::clear(#output);
            }
        });
        let submit = match body {
            NativeBody::Inline => quote! {
                #native = #output;
                return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
            },
            NativeBody::Fixed => quote! {
                if #http::o3::buffer::write::Sink::write_slice(
                    &mut #output.get_mut().header(), #response_body.as_slice(),
                ).is_ok() {
                    #native = #output;
                    return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
                }
                let #native =
                    #fiber::dope::manifold::network::listener::conn::write::Output::stage(
                        #output, #fixed_body,
                    );
                #owned_terminal
            },
            NativeBody::External => quote! {
                let #native = #output;
                #owned_terminal
            },
        };
        commit(
            paths,
            names,
            body,
            quote! {
                #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
                if let Err(#error) = #advance {
                    #payload_ranges.clear();
                    let #error = #h1::wire::Failure::Input(#error);
                    #core::life::Mode::diagnostic(#lifecycle, &#error);
                    *#deferred_action = Some(#error.body());
                    #release
                    #clear
                    #native = #output;
                    #native.get_mut().truncate(#checkpoint);
                    *#capture = ::core::default::Default::default();
                    return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
                }
                #payload_ranges.clear();
                *#connection = #h1::wire::head::Connection::Close;
                #release
                *#capture = ::core::default::Default::default();
                #submit
            },
        )
    };
    let inline = finish(NativeBody::Inline);
    let fixed = finish(NativeBody::Fixed);
    let external = finish(NativeBody::External);
    quote! {
        #native = {
            let #line_value = #line;
            let #guard_method = #method;
            let #guard_form = match #line_value.plan().form() {
                #http::h1::target::Form::Origin | #http::h1::target::Form::Absolute =>
                    #http::request::Form::Path,
                #http::h1::target::Form::Authority => #http::request::Form::Authority,
                #http::h1::target::Form::Asterisk => #http::request::Form::Asterisk,
            };
            let #guard_head = #core::route::guard::Head::from_parts(
                &#guard_method, #guard_form, #line_value.path(), #line_value.authority(),
            );
            let #writer = #transaction {
                native: #native,
                date: #h1::wire::output::Headers {
                    value: &#date,
                    dated: #http::h1::head::response::Date::Include,
                    server: #http::h1::head::response::Server::Include,
                    response: #response.with_connection(#h1::wire::head::Connection::Close),
                },
                mode: #h1::wire::output::Mode::<()>::Plain,
                slot: #http::owner::handoff::Slot::ready(None).with_head(#input),
                capture: #capture,
                stream: (),
            };
            match <#guards as #core::route::guard::Guard<#state>>::check(
                #guard_head, #application_state, #writer,
            ) {
                ::core::ops::ControlFlow::Continue(#writer) => {
                    let #transaction { native: #output, .. } = #writer;
                    #output
                }
                ::core::ops::ControlFlow::Break(#completion) => {
                    let #exchange =
                        #core::life::sequence::Mode::open(#lifecycle, #session, #id);
                    #core::life::Mode::observe(
                        #lifecycle, #core::life::Event::HeadAdmitted(#exchange),
                    );
                    match #completion {
                        #h1::wire::output::Continuation::Inline(mut #output) => { #inline }
                        #h1::wire::output::Continuation::Fixed(mut #output, #response_body) => { #fixed }
                        #h1::wire::output::Continuation::External(#output) => { #external }
                        #h1::wire::output::Continuation::Deferred(_, #never)
                        | #h1::wire::output::Continuation::Stream(_, #never) => match #never {},
                        #h1::wire::output::Continuation::Rejected(#output, #error) => {
                            #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
                            #core::life::Mode::diagnostic(#lifecycle, &#error);
                            *#deferred_action = Some(#error.body());
                            #release
                            #native = #output;
                            #native.get_mut().truncate(#checkpoint);
                            *#capture = ::core::default::Default::default();
                            return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
                        }
                    }
                }
            }
        };
    }
}

pub(super) fn continue100(paths: &Paths, names: &Generics) -> TokenStream {
    let h1 = &paths.h1;
    let [native, checkpoint, capture] = names.locals(["native", "checkpoint", "capture"]);
    quote! {
        #native.get_mut().truncate(#checkpoint);
        *#capture = ::core::default::Default::default();
        return ::core::ops::ControlFlow::Break(
            #h1::session::drive::Finish::Interim(#native),
        );
    }
}

fn head_failed(
    paths: &Paths,
    names: &Generics,
    reason: TokenStream,
    release: TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let [exchange, lifecycle, session, id, output, native] =
        names.locals(["exchange", "lifecycle", "session", "id", "output", "native"]);
    let failed = rejected(paths, names, true, reason, release);
    quote! {
        let #exchange = #core::life::sequence::Mode::open(#lifecycle, #session, #id);
        let #output = #native;
        #failed
    }
}

fn admit_query(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    request: &TokenStream,
    line: &TokenStream,
    fresh: bool,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let item = &context.plan.entries[plan.operations[index]];
    let route = &item.entry.route;
    let [proof, lifecycle, exchange, body, len, response] =
        names.locals(["proof", "lifecycle", "exchange", "body", "len", "response"]);
    let head = names.lifetime("head");
    let query = super::super::route::query(
        paths,
        names,
        request,
        line,
        fresh,
        item.entry.upgrade || !item.entry.guards.is_empty(),
    );
    let connect = (matches!(item.mode, crate::app::serve::Mode::Duplex { .. })
        && !item.entry.upgrade)
        .then(|| {
            quote! {
                if matches!(#response.connection(), #h1::wire::head::Connection::Close) {
                    break #head #h1::wire::parsing::Rejection::Failed(
                        #h1::wire::Failure::BadRequest,
                    );
                }
            }
        });
    let nonempty = if item.empty_body() {
        quote! {
            _ => break #head #h1::wire::parsing::Rejection::Failed(
                #h1::wire::Failure::BadRequest,
            ),
        }
    } else {
        quote!(_ => {})
    };
    quote! {
        let mut #proof = #core::life::Mode::body(#lifecycle, #exchange);
        #connect
        match #body {
            #http::h1::framing::RequestBody::Fixed(#len) if #len > <#route>::MAX_BODY =>
                break #head #h1::wire::parsing::Rejection::Failed(
                    #h1::wire::Failure::PayloadTooLarge,
                ),
            #http::h1::framing::RequestBody::Empty
            | #http::h1::framing::RequestBody::Fixed(0) => {}
            #nonempty
        }
        #core::body::credit::Evidence::head(&mut #proof);
        if let Err(_) = #query {
            break #head #h1::wire::parsing::Rejection::Close(
                #http::h1::codec::canned::BAD_REQUEST,
            );
        }
    }
}

fn head_complete(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    request_type: &TokenStream,
    storage: &TokenStream,
    admission: &TokenStream,
    transaction: &syn::Ident,
    fresh: bool,
    failed: TokenStream,
    body: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let [
        input,
        rest,
        source,
        line,
        date,
        clock,
        ids,
        request_id,
        exchange,
        lifecycle,
        session,
        id,
        head_loan,
        head_len,
        start,
    ] = names.locals([
        "input",
        "rest",
        "source",
        "line",
        "date",
        "clock",
        "ids",
        "request_id",
        "exchange",
        "lifecycle",
        "session",
        "id",
        "head_loan",
        "head_len",
        "start",
    ]);
    let item = &context.plan.entries[plan.operations[index]];
    let source_release = if fresh {
        TokenStream::new()
    } else {
        quote!(drop(#source);)
    };
    let line_value = if fresh {
        quote!(#line)
    } else {
        quote!(::core::borrow::Borrow::<#h1::wire::head::Source>::borrow(&#source).request())
    };
    let guard_input = if fresh {
        quote!(#input)
    } else {
        quote!(#h1::Input::Buffered(
            ::core::borrow::Borrow::<#h1::wire::head::Source>::borrow(&#source).view(),
        ))
    };
    let advance = if fresh {
        quote!(#rest.advance(#head_len.get() as usize))
    } else {
        quote!(#rest.advance(0))
    };
    let guard = guard(
        paths,
        context,
        index,
        transaction,
        line_value.clone(),
        guard_input,
        advance,
        source_release.clone(),
    );
    let unavailable = head_failed(
        paths,
        names,
        quote!(#h1::wire::parsing::Rejection::Close(
            #http::h1::codec::canned::SERVICE_UNAVAILABLE,
        )),
        source_release,
    );
    let request_id = matches!(item.mode, crate::app::serve::Mode::Fiber { .. }).then(|| {
        quote! {
            let #request_id = match #ids.try_next() {
                Ok(#request_id) => #request_id,
                Err(#fiber::dope::core::driver::schedule::sequence::Exhausted) => {
                    #unavailable
                }
            };
        }
    });
    let (metadata, loan_value, start_value, input_prefix) = if fresh {
        (
            quote!(#line.metadata()),
            quote!(#storage::fresh(#input)),
            quote!(#head_len.get() as usize),
            quote!(let #input = *#input;),
        )
    } else {
        (
            quote!(::core::borrow::Borrow::<#http::h1::head::line::Parts>::borrow(&#source)),
            quote!(#storage::loan(&#source)),
            quote!(0usize),
            TokenStream::new(),
        )
    };
    let admission_input = if !item.entry.upgrade {
        quote!(())
    } else if fresh {
        quote!(&#line.as_ref())
    } else {
        quote!(&#line_value)
    };
    let complete = quote! {
        let #date = #clock.load();
        #request_id
        #guard
        let #exchange = #core::life::sequence::Mode::open(#lifecycle, #session, #id);
        let #head_loan = #loan_value;
        let #start = #start_value;
        #body
    };
    let finish = super::super::route::finish(
        paths,
        names,
        request_type,
        admission,
        metadata,
        admission_input,
        failed,
        complete,
    );
    quote! { #input_prefix #finish }
}

fn select_head(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    selection: &crate::app::serve::handle::head::Names,
    methods: &TokenStream,
    fresh: bool,
    arms: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let h1 = &paths.h1;
    let http = &paths.http;
    let state = &plan.state.name;
    let header_type = &plan.state.header;
    let selector = &selection.head_plan;
    let [
        input,
        rest,
        request,
        line,
        source,
        header,
        method,
        target,
        selected,
        error,
    ] = names.locals([
        "input", "rest", "request", "line", "source", "header", "method", "target", "selected",
        "error",
    ]);
    let failed = head_failed(paths, names, quote!(#error), TokenStream::new());
    let pause = super::super::route::pause(paths, names);
    let start = super::super::route::line_start(
        paths,
        names,
        failed.clone(),
        quote! {
            *#request = #state::Line { source: #source };
            #pause
        },
    );
    let cold_error = super::super::route::cold_rejection(paths, names);
    let cold_failed = head_failed(paths, names, cold_error, TokenStream::new());
    let not_found = head_failed(
        paths,
        names,
        quote!(#h1::wire::parsing::Rejection::Close(
            #http::h1::codec::canned::NOT_FOUND,
        )),
        TokenStream::new(),
    );
    let finish = super::super::route::cold_finish(paths, names, cold_failed.clone(), not_found);
    let fields = super::super::route::take_fields(names, header_type);
    let read = super::super::route::cold_fields(
        names,
        fresh,
        quote! {
            *#request = #state::Unrouted { header: #header };
            #pause
        },
        quote! { drop(#header); #cold_failed },
        quote! { #fields #finish },
    );
    let release_line = if fresh {
        TokenStream::new()
    } else {
        quote!(drop(#source);)
    };
    let cold = super::super::route::cold_start(
        paths,
        names,
        header_type,
        quote!(#line),
        release_line,
        cold_failed,
        read,
    );
    let dispatch = quote! {
        if let Some(#method) = #line.matched()
            && let Some(#target) = #line.path()
            && let Some(#selected) = <#selector>::select(#method, #target, None)
        {
            match #selected {
                #arms
            }
        }
        #cold
    };
    if fresh {
        quote! {
            let #input = &mut *#rest;
            match &#http::h1::head::line::Request::parse_with(
                #input.as_slice(), #methods,
            ) {
                Ok(Some(#line)) => { #dispatch }
                Ok(None) => { #start }
                Err(_) => {
                    let #error = #h1::wire::parsing::Rejection::Close(
                        #http::h1::codec::canned::BAD_REQUEST,
                    );
                    #failed
                }
            }
        }
    } else {
        quote! { let #line = #source.request(); #dispatch }
    }
}

fn body_frame(
    paths: &Paths,
    names: &Generics,
    codec: &TokenStream,
    route: &syn::TypePath,
    state: &TokenStream,
    fixed_layout: &TokenStream,
    chunked_layout: &TokenStream,
    early_discard: bool,
    partial_fixed: TokenStream,
    partial_chunked: TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let [
        input,
        rest,
        body,
        start,
        decoder,
        chunked,
        payload_owner,
        consumed,
        received,
        declared,
        total,
        bytes,
        remaining,
        frame,
        used,
        value,
        error,
        request,
        selected,
        payload_ranges,
    ] = names.locals([
        "input",
        "rest",
        "body",
        "start",
        "decoder",
        "chunked",
        "payload_owner",
        "consumed",
        "received",
        "declared",
        "total",
        "bytes",
        "remaining",
        "frame",
        "used",
        "value",
        "error",
        "request",
        "selected",
        "payload_ranges",
    ]);
    let head = names.lifetime("head");
    let discard = early_discard.then(|| {
        quote! {
            #http::h1::framing::RequestBody::Fixed(#declared)
                if <#codec as #core::body::Codec<'d>>::INTAKE == #core::body::Intake::Discard =>
            {
                (#start, #h1::wire::body::Payload::Inline(#declared))
            }
        }
    });
    quote! {
        const {
            assert!(::core::mem::size_of::<#state>() >= ::core::mem::size_of::<#fixed_layout>());
            assert!(::core::mem::align_of::<#state>() >= ::core::mem::align_of::<#fixed_layout>());
            assert!(::core::mem::size_of::<#state>() >= ::core::mem::size_of::<#chunked_layout>());
            assert!(::core::mem::align_of::<#state>() >= ::core::mem::align_of::<#chunked_layout>());
            assert!(::core::mem::offset_of!(#fixed_layout, ingress)
                == ::core::mem::offset_of!(#chunked_layout, ingress));
        }
        let #selected = ::core::ptr::from_mut(&mut *#request).cast::<#chunked_layout>();
        let mut #payload_owner = unsafe {
            #http::o3::mem::slot::Vacant::new(&mut *
                ::core::ptr::addr_of_mut!((*#selected).ingress).cast::<
                    ::core::mem::MaybeUninit<#core::body::ingress::Ingress<'d,
                        <#codec as #core::body::Codec<'d>>::Buffer>>
                >())
        }.insert(::core::default::Default::default());
        let #input = *#rest;
        let mut #decoder: <#codec as #core::body::Codec<'d>>::Scan =
            ::core::default::Default::default();
        let (#consumed, #received) = match #body {
            #http::h1::framing::RequestBody::Empty =>
                (#start, #h1::wire::body::Payload::Inline(0)),
            #discard
            #http::h1::framing::RequestBody::Fixed(#declared) => {
                let #total = match #start.checked_add(#declared) {
                    Some(#total) => #total,
                    None => break #head #h1::wire::parsing::Rejection::Failed(
                        #h1::wire::Failure::PayloadTooLarge,
                    ),
                };
                match #input.as_slice().get(#start..#total) {
                    Some(#bytes) => {
                        <#codec as #core::body::Codec<'d>>::scan(&mut #decoder, #bytes);
                        (#total, #h1::wire::body::Payload::Inline(#declared))
                    }
                    None => {
                        let #bytes = match #input.as_slice().get(#start..) {
                            Some(#bytes) => #bytes,
                            None => break #head #h1::wire::parsing::Rejection::Failed(
                                #h1::wire::Failure::BadRequest,
                            ),
                        };
                        let #used = #input.as_slice().len();
                        let #declared = ::core::num::NonZero::<usize>::MIN
                            .saturating_add(#declared - 1);
                        let #remaining = ::core::num::NonZero::<usize>::MIN
                            .saturating_add(#total - #used - 1);
                        let #frame = match unsafe { #h1::wire::body::fixed::Fixed::begin::<#codec>(
                            #bytes, #declared, #remaining, &mut #decoder,
                            #payload_owner.get_mut(), #payload_ranges,
                        ) } {
                            Ok(#frame) => #frame,
                            Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(
                                #h1::wire::Failure::Fixed(#error),
                            ),
                        };
                        #partial_fixed
                    }
                }
            }
            #http::h1::framing::RequestBody::Chunked => match unsafe { #chunked.decode::<#codec>(
                #input, #start, <#route>::MAX_BODY,
                &const { #http::h1::chunk::Limit::with_body(<#route>::MAX_BODY) },
                &mut #decoder, #payload_owner.get_mut(), #payload_ranges,
            ) } {
                Ok(Some(#value)) => #value,
                Ok(None) => {
                    let #used = #input.as_slice().len();
                    let #frame = ();
                    #partial_chunked
                }
                Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(
                    #h1::wire::Failure::Chunk(#error),
                ),
            },
        };
    }
}

pub(super) fn nonfiber_fresh(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    request_type: TokenStream,
    storage: TokenStream,
    line_type: TokenStream,
    admit_query: TokenStream,
    continue100: TokenStream,
    invokes: [TokenStream; 3],
    empty_invoke: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let native = names.local("native");
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let entry = &context.plan.entries[plan.operations[index]];
    let route = &entry.entry.route;
    let policy = quote!(<#request_type as #core::route::Schema>::Body);
    let codec = quote!(<#policy as #core::body::Policy>::Codec<'d>);
    let read = quote!(<#codec as #core::body::Codec<'d>>::INTAKE
        == #core::body::Intake::Scan);
    let [
        projected,
        head_loan,
        head_len,
        layout,
        params,
        raw,
        proof,
        rest,
        length,
        lifecycle,
        exchange,
        error,
        deferred_action,
        capture,
        rejection,
        reason,
        input,
        start,
        consumed,
        discarded,
        origin,
        received,
        len,
        source,
        ranges,
        value,
    ] = names.locals([
        "projected",
        "head_loan",
        "head_len",
        "layout",
        "params",
        "raw",
        "proof",
        "rest",
        "length",
        "lifecycle",
        "exchange",
        "error",
        "deferred_action",
        "capture",
        "rejection",
        "reason",
        "input",
        "start",
        "consumed",
        "discarded",
        "origin",
        "received",
        "len",
        "body_source",
        "ranges",
        "value",
    ]);
    let head = names.lifetime("head");
    let projection = quote! {
        let #projected = match unsafe {
            <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::borrowed(
                #head_loan, #head_len, #layout, #params, #raw,
            )
        } {
            Ok(#projected) => #projected,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(#error),
        };
    };
    let [payload_owner, payload_ranges, track, decoder] =
        names.locals(["payload_owner", "payload_ranges", "track", "decoder"]);
    let [invoke_slice, invoke_ranges, invoke_owned] = ::core::array::from_fn(|index| {
        let invoke = &invokes[index];
        let admission = quote!(#core::body::admit::Plan::new(
            <#request_type as #core::route::Schema>::BODY_RETENTION,
            <#route>::MAX_BODY,
            #length,
            ).try_admit(<#route>::MAX_BODY, #len));
        let admitted = if index == 2 {
            quote! {
                let #track = match #admission {
                    Ok(#track) => #track,
                    Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(
                        #h1::wire::Failure::Admission(#error)),
                };
                let #source = match #value.into_body::<#codec, _>(#track, #decoder) {
                    Ok(#source) => #source,
                    Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(
                        #h1::wire::Failure::Bind(#core::request::BindError::Body(#error))),
                };
            }
        } else {
            quote! {
                if let Err(#error) = #admission {
                    break #head #h1::wire::parsing::Rejection::Failed(
                        #h1::wire::Failure::Admission(#error));
                }
            }
        };
        quote! {
            #admitted
            drop(#payload_owner);
            #invoke
        }
    });
    let body = if entry.empty_body() {
        quote! {
            let #input = *#rest;
            let #consumed = #start;
            let #discarded = 0;
            drop(#proof);
            #projection
            let #origin = match <#request_type as #core::route::Schema>::BODY_RETENTION {
                #core::body::admit::Retention::Retained => {
                    match #input.try_get(#start..#start) {
                        Ok(#value) => #value.as_slice(),
                        Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(
                            #h1::wire::Failure::Input(#h1::wire::InputError::Range(#error)),
                        ),
                    }
                }
                #core::body::admit::Retention::Discarded => &[],
            };
            #empty_invoke
        }
    } else {
        let early_discard = entry.kind == crate::app::spec::Kind::Sync;
        let partial_fixed = sync_pending(
            paths,
            context,
            plan,
            index,
            &request_type,
            &storage,
            &line_type,
            true,
            &continue100,
        );
        let partial_chunked = sync_pending(
            paths,
            context,
            plan,
            index,
            &request_type,
            &storage,
            &line_type,
            false,
            &continue100,
        );
        let (_, _, fixed_layout) = receiving_types(
            paths,
            names,
            &plan.state.tag,
            &request_type,
            None,
            false,
            true,
        );
        let (_, _, chunked_layout) = receiving_types(
            paths,
            names,
            &plan.state.tag,
            &request_type,
            None,
            false,
            false,
        );
        let grammar = body_frame(
            paths,
            names,
            &codec,
            route,
            &plan.state.ty,
            &fixed_layout,
            &chunked_layout,
            early_discard,
            partial_fixed,
            partial_chunked,
        );
        let discard = if early_discard {
            quote! {
                match (#read,
                    <#request_type as #core::route::Schema>::BODY_RETENTION,
                    #length)
                {
                    (false, #core::body::admit::Retention::Discarded,
                        #core::body::admit::Length::Known(#len)) => #len,
                    _ => 0,
                }
            }
        } else {
            quote!(0)
        };
        quote! {
            #grammar
            drop(#proof);
            let #len = #received.len();
            let #length = #received.length();
            let #discarded = #discard;
            #projection
            match (
                <#request_type as #core::route::Schema>::BODY_RETENTION,
                #received,
            ) {
                (#core::body::admit::Retention::Discarded, _)
                | (_, #h1::wire::body::Payload::Discarded(_)) => {
                    let #source: &[u8] = &[];
                    #invoke_slice
                }
                (#core::body::admit::Retention::Retained,
                    #h1::wire::body::Payload::Inline(_)) =>
                {
                    let #source = match #input.try_get(#start..#consumed) {
                        Ok(#value) => #value.as_slice(),
                        Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(
                            #h1::wire::Failure::Input(#h1::wire::InputError::Range(#error)),
                        ),
                    };
                    #invoke_slice
                }
                (#core::body::admit::Retention::Retained,
                    #h1::wire::body::Payload::Chunked(#ranges)) =>
                {
                    let #source = unsafe {
                        #http::o3::buffer::hold::ranges::Set::from_parts(
                            #input.as_slice(), #ranges.into_ranges(), #len,
                        )
                    };
                    #invoke_ranges
                }
                (#core::body::admit::Retention::Retained,
                    #h1::wire::body::Payload::Streamed(#value)) =>
                {
                    #invoke_owned
                }
            }
        }
    };
    quote! {
        let #rejection = #head: {
            #admit_query
            #body
        };
        #payload_ranges.clear();
        #core::life::sequence::Mode::reject(#lifecycle, #exchange);
        *#deferred_action = Some(match #rejection {
            #h1::wire::parsing::Rejection::Close(#reason) => #reason,
            #h1::wire::parsing::Rejection::Failed(#error) => {
                #core::life::Mode::diagnostic(#lifecycle, &#error);
                #error.body()
            }
        });
        *#capture = ::core::default::Default::default();
        return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
    }
}

fn repeat(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    fresh: bool,
) -> TokenStream {
    let item = &context.plan.entries[plan.operations[index]];
    if !fresh
        || !matches!(item.mode, crate::app::serve::Mode::Sync)
        || item.entry.method != crate::app::route::Method::Get
        || !item.entry.guards.is_empty()
    {
        return TokenStream::new();
    }
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let h1 = &paths.h1;
    let route = &item.entry.route;
    let application = context.plan.spec.state.ty();
    let mode = names.ident("__M");
    let identity = names.ident("__ID");
    let [
        native,
        input,
        consumed,
        response,
        remaining,
        minimum,
        rest,
        checkpoint,
    ] = names.locals([
        "native",
        "input",
        "consumed",
        "response",
        "remaining",
        "minimum",
        "rest",
        "checkpoint",
    ]);
    quote! {
        if <#route as #core::manifold::Route<#application>>::DECLARATION.is_some()
            && <#mode as #h1::server::deadline::Mode<'d, #identity>>::REPEAT.is_some()
        {
            // SAFETY: this branch follows the first declared write and completion
            // of the same admitted fresh prefix; input and output remain disjoint.
            unsafe {
                #h1::wire::output::sink::raw::repeat(
                    #response.connection(), &#input, #consumed,
                    #rest, &mut #native.get_mut().header(),
                    #remaining, #minimum, #checkpoint,
                );
            }
        }
    }
}

fn head_body(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    request_type: &TokenStream,
    projection: &TokenStream,
    line_type: &TokenStream,
    fresh: bool,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let item = &context.plan.entries[index];
    let query = admit_query(paths, context, plan, index, request_type, line_type, fresh);
    let continued = continue100(paths, names);
    if let crate::app::serve::Mode::Fiber { task, fiber } = &item.mode {
        return fiber_body(
            paths,
            context,
            plan,
            index,
            crate::app::serve::Task::new(item, task),
            fiber,
            projection.clone(),
            line_type.clone(),
            fresh,
            query,
            continued,
        );
    }
    let policy = quote!(<#request_type as #core::route::Schema>::Body);
    let [
        decoder,
        projected,
        origin,
        rest,
        consumed,
        discarded,
        response,
        application_state,
        gzip,
        date,
        source,
        input,
        line,
        layout,
        admitted,
        raw,
    ] = names.locals([
        "decoder",
        "projected",
        "origin",
        "rest",
        "consumed",
        "discarded",
        "response",
        "application_state",
        "gzip",
        "date",
        "source",
        "input",
        "line",
        "layout",
        "admitted",
        "raw",
    ]);
    let release_head = if fresh {
        TokenStream::new()
    } else {
        quote!(drop(#source);)
    };
    let body_source = names.local("body_source");
    let len = names.local("len");
    let invoke = |input_kind: BodyInput, empty: bool| match &item.mode {
        crate::app::serve::Mode::Sync | crate::app::serve::Mode::Stream { .. } => {
            let task = match &item.mode {
                crate::app::serve::Mode::Stream { task } => {
                    Some(crate::app::serve::Task::new(item, task))
                }
                _ => None,
            };
            nonfiber_body(
                paths,
                context,
                plan,
                index,
                task,
                input_kind,
                true,
                quote!(#projected),
                quote!(#application_state),
                quote!(#gzip),
                quote!(&#date),
                quote!(#rest.advance(#consumed)),
                if empty { quote!(0) } else { quote!(#discarded) },
                quote!(#response.connection()),
                release_head.clone(),
                repeat(paths, context, plan, index, fresh),
            )
        }
        crate::app::serve::Mode::Duplex { family } => {
            let environment = names.lifetime("env");
            let upgrade = item.entry.upgrade;
            let wire = if fresh {
                quote!(#input.as_slice())
            } else {
                quote!(#source.as_ref())
            };
            let target = if fresh {
                quote!(#line.target())
            } else {
                quote!(#source.request().target())
            };
            let view = quote!(#projected);
            duplex_body(
                paths,
                context,
                index,
                quote!(#environment),
                input_kind,
                true,
                view,
                quote!(#application_state),
                plan.duplex.wrap(*family, false, quote!(#raw)),
                upgrade,
                wire.clone(),
                target,
                quote!(#layout.authority_in(#wire)),
                quote!(#admitted),
                quote!(#rest.advance(#consumed)),
                release_head.clone(),
            )
        }
        crate::app::serve::Mode::Fiber { .. } => TokenStream::new(),
    };
    let invokes = [
        invoke(
            BodyInput::Borrowed(quote!(
                <#policy as #core::body::Policy>::fresh(
                    #http::request::body::Ref::from_slice(#body_source), #decoder, #len,
                )
            )),
            false,
        ),
        invoke(
            BodyInput::Borrowed(quote!(
                <#policy as #core::body::Policy>::fresh(
                    #http::request::body::Ref::from_ranges(&#body_source), #decoder, #len,
                )
            )),
            false,
        ),
        invoke(
            BodyInput::Owned {
                normalize: quote!(#body_source.complete()),
                release: quote!(drop(#body_source);),
            },
            false,
        ),
    ];
    let empty_invoke = invoke(BodyInput::Empty(quote!(#origin)), true);
    nonfiber_fresh(
        paths,
        context,
        plan,
        index,
        request_type.clone(),
        projection.clone(),
        line_type.clone(),
        query,
        continued,
        invokes,
        empty_invoke,
    )
}

pub(super) fn build(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    selection: &crate::app::serve::handle::head::Names,
    methods: &TokenStream,
    transaction: &syn::Ident,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let state = &plan.state.name;
    let header = &plan.state.header;
    let choice = &selection.head_route_ident;
    let application = context.plan.spec.state.ty();
    let environment = names.lifetime("env");
    let [
        request,
        params,
        captures,
        source,
        error,
        head,
        application_state,
        gzip,
        date,
        rest,
        used,
        response,
        raw,
    ] = names.locals([
        "request",
        "params",
        "captures",
        "source",
        "error",
        "head",
        "application_state",
        "gzip",
        "date",
        "rest",
        "used",
        "response",
        "raw",
    ]);
    let mut patterns = vec![TokenStream::new(); context.plan.entries.len()];
    for (selected, &operation) in context.plan.entries.iter().zip(&plan.operations) {
        let variant = &selected.prepared;
        let pattern = &mut patterns[operation];
        if !pattern.is_empty() {
            pattern.extend(quote!(|));
        }
        pattern.extend(quote!(#choice::#variant { captures: #captures, .. }));
    }
    let mut fresh_arms = TokenStream::new();
    let mut owned_arms = TokenStream::new();
    for (operation, pattern) in patterns
        .into_iter()
        .enumerate()
        .filter(|(_, pattern)| !pattern.is_empty())
    {
        let item = &context.plan.entries[operation];
        let head_variant = super::super::plan::State::head(operation);
        let request_type = item.entry.schema(paths, application, &environment);
        let line_type = super::super::route::line_type(paths, &request_type, item.entry);
        let projection = super::super::route::projection(paths, &request_type, item.entry.upgrade);
        let storage = super::super::route::storage(paths, &request_type, &line_type, &projection);
        let admission = if item.entry.upgrade {
            quote!(#h1::wire::head::Upgrade)
        } else {
            quote!(())
        };
        let route = &item.entry.route;
        let negotiate = if matches!(item.mode, crate::app::serve::Mode::Sync) {
            quote!(matches!(<#route as #h1::route::PolicyOf>::POLICY.mode,
                #h1::route::Mode::Gzip | #h1::route::Mode::RequiredGzip))
        } else {
            quote!(false)
        };
        let params_value = if context.plan.spec.route_plan.has_params(operation) {
            quote!(<<#request_type as #core::route::Schema>::RawParams
                as #core::route::Params>::from_match(#captures))
        } else {
            quote!(())
        };
        let rejection = super::super::route::rejection(paths, names, item.entry.upgrade);
        let failed = head_failed(paths, names, rejection.clone(), TokenStream::new());
        let fresh_body = head_body(
            paths,
            context,
            plan,
            operation,
            &request_type,
            &projection,
            &line_type,
            true,
        );
        let fresh_complete = head_complete(
            paths,
            context,
            plan,
            operation,
            &request_type,
            &storage,
            &admission,
            transaction,
            true,
            failed.clone(),
            fresh_body,
        );
        let initialize = super::super::route::initialize(names, header);
        let pause = super::super::route::pause(paths, names);
        let fresh_read = super::super::route::fresh(
            paths,
            names,
            &request_type,
            &storage,
            &admission,
            &negotiate,
            quote! {
                *#request = #state::#head_variant { header: #initialize };
                #pause
            },
            failed.clone(),
            fresh_complete,
        );
        fresh_arms.extend(quote! {
            #pattern => {
                let #params = #params_value;
                #fresh_read
            },
        });
        let owned_failed = head_failed(paths, names, rejection, quote!(drop(#source);));
        let owned_body = head_body(
            paths,
            context,
            plan,
            operation,
            &request_type,
            &projection,
            &line_type,
            false,
        );
        let owned_complete = head_complete(
            paths,
            context,
            plan,
            operation,
            &request_type,
            &storage,
            &admission,
            transaction,
            false,
            owned_failed,
            owned_body,
        );
        let enter = super::super::route::enter_head(
            paths,
            names,
            &plan.state,
            operation,
            &storage,
            &admission,
            &negotiate,
            failed.clone(),
            owned_complete,
        );
        let after_line = super::super::route::after_line(
            paths,
            names,
            header,
            &request_type,
            &storage,
            &admission,
            failed,
            enter,
        );
        owned_arms.extend(quote! {
            #pattern => {
                let #params = #params_value;
                #after_line
            },
        });
    }
    let fresh = select_head(paths, context, plan, selection, methods, true, fresh_arms);
    let owned = select_head(paths, context, plan, selection, methods, false, owned_arms);
    let line_failed = head_failed(paths, names, quote!(#error), TokenStream::new());
    let mut lines = super::super::route::line_arm(paths, names, &plan.state, line_failed.clone());
    if plan.cleartext.is_some() {
        lines.extend(super::super::route::prefix_arm(
            paths,
            names,
            &plan.state,
            line_failed.clone(),
        ));
    }
    let cold_failed = head_failed(
        paths,
        names,
        super::super::route::cold_rejection(paths, names),
        TokenStream::new(),
    );
    let not_found = head_failed(
        paths,
        names,
        quote!(#h1::wire::parsing::Rejection::Close(#http::h1::codec::canned::NOT_FOUND)),
        TokenStream::new(),
    );
    let cold_complete =
        super::super::route::cold_finish(paths, names, cold_failed.clone(), not_found);
    let mut stored_heads =
        super::super::route::cold_arm(paths, names, &plan.state, cold_failed, cold_complete);
    let mut receivers = TokenStream::new();
    for (index, item) in plan.heads() {
        let request_type = item.entry.schema(paths, application, &environment);
        let line_type = super::super::route::line_type(paths, &request_type, item.entry);
        let projection = super::super::route::projection(paths, &request_type, item.entry.upgrade);
        let storage = super::super::route::storage(paths, &request_type, &line_type, &projection);
        let admission = if item.entry.upgrade {
            quote!(#h1::wire::head::Upgrade)
        } else {
            quote!(())
        };
        let route = &item.entry.route;
        let negotiate = if matches!(item.mode, crate::app::serve::Mode::Sync) {
            quote!(matches!(<#route as #h1::route::PolicyOf>::POLICY.mode,
                #h1::route::Mode::Gzip | #h1::route::Mode::RequiredGzip))
        } else {
            quote!(false)
        };
        let rejection = super::super::route::rejection(paths, names, item.entry.upgrade);
        let fields_failed = head_failed(paths, names, rejection.clone(), TokenStream::new());
        let finish_failed = head_failed(paths, names, rejection, quote!(drop(#source);));
        let body = head_body(
            paths,
            context,
            plan,
            index,
            &request_type,
            &projection,
            &line_type,
            false,
        );
        let complete = head_complete(
            paths,
            context,
            plan,
            index,
            &request_type,
            &storage,
            &admission,
            transaction,
            false,
            finish_failed,
            body,
        );
        stored_heads.extend(super::super::route::head_arm(
            paths,
            names,
            &plan.state,
            index,
            &request_type,
            &storage,
            &admission,
            &negotiate,
            fields_failed,
            complete,
        ));
        if item.entry.upgrade || item.empty_body() {
            continue;
        }
        if let crate::app::serve::Mode::Fiber { task, fiber } = &item.mode {
            for &(phase, finished, fixed) in super::super::plan::State::waits(item) {
                if finished {
                    receivers.extend(task_finish(
                        paths,
                        context,
                        plan,
                        index,
                        crate::app::serve::Task::new(item, task),
                        fiber,
                        state,
                    ));
                } else if phase.starts_with("Work") {
                    let variant = format_ident!("{phase}{index:04}");
                    let tag = &plan.state.tag;
                    let input = if fixed { "InputFixed" } else { "InputChunked" };
                    let input_tag = format_ident!("{tag}{input}{index:04}");
                    let (codec, receiving, layout) = receiving_types(
                        paths,
                        names,
                        tag,
                        &request_type,
                        Some(fiber),
                        false,
                        fixed,
                    );
                    receivers.extend(task_work(
                        paths, names, state, &variant, &input_tag, &layout, &receiving, &codec,
                    ));
                } else {
                    receivers.extend(task_input(
                        paths,
                        context,
                        plan,
                        index,
                        crate::app::serve::Task::new(item, task),
                        fiber,
                        state,
                        fixed,
                    ));
                }
            }
            continue;
        }
        let body_source = names.local("body_source");
        let projection = quote!(<#projection
            as #core::request::raw::Projection<#request_type>>::borrow::<
                #http::o3::buffer::storage::Shared
            >(&*#head));
        for fixed in [true, false] {
            let input_kind = BodyInput::Owned {
                normalize: quote!(#body_source.complete()),
                release: quote!(drop(#body_source);),
            };
            let finish = match &item.mode {
                crate::app::serve::Mode::Duplex { family } => duplex_body(
                    paths,
                    context,
                    index,
                    quote!(#environment),
                    input_kind,
                    false,
                    projection.clone(),
                    quote!(#application_state),
                    plan.duplex.wrap(*family, false, quote!(#raw)),
                    false,
                    TokenStream::new(),
                    TokenStream::new(),
                    TokenStream::new(),
                    TokenStream::new(),
                    quote!(#rest.advance(#used)),
                    quote!(drop(#head);),
                ),
                crate::app::serve::Mode::Sync | crate::app::serve::Mode::Stream { .. } => {
                    let task = match &item.mode {
                        crate::app::serve::Mode::Stream { task } => {
                            Some(crate::app::serve::Task::new(item, task))
                        }
                        _ => None,
                    };
                    nonfiber_body(
                        paths,
                        context,
                        plan,
                        index,
                        task,
                        input_kind,
                        false,
                        projection.clone(),
                        quote!(#application_state),
                        quote!(#gzip),
                        quote!(&#date),
                        quote!(#rest.advance(#used)),
                        quote!(0),
                        quote!(#response.connection()),
                        quote!(drop(#head);),
                        TokenStream::new(),
                    )
                }
                crate::app::serve::Mode::Fiber { .. } => TokenStream::new(),
            };
            receivers.extend(sync_input(
                paths,
                context,
                plan,
                index,
                &request_type,
                fixed,
                finish,
            ));
        }
    }
    let input = names.local("input");
    quote! {
        let (#source, #used) = match &mut *#request {
            #state::Empty => { #fresh }
            #lines
            #stored_heads
            #receivers
        };
        match #h1::wire::head::Source::try_parse(#source, #methods) {
            Ok(::core::ops::ControlFlow::Continue(#source)) => {
                let #input = &mut *#rest;
                #input.consume_max(#used);
                #owned
            }
            #error => {
                drop(#error);
                let #error = #h1::wire::parsing::Rejection::Close(
                    #http::h1::codec::canned::BAD_REQUEST,
                );
                #line_failed
            }
        }
    }
}
