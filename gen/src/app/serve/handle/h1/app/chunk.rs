use proc_macro2::TokenStream;
use quote::quote;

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
    let [native, output, checkpoint, lifecycle, exchange, deferred_action, capture] =
        names.locals(["native", "output", "checkpoint", "lifecycle", "exchange",
            "deferred_action", "capture"]);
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
    let [native, output, rest, framing, payload, discard_remaining, connection, discard,
        lifecycle, exchange, capture, error, response_body] =
        names.locals(["native", "output", "rest", "framing", "payload",
            "discard_remaining", "connection", "discard", "lifecycle",
            "exchange", "capture", "error", "response_body"]);
    let finish_output = names.local("finish_output");
    let empty_terminal = terminal(names, quote!(#h1::session::drive::Finish::Flush));
    let owned_terminal = terminal(names, quote!(#finish_output));
    let input_finished = head.then(|| quote! {
        #core::life::Mode::observe(#lifecycle, #core::life::Event::InputFinished(#exchange));
    });
    let retired = quote! {
        #exchange.retire(#lifecycle, #core::life::Outcome::Completed);
        #release_complete
        *#capture = ::core::default::Default::default();
    };
    let clear = matches!(body, NativeBody::External).then(|| quote! {
        let #output =
            #fiber::dope::manifold::network::listener::conn::write::Output::clear(#output);
    });
    let failure = rejected(
        paths, names, head,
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
            #framing.finish(#payload);
            #failure
        }
        let #discard = #discarded;
        if #discard != 0 {
            *#discard_remaining = #discard - #rest.consume_max(#discard);
        }
        #framing.finish(#payload);
        *#connection = #connection.join(#next);
        #input_finished
        #success
    }
}


fn commit(
    paths: &Paths,
    names: &Generics,
    body: NativeBody,
    after: TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let fiber = &paths.fiber;
    let [output, lifecycle, session, exchange, capture, record, fact,
        len, charge, linked, response_body] =
        names.locals(["output", "lifecycle", "session", "exchange", "capture", "record",
            "fact", "len", "charge", "linked", "response_body"]);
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

fn dispatch(
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &super::super::plan::H1Plan<'_, '_>,
    fresh_head: TokenStream,
    stored_heads: TokenStream,
    receivers: TokenStream,
) -> TokenStream {
    let request = context.plan.spec.state_generics.local("request");
    let state_name = &plan.state.name;
    quote! {
        match &mut *#request {
            #state_name::Empty => { #fresh_head }
            #stored_heads
            #receivers
        }
    }
}

fn normalize_body(
    names: &Generics,
    source: TokenStream,
    borrowed: TokenStream,
    owned: TokenStream,
    rejected: TokenStream,
) -> TokenStream {
    let [normalized, value, error] = names.locals(["normalized", "value", "error"]);
    let borrowed_label = names.lifetime("body_borrowed");
    let owned_label = names.lifetime("body_owned");
    quote! {
        let #value = #borrowed_label: {
            let #value = #owned_label: {
                let #error = {
                    let #normalized = #source;
                    match #normalized {
                        Ok(::core::ops::ControlFlow::Continue(#value)) =>
                            break #borrowed_label #value,
                        Ok(::core::ops::ControlFlow::Break(#value)) =>
                            break #owned_label #value,
                        Err(#error) => #error,
                    }
                };
                #rejected
            };
            #owned
        };
        #borrowed
    }
}

pub(super) fn nonfiber_body(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    task: Option<crate::app::serve::Task<'_, '_>>,
    source: TokenStream,
    normalize: TokenStream,
    empty_at: Option<TokenStream>,
    release_input: TokenStream,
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
    let [native, output, capture, response, projected, ready, value, error,
        input, completion, response_body, record] =
        names.locals(["native", "output", "capture", "response", "projected",
            "ready", "value", "error", "request_view", "completion", "response_body", "record"]);
    let release_value = empty_at.is_none().then(|| quote!(drop(#value);));
    let release_projected = fresh.then(|| quote!(drop(#projected);));
    let invoke_label = names.lifetime("invoke");

    let fixed_body = quote!(#core::manifold::Content::Left(
        #core::manifold::Bytes::Fixed(#response_body),
    ));
    let fixed_body = if plan.streaming {
        quote!(#core::o3::base::Either::Left(#fixed_body))
    } else {
        fixed_body
    };

    let inline = if streaming {
        stream_completion(
            paths, names, fresh, false,
            advance.clone(), next.clone(), TokenStream::new(),
            release_head.clone(),
        )
    } else { complete(
        paths, names, NativeBody::Inline, fresh,
        advance.clone(), discarded.clone(), next.clone(),
        release_head.clone(), release_head.clone(), TokenStream::new(),
        fixed_body.clone(),
    ) };
    let fixed = complete(
        paths, names, NativeBody::Fixed, fresh,
        advance.clone(), discarded.clone(), next.clone(),
        release_head.clone(), release_head.clone(), TokenStream::new(),
        fixed_body.clone(),
    );
    let external = complete(
        paths, names, NativeBody::External, fresh,
        advance.clone(), discarded.clone(), next.clone(),
        release_head.clone(), release_head.clone(), TokenStream::new(),
        fixed_body,
    );

    let reject_normalized = {
        let release = if streaming {
            TokenStream::new()
        } else if fresh {
            release_head.clone()
        } else {
            quote!(#release_value #release_head)
        };
        let rejection = rejected(
            paths, names, fresh,
            quote!(#h1::wire::parsing::Rejection::Failed(#error)),
            release,
        );
        let release_before = if streaming {
            quote!(#release_value #release_head)
        } else if fresh { quote!(#release_value) } else { TokenStream::new() };
        quote! { #release_before #rejection }
    };

    let [reply, header, mode, declared_head] = names.locals(["reply", "header", "mode", "declared_head"]);
    let declared_complete = complete(
        paths, names, NativeBody::Inline, fresh,
        advance.clone(), discarded.clone(), next.clone(),
        release_head.clone(), release_head.clone(), repeat,
        TokenStream::new(),
    );
    let declared = (!streaming).then(|| quote! {
        if let Some(#declared_head) = <<#route as #core::manifold::Route<#state>>::Response<'_, 'd>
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

    let [admission, tasks, quotas, key] =
        names.locals(["admission", "tasks", "quotas", "key"]);
    let (reserve, stream_state, stream_branch) = if let Some(task) = task {
        let quota = task.quota();
        let available = match quota {
            Some(index) => quote! {
                if #quotas[#index] == 0 { None } else { #tasks.admit() }
            },
            None => quote!(#tasks.admit()),
        };
        let failure = rejected(
            paths, names, fresh,
            quote!(#h1::wire::parsing::Rejection::Close(
                #http::h1::codec::canned::SERVICE_UNAVAILABLE,
            )),
            TokenStream::new(),
        );
        let reserve = quote! {
            let #admission = match #response.method() {
                #http::payload::response::Method::Head => None,
                #http::payload::response::Method::Other
                | #http::payload::response::Method::Connect => {
                    let #admission = #available;
                    match #admission {
                        Some(#admission) => Some(#admission),
                        None => {
                            #release_input
                            #release_projected
                            #release_head
                            let #output = #native;
                            #failure
                        }
                    }
                }
            };
        };
        let scope =
            context.plan.spec.request_scope(::core::iter::once(task.route.entry));
        let slot_arguments = scope.application();
        let slot = task.request();
        let destination = super::super::transaction::destination(&transaction);
        let stream_state = quote!(#destination {
            storage: #admission,
            marker: ::core::marker::PhantomData::<fn() -> #slot #slot_arguments>,
        });
        let debit = quota.map(|index| quote!(#quotas[#index] -= 1;));
        let complete = stream_completion(
            paths, names, fresh, true, advance.clone(), next.clone(),
            { let park = super::task::park(context, plan, quote!(#key)); quote!(#debit #park) },
            quote! { #release_value #release_head },
        );
        (
            reserve,
            stream_state,
            quote! {
                #h1::wire::output::Continuation::Stream(#output, #key) => {
                    #complete
                }
            },
        )
    } else {
        (
            TokenStream::new(), quote!(()),
            quote! {
                #h1::wire::output::Continuation::Stream(_, never) => match never {},
            },
        )
    };
    let capture_ref = if streaming { quote!(&mut ()) } else { quote!(#capture) };
    let optional_gzip = !streaming;
    let compression_slot = names.local("plain_compression");
    let compression_local = streaming.then(|| quote!(let mut #compression_slot = ();));
    let response_compression = if streaming { quote!(&mut #compression_slot) } else { compression };

    let release_admission = streaming.then(|| quote!(drop(#admission);));
    let branches = [false, true].map(|owned| {
        let access = if owned { quote!(owned) } else { quote!(borrowed) };
        let ready_value = match &empty_at {
            Some(origin) => quote!(<#policy as #core::body::Policy>::empty_at(#origin)),
            None => quote!(<#policy as #core::body::Policy>::#access::<#source>(&#value)),
        };
        let slot = if owned && !streaming {
            quote!(#http::owner::handoff::Slot::new(
                <#policy as #core::body::Policy>::owned_body::<#source>(&#value),
            ))
        } else {
            quote!(#http::owner::handoff::Slot::ready(None))
        };
        let deferred = if owned && !streaming {
            let content = quote!(
                <#policy as #core::body::Policy>::into_body::<#source>(#value)
            );
            let content = if plan.streaming {
                quote!(#core::o3::base::Either::Left(#content))
            } else {
                content
            };
            quote! {
                #h1::wire::output::Continuation::Deferred(#output, ()) => {
                    let #response_body = #content;
                    if let Some(#record) =
                        #core::life::response::Capture::record(#capture)
                    {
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
            quote! {
                #h1::wire::output::Continuation::Deferred(_, never) => match never {},
            }
        };
        quote! {
            let #completion = #invoke_label: {
                let #projected = #projection;
                let #ready = #ready_value;
                let #input = match <#request as #core::route::Project>::try_view(&#projected, #ready) {
                    Ok(#input) => #input,
                    Err(#error) => {
                        #release_admission
                        break #invoke_label #h1::wire::output::Continuation::Rejected(
                            #native, #h1::wire::Failure::route::<#request>(#error),
                        );
                    }
                };
                let #reply = <#route as #core::manifold::Route<#state>>::invoke(
                    #input, #application,
                );
                let #header = #h1::wire::output::Headers {
                    value: #date,
                    dated: <#route as #h1::route::PolicyOf>::POLICY.date,
                    server: <#route as #h1::route::PolicyOf>::POLICY.server,
                    response: #response,
                };
                #compression_local
                let #mode = #h1::wire::output::Mode::new::<#optional_gzip>(
                    <#route as #h1::route::PolicyOf>::POLICY.mode, #response.coding(), #response_compression,
                );
                #declared
                <_ as #http::payload::response::dispatch::Response<
                    '_, 'd, #route,
                >>::consume(#reply, #transaction {
                    native: #native,
                    date: #header,
                    mode: #mode,
                    slot: #slot,
                    capture: #capture_ref,
                    stream: #stream_state,
                })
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
    let projection_failure = {
        let release = if streaming {
            TokenStream::new()
        } else if fresh {
            release_head.clone()
        } else {
            quote!(#release_value #release_head)
        };
        let rejection = rejected(
            paths, names, fresh,
            quote!(#h1::wire::parsing::Rejection::Failed(
                #h1::wire::Failure::Projection(#error),
            )),
            release,
        );
        let release_before = if streaming {
            quote! { #release_admission #release_value #release_head }
        } else if fresh { quote!(#release_value) } else { TokenStream::new() };
        quote! {
            let (#value, #error) = #error.into_parts();
            #release_projected
            #release_before
            let #output = #native;
            #rejection
        }
    };
    if empty_at.is_some() {
        return quote! { #reserve #borrowed };
    }
    let normalized = normalize_body(names, normalize, borrowed, owned, projection_failure);
    quote! { #reserve #normalized }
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
    let [native, output, framing, payload, connection, lifecycle, session,
        exchange, capture, error, checkpoint, deferred_action] =
        names.locals(["native", "output", "framing", "payload",
            "connection", "lifecycle", "session", "exchange", "capture",
            "error", "checkpoint", "deferred_action"]);
    let input_finished = head.then(|| quote! {
        #core::life::Mode::observe(
            #lifecycle, #core::life::Event::InputFinished(#exchange),
        );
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
            #framing.finish(#payload);
            let #error = #h1::wire::Failure::Input(#error);
            #core::life::Mode::diagnostic(#lifecycle, &#error);
            *#deferred_action = Some(#error.body());
            #native = #output;
            #native.get_mut().truncate(#checkpoint);
            *#capture = ::core::default::Default::default();
            return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
        }
        #framing.finish(#payload);
        *#connection = #connection.join(#next);
        *#capture = ::core::default::Default::default();
        #finish
    }
}


pub(super) fn nonfiber_resume(
    paths: &Paths,
    names: &Generics,
    state: &syn::Ident,
    variant: &syn::Ident,
    tag: &syn::Ident,
    request_type: TokenStream,
    route: &syn::TypePath,
    finish: TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let layout = quote!(#h1::session::raw::Body);
    let fiber = &paths.fiber;
    let mode = names.ident("__M");
    let identity = names.ident("__ID");
    let connection_id = quote!(
        #fiber::dope::manifold::network::listener::conn::Id<'d, #identity>
    );
    let projection = quote!(<#request_type as #core::route::Schema>::Head);
    let policy = quote!(<#request_type as #core::route::Schema>::Body);
    let evidence = quote!(
        <#mode as #core::life::Mode<#connection_id, u64>>::Body<'_>
    );
    let [request, request_tag, selected, head, response, content_length, stored,
        exchange, framing, payload, rest, body_progress, complete, parts,
        amount, source_len, expected, lifecycle, error, cause, deferred_action,
        clock, date, used, body_len, decoder, source, admitted_body, output, native, failure] =
        names.locals(["request", "request_tag", "selected", "head", "response",
            "content_length", "stored", "exchange", "framing", "payload",
            "rest", "body_progress", "complete", "parts", "amount", "source_len",
            "expected", "lifecycle", "error", "cause", "deferred_action",
            "clock", "date", "used", "body_len", "decoder", "source",
            "admitted_body", "output", "native", "failure"]);
    let read = quote!(<<#policy as #core::body::Policy>::Decoder
        as #core::body::Fragments>::READ);
    let cancel = quote! {
        if #read {
            *#request_tag = 0;
            unsafe {
                ::core::ptr::drop_in_place(::core::ptr::from_mut(&mut *#head));
                ::core::ptr::drop_in_place(::core::ptr::from_mut(&mut *#stored));
            }
        } else {
            let #amount = {
                let view = <#policy as #core::body::Policy>::state_body(&*#stored);
                <#evidence as #core::body::credit::Evidence>::credit(
                    view.len(), view.count(),
                )
            };
            *#request_tag = 0;
            unsafe { ::core::ptr::drop_in_place(::core::ptr::from_mut(&mut *#stored)); }
            #core::body::credit::Evidence::released(
                &mut #core::life::Mode::body(#lifecycle, #exchange),
                #amount, #core::body::credit::Disposition::Discarded,
            );
            unsafe { ::core::ptr::drop_in_place(::core::ptr::from_mut(&mut *#head)); }
        }
    };
    let reject_mismatch = rejected(
        paths, names, false,
        quote!(#h1::wire::parsing::Rejection::Close(
            #http::h1::codec::canned::BAD_REQUEST,
        )),
        quote!(drop(#head);),
    );
    let reject_admission = rejected(
        paths, names, false,
        quote!(#h1::wire::parsing::Rejection::Failed(
            #h1::wire::Failure::Admission(#cause),
        )),
        quote!(drop(#failure); drop(#decoder); drop(#head);),
    );
    quote! {
        #state::#variant { .. } => {
            let #selected = ::core::ptr::from_mut(&mut *#request).cast::<#layout<#tag,
                <#projection as #core::request::raw::Projection<#request_type>>::Data<
                    #http::o3::buffer::storage::Shared
                >,
                #h1::wire::response::Context,
                Option<usize>,
                <#policy as #core::body::Policy>::State<'d>,
                #core::life::exchange::Id<#connection_id, u64>,
            >>();
            let #layout {
                tag: #request_tag, head: #head, response: #response,
                content_length: #content_length, body: #stored,
                exchange: #exchange,
            } = unsafe { &mut *#selected };
            let #exchange = *#exchange;
            let #response = *#response;
            let #content_length =
                #core::body::admit::Length::from_option(*#content_length);
            let #complete = match #framing.resume(
                #payload, #rest, #stored, #body_progress,
            ) {
                Ok(#complete) => #complete,
                Err(#error) => {
                    #cancel
                    #exchange.retire(#lifecycle, #core::life::Outcome::Cancelled);
                    #framing.finish(#payload);
                    #core::life::Mode::diagnostic(#lifecycle, &#error);
                    *#deferred_action = Some(#error.body());
                    return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
                }
            };
            if !#read {
                let #parts = #payload.take();
                let #amount = <#evidence as #core::body::credit::Evidence>::credit(
                    #parts.len(), #parts.count(),
                );
                if let Err(#error) =
                    <#policy as #core::body::Policy>::append(#stored, #parts)
                {
                    let (#parts, #error) = #error.into_parts();
                    drop(#parts);
                    #cancel
                    let #error = #h1::wire::Failure::Assembly(#error);
                    #core::life::Mode::diagnostic(#lifecycle, &#error);
                    #core::life::sequence::Mode::reject(#lifecycle, #exchange);
                    #framing.finish(#payload);
                    *#deferred_action = Some(#error.body());
                    return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
                }
                #core::body::credit::Evidence::reserved(
                    &mut #core::life::Mode::body(#lifecycle, #exchange), #amount,
                );
            }
            let Some(#complete) = #complete else { return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native)); };
            let #date = #clock.load();
            #core::life::Mode::observe(
                #lifecycle, #core::life::Event::InputFinished(#exchange),
            );
            let #used = #complete.consumed;
            let #body_len = #complete.body_len;
            let (#source_len, #amount) = if #read {
                (0, ::core::default::Default::default())
            } else {
                let view = <#policy as #core::body::Policy>::state_body(&*#stored);
                (
                    view.len(),
                    <#evidence as #core::body::credit::Evidence>::credit(
                        view.len(), view.count(),
                    ),
                )
            };
            *#request_tag = 0;
            let #stored = unsafe { ::core::ptr::read(::core::ptr::from_ref(&*#stored)) };
            let #head = unsafe {
                #http::o3::mem::slot::Vacant::new(
                    &mut *::core::ptr::from_mut(&mut *#head)
                        .cast::<::core::mem::MaybeUninit<_>>(),
                ).assume_init()
            };
            let (#decoder, #source) =
                <#policy as #core::body::Policy>::into_parts(#stored);
            if !#read {
                let #expected = match <#policy as #core::body::Policy>::RETENTION {
                    #core::body::admit::Retention::Discarded => 0,
                    #core::body::admit::Retention::Retained => #body_len,
                };
                if #source_len != #expected {
                    drop(#source);
                    drop(#decoder);
                    #core::body::credit::Evidence::released(
                        &mut #core::life::Mode::body(#lifecycle, #exchange),
                        #amount, #core::body::credit::Disposition::Discarded,
                    );
                    let #output = #native;
                    #reject_mismatch
                }
            }
            let #admitted_body = #core::body::admit::Plan::new(
                <#policy as #core::body::Policy>::RETENTION,
                <#route>::MAX_BODY, #content_length,
            ).try_finish(<#route>::MAX_BODY, #body_len, #source);
            if !#read {
                #core::body::credit::Evidence::released(
                    &mut #core::life::Mode::body(#lifecycle, #exchange),
                    #amount,
                    match &#admitted_body {
                        Ok(_) => #core::body::credit::Disposition::Admitted,
                        Err(_) => #core::body::credit::Disposition::Discarded,
                    },
                );
            }
            let #admitted_body = match #admitted_body {
                Ok(#admitted_body) => #admitted_body,
                Err(#failure) => {
                    let #cause = match &#failure {
                        #core::body::admit::Error::Admission(failed) => *failed.error(),
                        #core::body::admit::Error::Storage(failed) => *failed.error(),
                    };
                    let #output = #native;
                    #reject_admission
                }
            };
            #finish
        }
    }
}

pub(super) fn duplex_body(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    environment: TokenStream,
    source: TokenStream,
    normalize: TokenStream,
    empty_at: Option<TokenStream>,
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
    let [native, output, value, projected, ready, input, raw, error, response,
        framing, payload, exchange, lifecycle, session, handoff, transitions,
        staged, capture, checkpoint, deferred_action, response_body] =
        names.locals(["native", "output", "value", "projected", "ready", "input",
            "raw", "error", "response", "framing", "payload", "exchange",
            "lifecycle", "session", "handoff", "transitions", "staged", "capture",
            "checkpoint", "deferred_action", "response_body"]);
    let release_value = empty_at.is_none().then(|| quote!(drop(#value);));
    let release_projected = fresh.then(|| quote!(drop(#projected);));
    let opening_label = names.lifetime("opening");
    let projected_view = upgrade.then(|| quote! {
        let #projected = <<#request as #core::route::Schema>::Head
            as #core::request::raw::Read<#request>>::view(&#projected);
    });
    let empty_terminal = terminal(names, quote!(#h1::session::drive::Finish::Flush));
    let owned_terminal = terminal(names, quote!(#h1::session::drive::Finish::Owned));
    let fixed = quote!(#core::manifold::Content::Left(
        #core::manifold::Bytes::Fixed(#response_body),
    ));
    let fixed = if plan.streaming {
        quote!(#core::o3::base::Either::Left(#fixed))
    } else { fixed };
    let kind = if upgrade {
        quote!(#http::h1::switch::Kind::Upgrade)
    } else { quote!(#http::h1::switch::Kind::Connect) };
    let input_finished = fresh.then(|| quote! {
        #core::life::Mode::observe(
            #lifecycle, #core::life::Event::InputFinished(#exchange),
        );
    });
    let projection_rejected = rejected(
        paths, names, fresh,
        quote!(#h1::wire::parsing::Rejection::Failed(
            #h1::wire::Failure::Projection(#error),
        )),
        TokenStream::new(),
    );
    let route_rejected = rejected(
        paths, names, fresh,
        quote!(#h1::wire::parsing::Rejection::Failed(
            #error,
        )),
        TokenStream::new(),
    );
    let opening = if upgrade {
        let rejection = rejected(
            paths, names, fresh, quote!(#error), TokenStream::new(),
        );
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
    } else { TokenStream::new() };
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
        let access = if owned { quote!(owned) } else { quote!(borrowed) };
        let ready_value = match &empty_at {
            Some(origin) => quote!(<#policy as #core::body::Policy>::empty_at(#origin)),
            None => quote!(<#policy as #core::body::Policy>::#access::<#source>(&#value)),
        };
        quote! {
            let #raw = #opening_label: {
                let #error = {
                    let #projected = #projection;
                    #projected_view
                    let #ready = #ready_value;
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
                #framing.finish(#payload);
                let #error = #h1::wire::Failure::Input(#error);
                #core::life::Mode::diagnostic(#lifecycle, &#error);
                *#deferred_action = Some(#error.body());
                drop(#raw);
                #native.get_mut().truncate(#checkpoint);
                *#capture = ::core::default::Default::default();
                return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
            }
            #framing.finish(#payload);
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
    if empty_at.is_some() {
        return quote!(#borrowed);
    }
    let failure = quote! {
        let (#value, #error) = #error.into_parts();
        #release_value
        #release_projected
        #release_head
        let #output = #native;
        #projection_rejected
    };
    normalize_body(names, normalize, borrowed, owned, failure)
}

fn receiver_work(
    paths: &Paths,
    names: &Generics,
    receiver_type: &TokenStream,
    mode_type: &TokenStream,
    retained: bool,
    failure: TokenStream,
) -> (TokenStream, TokenStream) {
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let [receiver, ledger, proof, loan, work, ready, error, reason, parts,
        input, limits, bytes, pushed, never] = names.locals([
        "receiver", "ledger", "proof", "loan", "work", "ready", "error",
        "reason", "parts", "input", "limits", "bytes", "pushed", "never",
    ]);
    let stepped = names.lifetime("stepped");
    let pushed_label = names.lifetime("pushed");
    let step = quote! {
        #stepped: {
            let (#loan, #reason) =
                match <#receiver_type as #core::body::Build<'d>>::try_step(
                    #loan, &mut #ledger, &mut #proof,
                    #core::body::DEFAULT_BUILD_STEP_BUDGET,
                ) {
                    #core::body::stream::Drive::NeedInput => {
                        *#work = None;
                        break #stepped;
                    }
                    #core::body::stream::Drive::Pending => {
                        *#work = <#mode_type as #core::route::Mode>::streaming();
                        break #stepped;
                    }
                    #core::body::stream::Drive::Ready(#ready) => {
                        drop(#ready);
                        (
                            unsafe { #ledger.bind_mut(&mut *#receiver) },
                            #http::h1::codec::canned::BAD_REQUEST,
                        )
                    }
                    #core::body::stream::Drive::Failed { loan: #loan, error: #error } =>
                        (#loan, #h1::wire::Failure::task_flow::<#receiver_type>(#error)),
                    #core::body::stream::Drive::Rejected { loan: #loan, error: #error } =>
                        (#loan, #h1::wire::Failure::task_body(#error)),
                };
            #failure
        }
    };
    let push = if retained {
        quote! {
            let #limits = #core::body::credit::Limits::new(
                <#receiver_type as #core::body::Build<'d>>::max_body(#receiver),
                #core::body::DEFAULT_MAX_REQUEST_CHUNKS,
            );
            let mut #loan = unsafe { #ledger.bind_mut(&mut *#receiver) };
            #pushed_label: {
                let #reason = match <#receiver_type as #core::body::Push<
                    'd,
                    #http::o3::buffer::segments::Shape<#http::o3::buffer::resident::Shared<'d>>,
                >>::try_push(
                    &mut #loan, &mut #ledger, &mut #proof, #parts, #limits, #limits,
                ) {
                    #core::body::stream::Push::Accepted => break #pushed_label,
                    #core::body::stream::Push::Discarded(#never) => match #never {},
                    #core::body::stream::Push::Refused { input: #input, error: #error } => {
                        let #reason = #h1::wire::Failure::task_body(#error);
                        drop(#input);
                        #reason
                    }
                    #core::body::stream::Push::Failed(#error) =>
                        #h1::wire::Failure::task_body(#error),
                    #core::body::stream::Push::Rejected(#error) =>
                        #h1::wire::Failure::Route(
                            <#receiver_type as #core::body::Push<
                                'd,
                                #http::o3::buffer::segments::Shape<
                                    #http::o3::buffer::resident::Shared<'d>,
                                >,
                            >>::reject_push(#error),
                        ).body(),
                };
                #failure
            }
        }
    } else {
        quote! {
            let #bytes = #parts.len();
            let #pushed =
                <#receiver_type as #core::body::Build<'d>>::try_discard(#receiver, #bytes);
            drop(#parts);
            let #loan = unsafe { #ledger.bind_mut(&mut *#receiver) };
            if let Err(#error) = #pushed {
                let #reason = #h1::wire::Failure::task_body(#error);
                #failure
            }
        }
    };
    (push, step)
}

fn receiver_abandon(
    paths: &Paths,
    names: &Generics,
    receiver_type: &TokenStream,
    after: TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    let [request_tag, loan, reason, ledger, proof, error] =
        names.locals(["request_tag", "loan", "reason", "ledger", "proof", "error"]);
    quote! {
        *#request_tag = 0;
        let #loan = unsafe { #loan.into_slot() };
        let #reason =
            match <#receiver_type as #core::body::Build<'d>>::abandon(
                #loan, &mut #ledger, #proof,
            ) {
                Ok(()) => #reason,
                Err(#error) => #h1::wire::Failure::task_credit(#error),
            };
        #after
        return Err(#reason);
    }
}

pub(super) fn fiber_resume(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    task_plan: crate::app::serve::Task<'_, '_>,
    fiber_plan: &crate::app::serve::Fiber<'_>,
    state: &syn::Ident,
    variant: &syn::Ident,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let native = names.local("native");
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let layout_type = quote!(#h1::session::raw::Receiver);
    let tag = &plan.state.tag;
    let fiber = &paths.fiber;
    let route = &context.plan.entries[index].entry.route;
    let application = context.plan.spec.state.ty();
    let request_type = quote!(
        <#route as #fiber::manifold::runtime::TaskRoute<'d, #application>>::Request
    );
    let receiver_type = quote!(<#request_type as #core::route::Own>::Receiver<'d>);
    let mode_type = quote!(<#request_type as #core::route::Own>::Mode);
    let identity = names.ident("__ID");
    let exchange_type = quote!(#core::life::exchange::Id<
        #fiber::dope::manifold::network::listener::conn::Id<'d, #identity>, u64,
    >);
    let flat = crate::app::serve::flat::name(context.plan.spec, false);
    let future_variant = task_plan.phase("Future");
    let maker_index = syn::Index::from(fiber_plan.slot);
    let retained = !matches!(fiber_plan.body, crate::app::inputs::Body::Discarded);
    let [request, request_tag, selected, receiver, account, response, exchange, request_id, work, reply_context, outcome, ledger, used, proof, framing, payload, rest, body_progress, complete, parts, loan, ready, error, reason, capture, input, tasks, destination, future, task, makers, application_state, timer, quotas, active, lifecycle, connection, deferred_action] = names.locals(["request", "request_tag", "selected", "receiver", "account", "response", "exchange", "request_id", "work", "reply_context", "outcome", "ledger", "used", "proof", "framing", "payload", "rest", "body_progress", "complete", "parts", "loan", "ready", "error", "reason", "capture", "input", "tasks", "destination", "future", "task", "makers", "application_state", "timer", "quotas", "active", "lifecycle", "connection", "deferred_action"]);
    let park = super::task::park(context, plan, quote!(#task));
    let present = plan.active_present(quote!(&*#active));
    let built_label = names.lifetime("built");
    let admitted_label = names.lifetime("admitted");
    let partial_failure = receiver_abandon(paths, names, &receiver_type, quote! {
        #core::life::sequence::Mode::reject(#lifecycle, #exchange);
        #framing.finish(#payload);
    });
    let (push, step) = receiver_work(
        paths, names, &receiver_type, &mode_type, retained, partial_failure,
    );
    let end_failure = receiver_abandon(paths, names, &receiver_type, quote! {
        #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
        *#capture = ::core::default::Default::default();
    });
    let quota_check = task_plan.quota().map(|index| quote! {
        if #quotas[#index] == 0 {
            drop(#input);
            #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
            *#capture = ::core::default::Default::default();
            return Err(#http::h1::codec::canned::SERVICE_UNAVAILABLE);
        }
    });
    let quota_debit = task_plan.quota().map(|index| quote!(#quotas[#index] -= 1;));
    quote! {
#state::#variant { .. } => {
    let #selected = ::core::ptr::from_mut(&mut *#request).cast::<#layout_type<#tag,
        #receiver_type, #core::body::credit::raw::Account, #h1::wire::response::Context,
        #exchange_type, #http::request::Id<'d>, Option<#mode_type>,
    >>();
    let #layout_type {
        tag: #request_tag, receiver: #receiver, account: #account, response: #response,
        exchange: #exchange, id: #request_id, work: #work,
    } = unsafe { &mut *#selected };
    let #exchange = *#exchange;
    let #request_id = *#request_id;
    let #reply_context = *#response;
    let #outcome = #account.scope(|mut #ledger| {
        let #used;
        let mut #proof;
        if matches!(#framing, #h1::session::Framing::Empty(_)) {
            #used = 0;
            #proof = #core::life::Mode::body(#lifecycle, #exchange);
        } else {
            if #work.is_some() {
                let mut #proof = #core::life::Mode::body(#lifecycle, #exchange);
                let #loan = unsafe { #ledger.bind_mut(&mut *#receiver) };
                
#step

                return Ok(());
            }
            let #complete = match #framing.resume(
                #payload, #rest, &mut (), #body_progress,
            ) {
                Ok(#complete) => #complete,
                Err(#error) => {
                    let #loan = unsafe { #ledger.bind_mut(&mut *#receiver) };
                    *#request_tag = 0;
                    <#receiver_type as #core::body::Build<'d>>::cancel(
                        unsafe { #loan.into_slot() },
                        #core::life::Mode::body(#lifecycle, #exchange),
                    );
                    #exchange.retire(#lifecycle, #core::life::Outcome::Cancelled);
                    #framing.finish(#payload);
                    #core::life::Mode::diagnostic(#lifecycle, &#error);
                    return Err(#error.body());
                }
            };
            let #parts = #payload.take();
            {
                let mut #proof = #core::life::Mode::body(#lifecycle, #exchange);
                
#push
#step


            }
            let Some(#complete) = #complete else { return Ok(()); };
            #core::life::Mode::observe(#lifecycle, #core::life::Event::InputFinished(#exchange));
            #proof = #core::life::Mode::body(#lifecycle, #exchange);
            if let Err(#error) = <#receiver_type as #core::body::Build<'d>>::try_exact(
                #receiver, #complete.body_len,
            ) {
                let #loan = unsafe { #ledger.bind_mut(&mut *#receiver) };
                let #reason = #h1::wire::Failure::task_body(#error);
                
#end_failure
            }
            #used = #complete.consumed;
        }
        
let #loan = unsafe { #ledger.bind_mut(&mut *#receiver) };
let #ready = #built_label: {
    let (#loan, #reason) = match <#receiver_type as #core::body::Build<'d>>::try_step(
        #loan, &mut #ledger, &mut #proof, #core::body::DEFAULT_BUILD_STEP_BUDGET,
    ) {
        #core::body::stream::Drive::Ready(#ready) => break #built_label #ready,
        #core::body::stream::Drive::Pending => {
            *#work = <#mode_type as #core::route::Mode>::streaming();
            drop(#proof);
            if let Err(#error) = #rest.advance(#used) {
                #framing.finish(#payload);
                let #error = #h1::wire::Failure::Input(#error);
                #core::life::Mode::diagnostic(#lifecycle, &#error);
                *#request_tag = 0;
                unsafe { ::core::ptr::drop_in_place(#receiver); }
                *#capture = ::core::default::Default::default();
                return Err(#error.body());
            }
            #framing.finish(#payload);
            *#capture = ::core::default::Default::default();
            return Ok(());
        }
        #core::body::stream::Drive::NeedInput => (
            unsafe { #ledger.bind_mut(&mut *#receiver) },
            #http::h1::codec::canned::BAD_REQUEST,
        ),
        #core::body::stream::Drive::Failed { loan: #loan, error: #error } => (#loan, #h1::wire::Failure::task_flow::<#receiver_type>(#error)),
        #core::body::stream::Drive::Rejected { loan: #loan, error: #error } => (#loan, #h1::wire::Failure::task_body(#error)),
    };
    
#end_failure
};
let #ready = #admitted_label: {
    let (#loan, #proof, #error) = {
        let #outcome = <#receiver_type as #core::body::Build<'d>>::try_admit(
            #ready, &mut #ledger, #proof,
        );
        match #outcome {
            Ok(#ready) => break #admitted_label #ready,
            Err(#error) => #error,
        }
    };
    let #reason = #h1::wire::Failure::task_body(#error);
    
#end_failure
};

*#request_tag = 0;
let #ready = unsafe { #ready.into_slot() };
let #input: <#request_type as #core::route::Own>::Input<'d> =
    <#receiver_type as #core::body::Build<'d>>::into_output(#ready).into();
#quota_check
let Some(#destination) = #tasks.admit() else {
    drop(#input);
    #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
    *#capture = ::core::default::Default::default();
    return Err(#http::h1::codec::canned::SERVICE_UNAVAILABLE);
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
#core::life::Mode::observe(#lifecycle, #core::life::Event::TaskAdmitted(#exchange));
if let Err(#error) = #rest.advance(#used) {
    #framing.finish(#payload);
    let #error = #h1::wire::Failure::Input(#error);
    #core::life::Mode::diagnostic(#lifecycle, &#error);
    *#capture = ::core::default::Default::default();
    return Err(#error.body());
}
#framing.finish(#payload);
*#connection = #connection.join(#reply_context.connection());
*#capture = ::core::default::Default::default();
Ok(())


    });
    if let Err(#reason) = #outcome {
        *#deferred_action = Some(#reason);
        return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
    }
    if #present || #work.is_some() || #rest.as_slice().is_empty() {
        return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
    }
    return ::core::ops::ControlFlow::Continue(#native);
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
    state: &syn::Ident,
    variant: &syn::Ident,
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
    let body_layout = quote!(#h1::session::raw::Receiver);
    let tag = &plan.state.tag;
    let fiber = &paths.fiber;
    let operation = plan.operations[index];
    let entry = &context.plan.entries[operation];
    let route = &entry.entry.route;
    let application = context.plan.spec.state.ty();
    let request_type = quote!(
        <#route as #fiber::manifold::runtime::TaskRoute<'d, #application>>::Request
    );
    let receiver_type = quote!(<#request_type as #core::route::Own>::Receiver<'d>);
    let mode_type = quote!(<#request_type as #core::route::Own>::Mode);
    let identity = names.ident("__ID");
    let exchange_type = quote!(#core::life::exchange::Id<
        #fiber::dope::manifold::network::listener::conn::Id<'d, #identity>, u64,
    >);
    let flat = crate::app::serve::flat::name(context.plan.spec, false);
    let future_variant = task_plan.phase("Future");
    let maker_index = syn::Index::from(fiber_plan.slot);
    let retained = !matches!(fiber_plan.body, crate::app::inputs::Body::Discarded);
    let [request, request_tag, selected, receiver, account, response, exchange, request_id, work, reply_context, outcome, ledger, used, proof, framing, payload, rest, parts, loan, ready, error, reason, capture, input, tasks, destination, future, task, makers, application_state, timer, quotas, lifecycle, connection, deferred_action, owner, projected, head_loan, head_len, layout, params, raw, open, length, expectation, consumed, len, frame, received, track, source, hold, ranges, head, body, start, framed, value, rejection] = names.locals(["request", "request_tag", "selected", "receiver", "account", "response", "exchange", "request_id", "work", "reply_context", "outcome", "ledger", "used", "proof", "framing", "payload", "rest", "parts", "loan", "ready", "error", "reason", "capture", "input", "tasks", "destination", "future", "task", "makers", "application_state", "timer", "quotas", "lifecycle", "connection", "deferred_action", "owner", "projected", "head_loan", "head_len", "layout", "params", "raw", "open", "length", "expectation", "consumed", "len", "frame", "received", "track", "source", "hold", "ranges", "head", "body", "start", "framed", "value", "rejection"]);
    let park = super::task::park(context, plan, quote!(#task));
    let head_label = names.lifetime("head");
    let input_label = names.lifetime("input");
    let failure = receiver_abandon(paths, names, &receiver_type, TokenStream::new());
    let (push, step) = receiver_work(
        paths, names, &receiver_type, &mode_type, retained, failure,
    );
    let fresh_quota_check = task_plan.quota().map(|index| quote! {
        if #quotas[#index] == 0 {
            drop(#input);
            break #head_label #h1::wire::parsing::Rejection::Close(
                #http::h1::codec::canned::SERVICE_UNAVAILABLE,
            );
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
if let Err(#error) = #rest.advance(#consumed) {
    #framing.finish(#payload);
    let #error = #h1::wire::Failure::Input(#error);
    #core::life::Mode::diagnostic(#lifecycle, &#error);
    *#deferred_action = Some(#error.body());
    *#capture = ::core::default::Default::default();
    return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
}
#framing.finish(#payload);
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
        let #body = match #core::body::Body::try_new(
            #track, #http::o3::buffer::segments::Shape::<#http::o3::buffer::resident::Shared<'d>>::Empty,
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
                    let #body = #http::o3::buffer::segments::Shape::from(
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
        let partial = quote! {

let #owner = match <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::retain(
    #head_loan, #head_len,
) {
    Ok(#owner) => #owner,
    Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#error),
};
let #projected = match unsafe {
    <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::owned(
        #owner, #layout, #params, #raw,
    )
} {
    Ok(#projected) => #projected,
    Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#error),
};
let #open = match #core::body::admit::Plan::new(
    <#request_type as #core::route::Schema>::BODY_RETENTION, <#route>::MAX_BODY, #length,
).try_open(<#route>::MAX_BODY) {
    Ok(#open) => #open,
    Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#h1::wire::Failure::Admission(#error)),
};
let #receiver = match <#request_type as #core::route::Own>::start_receive(
    #projected, #request_id, #open,
) {
    Ok(#receiver) => #receiver,
    Err(#error) => break #head_label #h1::wire::parsing::Rejection::Close(
        #h1::wire::Failure::Route(<#request_type as #core::route::Own>::reject(#error)).body(),
    ),
};
*#request = #state::#variant {
    receiver: #receiver,
    account: #core::body::credit::raw::Account::new(),
    response: #response,
    exchange: #exchange,
    id: #request_id,
    work: None,
};
let #selected = ::core::ptr::from_mut(&mut *#request).cast::<
    #body_layout<#tag,
        #receiver_type, #core::body::credit::raw::Account, #h1::wire::response::Context,
        #exchange_type, #http::request::Id<'d>, Option<#mode_type>,
    >
>();
let #body_layout { tag: #request_tag, receiver: #receiver, account: #account, work: #work, .. } = unsafe { &mut *#selected };
let #parts = #payload.take();
let #outcome = #account.scope(|mut #ledger| {
    
#push
#step


    Ok(())
});
if let Err(#reason) = #outcome {
    break #head_label #h1::wire::parsing::Rejection::Close(#reason);
}
if let Err(#error) = #rest.advance(#used) {
    #account.scope(|mut #ledger| {
        let #loan = unsafe { #ledger.bind_mut(&mut *#receiver) };
        *#request_tag = 0;
        <#receiver_type as #core::body::Build<'d>>::cancel(
            unsafe { #loan.into_slot() }, #core::life::Mode::body(#lifecycle, #exchange),
        );
    });
    #exchange.retire(#lifecycle, #core::life::Outcome::Cancelled);
    #framing.finish(#payload);
    let #error = #h1::wire::Failure::Input(#error);
    #core::life::Mode::diagnostic(#lifecycle, &#error);
    *#deferred_action = Some(#error.body());
    *#capture = ::core::default::Default::default();
    return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
}
if #expectation.is_continue() {
    #continue100
}
*#capture = ::core::default::Default::default();
return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));

        };
        let complete = quote! {

let (#consumed, #received) = #frame;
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
        (#received, _) => {
            let #owner = match <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::retain(
                #head_loan, #head_len,
            ) {
                Ok(#owner) => #owner,
                Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#error),
            };
            let #source = match #received {
                #h1::wire::body::Payload::Streamed(#body) => #body.take(),
                #h1::wire::body::Payload::Inline(_) | #h1::wire::body::Payload::Chunked(_) | #h1::wire::body::Payload::Discarded(_) => #http::o3::buffer::segments::Shape::Empty,
            };
            (#owner, #source)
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
    let #body = match #core::body::Body::try_new(#track, #source) {
        Ok(#body) => #body,
        Err(#error) => break #head_label #h1::wire::parsing::Rejection::Failed(#h1::wire::Failure::Bind(
            #core::request::BindError::Body(#error.discard()),
        )),
    };
    <#request_type as #core::route::Own>::buffered(#head, #request_id, #body)
};
drop(#proof);

#install

        };
        let grammar = body_frame(
            paths, names, &request_type, route, quote!(()), quote!(&mut ()), false,
        );
        quote! {
            #grammar

            let #frame = match #framed {
                ::core::ops::ControlFlow::Continue(#frame) => #frame,
                ::core::ops::ControlFlow::Break((#used, #length)) => {
                    #partial
                }
            };
            #complete
        }
    };
    quote! {
        let #reply_context = #response;
        let #rejection = #head_label: {
            #admit_query
            #body
        };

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
    let fiber = &paths.fiber;
    let h1 = &paths.h1;
    let environment = names.lifetime("env");
    let application = context.plan.spec.state.ty();
    let identity = names.ident("__ID");
    let mode = names.ident("__M");
    let connection_id = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #identity>);
    let exchange_type = quote!(#core::life::exchange::Id<#connection_id, u64>);
    let evidence = quote!(<#mode as #core::life::Mode<#connection_id, u64>>::Body<'_>);
    let state = &plan.state.name;
    let receiver_layout = quote!(#h1::session::raw::Receiver);
    let sync_layout = quote!(#h1::session::raw::Body);
    let tag = &plan.state.tag;
    let [request, selected, request_tag, receiver, account, head, body, exchange,
        ledger, loan, proof, amount, view, lifecycle] =
        names.locals(["request", "selected", "request_tag", "receiver", "account",
            "head", "body", "exchange", "ledger", "loan", "proof", "amount",
            "view", "lifecycle"]);
    let arms = plan.heads().filter(|(_, item)| !item.entry.upgrade && !item.empty_body())
        .map(|(index, item)| {
            let variant = super::super::plan::State::body(index);
            let schema = item.entry.schema(paths, application, &environment);
            let cleanup = if matches!(item.mode, crate::app::serve::Mode::Fiber { .. }) {
                let receiving = quote!(<#schema as #core::route::Own>::Receiver<'d>);
                let receiving_mode = quote!(<#schema as #core::route::Own>::Mode);
                quote! {
                    let #selected = ::core::ptr::from_mut(&mut *#request).cast::<
                        #receiver_layout<#tag, #receiving, #core::body::credit::raw::Account,
                            #h1::wire::response::Context, #exchange_type,
                            #http::request::Id<'d>, Option<#receiving_mode>>
                    >();
                    let #receiver_layout { tag: #request_tag, receiver: #receiver,
                        account: #account, exchange: #exchange, .. } =
                        unsafe { &mut *#selected };
                    let #exchange = *#exchange;
                    #account.scope(|mut #ledger| {
                        let #proof = #core::life::Mode::body(#lifecycle, #exchange);
                        let #loan = unsafe { #ledger.bind_mut(&mut *#receiver) };
                        *#request_tag = 0;
                        let #loan = unsafe { #loan.into_slot() };
                        <#receiving as #core::body::Build<'d>>::cancel(#loan, #proof);
                    });
                    #exchange.retire(#lifecycle, #core::life::Outcome::Cancelled);
                }
            } else {
                let projection = quote!(<#schema as #core::route::Schema>::Head);
                let policy = quote!(<#schema as #core::route::Schema>::Body);
                quote! {
                    let #selected = ::core::ptr::from_mut(&mut *#request).cast::<
                        #sync_layout<#tag,
                            <#projection as #core::request::raw::Projection<#schema>>::Data<
                                #http::o3::buffer::storage::Shared
                            >,
                            #h1::wire::response::Context, Option<usize>,
                            <#policy as #core::body::Policy>::State<'d>, #exchange_type
                        >
                    >();
                    let #sync_layout { tag: #request_tag, head: #head,
                        body: #body, exchange: #exchange, .. } = unsafe { &mut *#selected };
                    let #exchange = *#exchange;
                    if <<#policy as #core::body::Policy>::Decoder as #core::body::Fragments>::READ {
                        *#request_tag = 0;
                        unsafe {
                            ::core::ptr::drop_in_place(::core::ptr::from_mut(&mut *#head));
                            ::core::ptr::drop_in_place(::core::ptr::from_mut(&mut *#body));
                        }
                    } else {
                        let #amount = {
                            let #view = <#policy as #core::body::Policy>::state_body(&*#body);
                            <#evidence as #core::body::credit::Evidence>::credit(
                                #view.len(), #view.count(),
                            )
                        };
                        *#request_tag = 0;
                        unsafe { ::core::ptr::drop_in_place(::core::ptr::from_mut(&mut *#body)); }
                        #core::body::credit::Evidence::released(
                            &mut #core::life::Mode::body(#lifecycle, #exchange), #amount,
                            #core::body::credit::Disposition::Discarded,
                        );
                        unsafe { ::core::ptr::drop_in_place(::core::ptr::from_mut(&mut *#head)); }
                    }
                    #exchange.retire(#lifecycle, #core::life::Outcome::Cancelled);
                }
            };
            quote!(#state::#variant { .. } => { #cleanup })
        });
    quote! {
        match &mut *#request {
            #(#arms,)*
            _ => {}
        }
    }
}

pub(super) fn guard(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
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
    let [native, output, capture, response, date, line_value, guard_head, guard_method,
        guard_form, application_state, completion, writer, lifecycle, session,
        id, exchange, error, response_body, connection, framing, payload,
        deferred_action, checkpoint, never] =
        names.locals(["native", "output", "capture", "response", "date",
            "guard_line", "guard_head", "guard_method", "guard_form", "application_state",
            "completion", "writer", "lifecycle", "session", "id", "exchange",
            "error", "response_body", "connection", "framing", "payload",
            "deferred_action", "checkpoint", "never"]);
    let finish_output = names.local("finish_output");
    let owned_terminal = terminal(names, quote!(#finish_output));
    let fixed_body = quote!(#core::manifold::Content::Left(
        #core::manifold::Bytes::Fixed(#response_body),
    ));
    let fixed_body = if plan.streaming {
        quote!(#core::o3::base::Either::Left(#fixed_body))
    } else { fixed_body };
    let finish = |body: NativeBody| {
        let clear = matches!(body, NativeBody::External).then(|| quote! {
            let #output =
                #fiber::dope::manifold::network::listener::conn::write::Output::clear(#output);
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
        commit(paths, names, body, quote! {
            #exchange.retire(#lifecycle, #core::life::Outcome::Rejected);
            if let Err(#error) = #advance {
                #framing.finish(#payload);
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
            #framing.finish(#payload);
            *#connection = #h1::wire::head::Connection::Close;
            #release
            *#capture = ::core::default::Default::default();
            #submit
        })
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
        paths, names, request, line, fresh,
        item.entry.upgrade || !item.entry.guards.is_empty(),
    );
    let connect = (matches!(item.mode, crate::app::serve::Mode::Duplex { .. })
        && !item.entry.upgrade).then(|| quote! {
        if matches!(#response.connection(), #h1::wire::head::Connection::Close) {
            break #head #h1::wire::parsing::Rejection::Failed(
                #h1::wire::Failure::BadRequest,
            );
        }
    });
    let nonempty = if item.empty_body() {
        quote! {
            _ => break #head #h1::wire::parsing::Rejection::Failed(
                #h1::wire::Failure::BadRequest,
            ),
        }
    } else { quote!(_ => {}) };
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
    let [input, rest, source, line, date, clock, ids, request_id, exchange,
        lifecycle, session, id, head_loan, head_len, start] =
        names.locals(["input", "rest", "source", "line", "date", "clock", "ids",
            "request_id", "exchange", "lifecycle", "session", "id", "head_loan",
            "head_len", "start"]);
    let item = &context.plan.entries[plan.operations[index]];
    let source_release = if fresh { TokenStream::new() } else { quote!(drop(#source);) };
    let line_value = if fresh { quote!(#line) } else {
        quote!(::core::borrow::Borrow::<#h1::wire::head::Source>::borrow(&#source).request())
    };
    let guard_input = if fresh { quote!(#input) } else {
        quote!(#h1::Input::Buffered(
            ::core::borrow::Borrow::<#h1::wire::head::Source>::borrow(&#source).view(),
        ))
    };
    let advance = if fresh { quote!(#rest.advance(#head_len.get() as usize)) }
        else { quote!(#rest.advance(0)) };
    let guard = guard(
        paths, context, plan, index, transaction,
        line_value.clone(), guard_input, advance, source_release.clone(),
    );
    let unavailable = head_failed(
        paths, names,
        quote!(#h1::wire::parsing::Rejection::Close(
            #http::h1::codec::canned::SERVICE_UNAVAILABLE,
        )),
        source_release,
    );
    let request_id = matches!(item.mode, crate::app::serve::Mode::Fiber { .. })
        .then(|| quote! {
            let #request_id = match #ids.try_next() {
                Ok(#request_id) => #request_id,
                Err(#fiber::dope::core::driver::schedule::sequence::Exhausted) => {
                    #unavailable
                }
            };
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
            quote!(*::core::borrow::Borrow::<#http::h1::head::line::Parts>::borrow(&#source)),
            quote!(#storage::loan(&#source)),
            quote!(0usize),
            TokenStream::new(),
        )
    };
    let admission_input = if item.entry.upgrade {
        quote!(&#line_value)
    } else { quote!(()) };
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
        paths, names, request_type, admission, metadata, admission_input, failed, complete,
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
    let [input, rest, request, line, source, header, method, target, selected, error] =
        names.locals(["input", "rest", "request", "line", "source", "header",
            "method", "target", "selected", "error"]);
    let failed = head_failed(paths, names, quote!(#error), TokenStream::new());
    let pause = super::super::route::pause(paths, names);
    let start = super::super::route::line_start(
        paths, names, failed.clone(), quote! {
            *#request = #state::Line { source: #source };
            #pause
        },
    );
    let parse = if fresh {
        quote! {
            let #input = &mut *#rest;
            let #line = match #http::h1::head::line::Request::parse_with(
                #input.as_slice(), #methods,
            ) {
                Ok(Some(#line)) => #line,
                Ok(None) => { #start }
                Err(_) => {
                    let #error = #h1::wire::parsing::Rejection::Close(
                        #http::h1::codec::canned::BAD_REQUEST,
                    );
                    #failed
                }
            };
        }
    } else { quote!(let #line = #source.request();) };
    let cold_error = super::super::route::cold_rejection(paths, names);
    let cold_failed = head_failed(paths, names, cold_error, TokenStream::new());
    let not_found = head_failed(
        paths, names,
        quote!(#h1::wire::parsing::Rejection::Close(
            #http::h1::codec::canned::NOT_FOUND,
        )),
        TokenStream::new(),
    );
    let finish = super::super::route::cold_finish(
        paths, names, cold_failed.clone(), not_found,
    );
    let fields = super::super::route::take_fields(names, header_type);
    let read = super::super::route::cold_fields(
        names, fresh,
        quote! {
            *#request = #state::Unrouted { header: #header };
            #pause
        },
        quote! { drop(#header); #cold_failed },
        quote! { #fields #finish },
    );
    let release_line = if fresh { TokenStream::new() } else { quote!(drop(#source);) };
    let cold = super::super::route::cold_start(
        paths, names, header_type, quote!(#line), release_line, cold_failed, read,
    );
    quote! {
        #parse
        if let Some(#method) = #line.matched()
            && let Some(#target) = #line.path()
            && let Some(#selected) = <#selector>::select(#method, #target, None)
        {
            match #selected {
                #arms
            }
        }
        #cold
    }
}

fn body_frame(
    paths: &Paths,
    names: &Generics,
    request_type: &TokenStream,
    route: &syn::TypePath,
    fragments_type: TokenStream,
    fragments: TokenStream,
    early_discard: bool,
) -> TokenStream {
    let h1 = &paths.h1;
    let [input, rest, framed, body, start, framing, payload, frame, error] =
        names.locals(["input", "rest", "framed", "body", "start", "framing", "payload",
            "frame", "error"]);
    let head = names.lifetime("head");
    quote! {
        let #input = *#rest;
        let #framed = match #framing.read::<#request_type, #fragments_type, #early_discard>(
            #payload, #input, #body, #start, <#route>::MAX_BODY, #fragments,
        ) {
            Ok(#frame) => #frame,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(#error),
        };
    }
}

pub(super) fn nonfiber_fresh(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    request_type: TokenStream,
    state: &syn::Ident,
    variant: &syn::Ident,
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
    let fiber = &paths.fiber;
    let entry = &context.plan.entries[plan.operations[index]];
    let route = &entry.entry.route;
    let policy = quote!(<#request_type as #core::route::Schema>::Body);
    let decoder_type = quote!(<#policy as #core::body::Policy>::Decoder);
    let read = quote!(<#decoder_type as #core::body::Fragments>::READ);
    let mode = names.ident("__M");
    let identity = names.ident("__ID");
    let connection_id = quote!(
        #fiber::dope::manifold::network::listener::conn::Id<'d, #identity>
    );
    let evidence = quote!(
        <#mode as #core::life::Mode<#connection_id, u64>>::Body<'_>
    );
    let [request, owner, projected, head_loan, head_len, layout, params,
        raw, decoder, parts, stored, proof, amount, view, rest, used,
        length, content_length, framing, payload, lifecycle, exchange,
        error, deferred_action, capture, expectation, response, rejection,
        reason, input, start, consumed, discarded, origin, framed, frame,
        received, len, source, track, admitted_body, ranges, value] = names.locals([
        "request", "owner", "projected", "head_loan", "head_len", "layout",
        "params", "raw", "decoder", "parts", "stored", "proof", "amount",
        "view", "rest", "used", "length", "content_length", "framing",
        "payload", "lifecycle", "exchange", "error", "deferred_action",
        "capture", "expectation", "response", "rejection", "reason",
        "input", "start", "consumed", "discarded", "origin", "framed",
        "frame", "received", "len", "body_source", "track", "admitted_body",
        "ranges", "value",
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
    let partial = quote! {
        let #owner = match
            <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::retain(
                #head_loan, #head_len,
            )
        {
            Ok(#owner) => #owner,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(#error),
        };
        let #projected = match unsafe {
            <#storage as #h1::wire::head::Storage<#request_type, #line_type>>::owned(
                #owner, #layout, #params, #raw,
            )
        } {
            Ok(#projected) => #projected,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(#error),
        };
        let #parts = #payload.take();
        if !#read {
            #core::body::credit::Evidence::reserved(
                &mut #proof,
                <#evidence as #core::body::credit::Evidence>::credit(
                    #parts.len(), #parts.count(),
                ),
            );
        }
        let #stored = <#policy as #core::body::Policy>::store(#decoder, #parts);
        drop(#proof);
        if let Err(#error) = #rest.advance(#used) {
            if #read {
                drop(#projected);
                drop(#stored);
            } else {
                let #amount = {
                    let #view = <#policy as #core::body::Policy>::state_body(&#stored);
                    <#evidence as #core::body::credit::Evidence>::credit(
                        #view.len(), #view.count(),
                    )
                };
                drop(#stored);
                #core::body::credit::Evidence::released(
                    &mut #core::life::Mode::body(#lifecycle, #exchange),
                    #amount, #core::body::credit::Disposition::Discarded,
                );
                drop(#projected);
            }
            #exchange.retire(#lifecycle, #core::life::Outcome::Cancelled);
            #framing.finish(#payload);
            let #error = #h1::wire::Failure::Input(#error);
            #core::life::Mode::diagnostic(#lifecycle, &#error);
            *#deferred_action = Some(#error.body());
            *#capture = ::core::default::Default::default();
            return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
        }
        let #content_length = match #length {
            #core::body::admit::Length::Known(#len) => Some(#len),
            #core::body::admit::Length::Unknown => None,
        };
        *#request = #state::#variant {
            head: #projected,
            response: #response,
            content_length: #content_length,
            body: #stored,
            exchange: #exchange,
        };
        if #expectation.is_continue() {
            #continue100
        }
        *#capture = ::core::default::Default::default();
        return ::core::ops::ControlFlow::Break(#h1::session::drive::Finish::Idle(#native));
    };
    let [invoke_slice, invoke_ranges, invoke_owned] = invokes.map(|invoke| quote! {
        let #track = match #core::body::admit::Plan::new(
            <#request_type as #core::route::Schema>::BODY_RETENTION,
            <#route>::MAX_BODY,
            #length,
        ).try_admit(<#route>::MAX_BODY, #len) {
            Ok(#track) => #track,
            Err(#error) => break #head #h1::wire::parsing::Rejection::Failed(
                #h1::wire::Failure::Admission(#error),
            ),
        };
        let #admitted_body = match #core::body::Body::try_new(#track, #source) {
            Ok(#admitted_body) => #admitted_body,
            Err(#error) => {
                let (#source, #error) = #error.into_parts();
                drop(#source);
                break #head #h1::wire::parsing::Rejection::Failed(
                    #h1::wire::Failure::Admission(#error),
                );
            }
        };
        #invoke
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
        let grammar = body_frame(
            paths, names, &request_type, route, decoder_type.clone(),
            quote!(&mut #decoder), early_discard,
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
        } else { quote!(0) };
        quote! {
            let mut #decoder: #decoder_type = ::core::default::Default::default();
            #grammar
            let #frame = match #framed {
                ::core::ops::ControlFlow::Continue(#frame) => #frame,
                ::core::ops::ControlFlow::Break((#used, #length)) => {
                    #partial
                }
            };
            drop(#proof);
            let (#consumed, #received) = #frame;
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
                    let #source = #value.take();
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
    if !fresh || !matches!(item.mode, crate::app::serve::Mode::Sync)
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
    let [native, input, consumed, response, remaining, minimum, rest, checkpoint,
        clock, declared_head] = names.locals([
            "native", "input", "consumed", "response", "remaining", "minimum",
            "rest", "checkpoint", "clock", "declared_head",
        ]);
    quote! {
        if <#route as #core::manifold::Route<#application>>::DECLARATION.is_some()
            && <#mode as #h1::server::deadline::Mode<'d, #identity>>::REPEAT.is_some()
        {
            // SAFETY: this branch follows the first declared write and completion
            // of the same admitted fresh prefix; input and output remain disjoint.
            unsafe {
                #h1::wire::output::sink::raw::repeat::<#route, _>(
                    #clock, #response, &#declared_head, &#input, #consumed,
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
    let state = &plan.state.name;
    let variant = super::super::plan::State::body(index);
    let query = admit_query(paths, context, plan, index, request_type, line_type, fresh);
    let continued = continue100(paths, names);
    if let crate::app::serve::Mode::Fiber { task, fiber } = &item.mode {
        return fiber_body(
            paths, context, plan, index,
            crate::app::serve::Task::new(item, task), fiber,
            state, &variant,
            projection.clone(), line_type.clone(), fresh, query, continued,
        );
    }
    let policy = quote!(<#request_type as #core::route::Schema>::Body);
    let [decoder, admitted_body, projected, origin, rest, consumed, discarded,
        response, application_state, gzip, date, source, input, line, layout,
        admitted, raw] = names.locals([
        "decoder", "admitted_body", "projected", "origin", "rest", "consumed",
        "discarded", "response", "application_state", "gzip", "date", "source",
        "input", "line", "layout", "admitted", "raw",
    ]);
    let release_head = if fresh { TokenStream::new() } else { quote!(drop(#source);) };
    let source_types = [
        quote!(&[u8]),
        quote!(#http::o3::buffer::hold::ranges::Set<'_, '_, [u8]>),
        quote!(#http::o3::buffer::segments::Shape<
            #http::o3::buffer::resident::Shared<'d>
        >),
    ];
    let invoke = |source_type: TokenStream, empty: bool| {
        let normalize = if empty { TokenStream::new() } else {
            quote!(<#policy as #core::body::Policy>::complete(#decoder, #admitted_body))
        };
        let empty_at = empty.then(|| quote!(#origin));
        match &item.mode {
            crate::app::serve::Mode::Sync | crate::app::serve::Mode::Stream { .. } => {
                let task = match &item.mode {
                    crate::app::serve::Mode::Stream { task } =>
                        Some(crate::app::serve::Task::new(item, task)),
                    _ => None,
                };
                nonfiber_body(
                    paths, context, plan, index, task, source_type,
                    normalize, empty_at,
                    if empty { TokenStream::new() } else { quote!(drop(#admitted_body);) },
                    true, quote!(#projected),
                    quote!(#application_state), quote!(#gzip), quote!(&#date),
                    quote!(#rest.advance(#consumed)),
                    if empty { quote!(0) } else { quote!(#discarded) },
                    quote!(#response.connection()), release_head.clone(),
                    repeat(paths, context, plan, index, fresh),
                )
            }
            crate::app::serve::Mode::Duplex { family } => {
                let environment = names.lifetime("env");
                let upgrade = item.entry.upgrade;
                let wire = if fresh { quote!(#input.as_slice()) }
                    else { quote!(#source.as_ref()) };
                let target = if fresh { quote!(#line.target()) }
                    else { quote!(#source.request().target()) };
                let view = quote!(#projected);
                duplex_body(
                    paths, context, plan, index, quote!(#environment),
                    source_type, normalize, empty_at, true, view,
                    quote!(#application_state), plan.duplex.wrap(*family, false, quote!(#raw)),
                    upgrade, wire.clone(), target, quote!(#layout.authority_in(#wire)),
                    quote!(#admitted), quote!(#rest.advance(#consumed)),
                    release_head.clone(),
                )
            }
            crate::app::serve::Mode::Fiber { .. } => TokenStream::new(),
        }
    };
    let invokes = source_types.map(|source| invoke(source, false));
    let empty_invoke = invoke(quote!(&[u8]), true);
    nonfiber_fresh(
        paths, context, plan, index, request_type.clone(), state, &variant,
        projection.clone(), line_type.clone(), query, continued, invokes, empty_invoke,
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
    let [request, params, captures, source, error, head,
        decoder, admitted_body, application_state, gzip, date, rest, used,
        response, raw] = names.locals([
        "request", "params", "captures", "source", "error", "head",
        "decoder", "admitted_body", "application_state", "gzip", "date",
        "rest", "used", "response", "raw",
    ]);
    let mut fresh_arms = TokenStream::new();
    let mut owned_arms = TokenStream::new();
    for (index, selected) in context.plan.entries.iter().enumerate() {
        let operation = plan.operations[index];
        let item = &context.plan.entries[operation];
        let variant = &selected.prepared;
        let head_variant = super::super::plan::State::head(operation);
        let request_type = item.entry.schema(paths, application, &environment);
        let line_type = super::super::route::line_type(
            paths, &request_type, item.entry.upgrade || !item.entry.guards.is_empty(),
        );
        let projection = super::super::route::projection(
            paths, &request_type, item.entry.upgrade,
        );
        let storage = super::super::route::storage(
            paths, &request_type, &line_type, &projection,
        );
        let admission = if item.entry.upgrade {
            quote!(#h1::wire::head::Upgrade)
        } else { quote!(()) };
        let route = &item.entry.route;
        let negotiate = if matches!(item.mode, crate::app::serve::Mode::Sync) {
            quote!(matches!(<#route as #h1::route::PolicyOf>::POLICY.mode,
                #h1::route::Mode::Gzip | #h1::route::Mode::RequiredGzip))
        } else { quote!(false) };
        let params_value = if context.plan.spec.route_plan.has_params(index) {
            quote!(<<#request_type as #core::route::Schema>::RawParams
                as #core::route::Params>::from_match(#captures))
        } else { quote!(()) };
        let rejection = super::super::route::rejection(paths, names, item.entry.upgrade);
        let failed = head_failed(paths, names, rejection.clone(), TokenStream::new());
        let fresh_body = head_body(
            paths, context, plan, operation, &request_type, &projection, &line_type,
            true,
        );
        let fresh_complete = head_complete(
            paths, context, plan, operation, &request_type, &storage, &admission,
            transaction, true, failed.clone(), fresh_body,
        );
        let initialize = super::super::route::initialize(names, header);
        let pause = super::super::route::pause(paths, names);
        let fresh_read = super::super::route::fresh(
            paths, names, &request_type, &storage, &admission, &negotiate,
            quote! {
                *#request = #state::#head_variant { header: #initialize };
                #pause
            },
            failed.clone(), fresh_complete,
        );
        fresh_arms.extend(quote! {
            #choice::#variant { captures: #captures, .. } => {
                let #params = #params_value;
                #fresh_read
            },
        });
        let owned_failed = head_failed(paths, names, rejection, quote!(drop(#source);));
        let owned_body = head_body(
            paths, context, plan, operation, &request_type, &projection, &line_type,
            false,
        );
        let owned_complete = head_complete(
            paths, context, plan, operation, &request_type, &storage, &admission,
            transaction, false, owned_failed, owned_body,
        );
        let enter = super::super::route::enter_head(
            paths, names, &plan.state, operation, &request_type, &storage, &admission,
            &negotiate, failed.clone(), owned_complete,
        );
        let after_line = super::super::route::after_line(
            names, &storage, &admission, failed, enter,
        );
        owned_arms.extend(quote! {
            #choice::#variant { captures: #captures, .. } => {
                let #params = #params_value;
                #after_line
            },
        });
    }
    let fresh = select_head(
        paths, context, plan, selection, methods, true, fresh_arms,
    );
    let owned = select_head(
        paths, context, plan, selection, methods, false, owned_arms,
    );
    let line_failed = head_failed(paths, names, quote!(#error), TokenStream::new());
    let mut stored_heads = super::super::route::line_arm(
        paths, names, &plan.state, methods, line_failed.clone(), owned.clone(),
    );
    if plan.cleartext.is_some() {
        stored_heads.extend(super::super::route::prefix_arm(
            paths, names, &plan.state, methods, line_failed, owned,
        ));
    }
    let cold_failed = head_failed(
        paths, names, super::super::route::cold_rejection(paths, names), TokenStream::new(),
    );
    let not_found = head_failed(
        paths, names,
        quote!(#h1::wire::parsing::Rejection::Close(#http::h1::codec::canned::NOT_FOUND)),
        TokenStream::new(),
    );
    let cold_complete = super::super::route::cold_finish(
        paths, names, cold_failed.clone(), not_found,
    );
    stored_heads.extend(super::super::route::cold_arm(
        paths, names, &plan.state, cold_failed, cold_complete,
    ));
    let mut receivers = TokenStream::new();
    for (index, item) in plan.heads() {
        let request_type = item.entry.schema(paths, application, &environment);
        let line_type = super::super::route::line_type(
            paths, &request_type, item.entry.upgrade || !item.entry.guards.is_empty(),
        );
        let projection = super::super::route::projection(
            paths, &request_type, item.entry.upgrade,
        );
        let storage = super::super::route::storage(
            paths, &request_type, &line_type, &projection,
        );
        let admission = if item.entry.upgrade {
            quote!(#h1::wire::head::Upgrade)
        } else { quote!(()) };
        let route = &item.entry.route;
        let negotiate = if matches!(item.mode, crate::app::serve::Mode::Sync) {
            quote!(matches!(<#route as #h1::route::PolicyOf>::POLICY.mode,
                #h1::route::Mode::Gzip | #h1::route::Mode::RequiredGzip))
        } else { quote!(false) };
        let rejection = super::super::route::rejection(paths, names, item.entry.upgrade);
        let fields_failed = head_failed(paths, names, rejection.clone(), TokenStream::new());
        let finish_failed = head_failed(paths, names, rejection, quote!(drop(#source);));
        let body = head_body(
            paths, context, plan, index, &request_type, &projection, &line_type,
            false,
        );
        let complete = head_complete(
            paths, context, plan, index, &request_type, &storage, &admission,
            transaction, false, finish_failed, body,
        );
        stored_heads.extend(super::super::route::head_arm(
            paths, names, &plan.state, index, &request_type, &storage, &admission,
            &negotiate, fields_failed, complete,
        ));
        if item.entry.upgrade || item.empty_body() { continue; }
        let variant = super::super::plan::State::body(index);
        if let crate::app::serve::Mode::Fiber { task, fiber } = &item.mode {
            receivers.extend(fiber_resume(
                paths, context, plan, index,
                crate::app::serve::Task::new(item, task), fiber,
                state, &variant,
            ));
            continue;
        }
        let policy = quote!(<#request_type as #core::route::Schema>::Body);
        let source_type = quote!(<#policy as #core::body::Policy>::Stored<'d>);
        let normalize = quote!(
            <#policy as #core::body::Policy>::complete(#decoder, #admitted_body)
        );
        let projection = quote!(<#projection
            as #core::request::raw::Projection<#request_type>>::borrow::<
                #http::o3::buffer::storage::Shared
            >(&*#head));
        let finish = match &item.mode {
            crate::app::serve::Mode::Duplex { family } => duplex_body(
                paths, context, plan, index, quote!(#environment),
                source_type, normalize, None, false, projection,
                quote!(#application_state), plan.duplex.wrap(*family, false, quote!(#raw)),
                false, TokenStream::new(), TokenStream::new(), TokenStream::new(),
                TokenStream::new(), quote!(#rest.advance(#used)), quote!(drop(#head);),
            ),
            crate::app::serve::Mode::Sync | crate::app::serve::Mode::Stream { .. } => {
                let task = match &item.mode {
                    crate::app::serve::Mode::Stream { task } =>
                        Some(crate::app::serve::Task::new(item, task)),
                    _ => None,
                };
                nonfiber_body(
                    paths, context, plan, index, task, source_type, normalize, None,
                    quote!(drop(#admitted_body); drop(#decoder);),
                    false, projection, quote!(#application_state),
                    quote!(#gzip), quote!(&#date), quote!(#rest.advance(#used)),
                    quote!(0), quote!(#response.connection()), quote!(drop(#head);),
                    TokenStream::new(),
                )
            }
            crate::app::serve::Mode::Fiber { .. } => TokenStream::new(),
        };
        receivers.extend(nonfiber_resume(
            paths, names, state, &variant, &plan.state.tag,
            request_type, route, finish,
        ));
    }
    dispatch(context, plan, fresh, stored_heads, receivers)
}
