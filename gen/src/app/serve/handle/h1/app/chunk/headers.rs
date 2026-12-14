use crate::{
    app::{
        route::Method,
        serve::{
            Mode, RouteSpec,
            flat::{self, Flat},
            handle::{Context, h1::route, head},
            task::Task,
        },
    },
    macros::tokens,
    runtime::paths::Paths,
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

pub(super) fn admission(
    paths: &Paths,
    item: &RouteSpec<'_, Mode<'_>>,
    selected: &TokenStream,
    guard_ty: &TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let core = &paths.core;
    let upgrade = item.entry.mode.is_upgrade().then(|| {
        let method = item.entry.method.key_token(paths);
        quote! {
            let line = head.request();
            let accept = match admission.finish(
                const { #method.as_str().as_bytes() }, line.target(), line.version(),
                framing.body(), connection, b"",
            ) {
                Ok(accept) => accept,
                Err(cause) => {
                    let error = #core::http::h1::head::Error::<::core::convert::Infallible, _>::Admission(cause);
                    return turn.reject(parsed.into_origin().into_source(), lifecycle, (), error, native);
                }
            };
            let protocol = (accept, admission.origin(), admission.cookie());
        }
    });
    let guarded = !item.entry.guards.is_empty();
    let method = item.entry.method.http_token(paths);
    let open = quote!(#core::life::sequence::Mode::open(lifecycle, &mut turn.writer.output.session, turn.id));
    let ids = tokens::local("ids");
    let next_id = matches!(&item.mode, Mode::Fiber { .. }).then(|| {
        quote! {
            let request_id = match self.as_ref().project_ref().#ids.try_next() {
                Ok(value) => value,
                Err(_) => {
                    let input = parsed.into_origin().into_source();
                    let exchange = #open;
                    return #h1::session::serve::RequestScope::new(turn, lifecycle).reject(
                        input, exchange, (),
                        #h1::wire::parsing::Reason::capacity(#h1::http::codec::canned::SERVICE_UNAVAILABLE).into(),
                        native,
                    );
                }
            };
        }
    });
    let response = item.entry.method.response(paths);
    let guard = guarded.then(|| quote! {
        let native = 'guard: {
            let ::core::ops::ControlFlow::Break(reply) =
                #h1::session::Check::<'d, #selected::State, #guard_ty, &'static #core::http::method::Method>
                    ::check(head, &#method, application)
            else {
                break 'guard native;
            };
            let written = <<#guard_ty as #core::route::guard::Guard<#selected::State>>::Reply<
                '_, 'd, ()> as #core::http::payload::response::dispatch::Emit<'_, 'd>>::consume(
                reply, #h1::wire::output::Encoder::<_, _, _, _, _, false> {
                    native: native.admit(),
                    date: #h1::wire::output::Headers::<#core::http::payload::response::dispatch::route::Mounted<(), { #response as u8 }>>::new(
                        turn.stamp, response.persist(#h1::wire::head::Connection::Close),
                    ),
                    gzip: ::core::option::Option::<&mut ()>::None,
                    id: None,
                    capture: &mut turn.writer.capture,
                    stream: (),
                },
            );
            let start = parsed.end().wire_len().get() as usize;
            return #h1::session::output::Step::Break(#h1::session::serve::Seal::finish_guard::<_, _, _, Self::Request>(
                parsed.into_origin(), turn, lifecycle, start, written,
            ));
        };
    });
    let id = if next_id.is_some() {
        quote!(request_id)
    } else {
        quote!(())
    };
    quote! {
        let head = parsed.origin();
        #upgrade
        let response = #h1::wire::response::Context::admitted(
            head.version(), connection, coding,
        );
        #next_id
        #guard
        let exchange = #open;
        let scope = #h1::session::serve::RequestScope::new(turn, lifecycle);
        let message = #h1::session::serve::Message { response, exchange, id: #id };
    }
}

pub(super) fn response_storage(
    context: &Context<'_, '_, '_>,
    direct: &Flat,
    item: &RouteSpec<'_, Mode<'_>>,
    task: Option<Task<'_, '_>>,
) -> (bool, TokenStream, TokenStream, TokenStream, TokenStream) {
    let names = &context.plan.spec.state_generics;
    let [this, pool] = names.idents(["this", "tasks"]);
    let [f_gzip, f_tasks, f_quotas] = ["gzip", "tasks", "quotas"].map(tokens::local);
    match task {
        Some(task) if item.entry.method != Method::Head => {
            let fiber = &context.paths.fiber;
            let case = flat::case(&direct.name, &task.phase("Task"));
            let (_, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
            (
                true,
                quote!(#fiber::task::Slot((&mut #pool, #case))),
                quota,
                quote!(let mut #pool = #this.#f_tasks.as_mut().reborrow();),
                quote!(&mut ()),
            )
        }
        Some(_) => (
            true,
            quote!(()),
            quote!([]),
            TokenStream::new(),
            quote!(&mut ()),
        ),
        None => (
            false,
            quote!(()),
            quote!([]),
            TokenStream::new(),
            quote!(#this.#f_gzip),
        ),
    }
}

pub(super) fn head_entries(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    index: usize,
    item: &RouteSpec<'_, Mode<'_>>,
) -> TokenStream {
    let core = &paths.core;
    let route = &item.entry.route;
    let negot = if matches!(item.mode, Mode::Sync) {
        quote!({ <#route as #core::http::payload::response::dispatch::route::PolicyOf>::POLICY.allows_gzip() })
    } else {
        quote!(false)
    };
    let h1 = &paths.h1;
    let names = &context.plan.spec.state_generics;
    let root = names.ident("__request_state");
    let [line, turn, life, native, params] =
        names.idents(["line", "turn", "lifecycle", "native", "params"]);
    let fields = names.ident("__query_fields");
    let serve = quote!(#h1::session::serve);
    let [identity, wire, mode] = names.idents(["__ID", "__W", "__M"]);
    let env = &context.plan.env;
    let selected = quote!(<Self as #serve::Head<#env, 'd, #identity, #wire, #mode, #index>>);
    quote! {
        break '__sark_step #selected::run::<#negot>(
            self.as_mut(), #line, #params, #fields, #root, (#turn, #life), #native,
        );
    }
}

pub(super) fn complete(name: &syn::Ident, parse: TokenStream) -> TokenStream {
    quote! {
        let #name = #parse;
        let Ok(Some(#name)) = #name else { break '__sark_line #name.is_err() };
    }
}

pub(super) fn select_head(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    select: &head::Names,
    [arms, exact]: [TokenStream; 2],
    methods: &TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let selector = &select.head_plan;
    let path = format_ident!("{}HeadPath", context.plan.spec.name);
    let capture = names.ident("__line_capture");
    let cold = route::cold_type(paths);
    let [
        turn,
        life,
        native,
        input,
        line,
        view,
        method,
        target,
        selected,
    ] = names.idents([
        "turn",
        "lifecycle",
        "native",
        "input",
        "line",
        "line_view",
        "method",
        "target",
        "selected",
    ]);
    let h1 = &paths.h1;
    let core = &paths.core;
    let close = quote!(#h1::wire::parsing::Reason::protocol);
    let args = quote!(#methods, ::core::option::Option::Some(&mut #capture));
    let prefix = tokens::local("__prefix");
    let read = complete(
        &prefix,
        quote!(#core::http::h1::head::line::Prefix::parse(&mut *#input)),
    );
    let parse = complete(&line, quote!(#prefix.try_route(#args)));
    quote! {
        let invalid = '__sark_line: {
            #read
            #exact
            let mut #capture: #selector = ::core::default::Default::default();
            #parse
            if ::core::matches!(#capture.selected.target, #path::Waiting(_)) {
                let #view = #line.request();
                if let Some(#method) = #view.matched()
                    && let Some(#target) = #view.path()
                    && let Some(#selected) = <#selector>::select::<true>(#method, #target, None)
                {
                    #capture.choose::<true, false, ()>(#selected, None, None);
                }
            }
            match &#capture.selected.target { #arms _ => {} }
            let reason = #cold::rejection(&#line.request());
            let #input = #line.into_source();
            break '__sark_step match reason {
                Some(reason) => #turn.reject(#input, #life, (), reason, #native),
                None => #native.retain(#turn, #input, #life),
            };
        };
        let reason = if invalid {
            #close(#h1::http::codec::canned::BAD_REQUEST)
        } else if #input.as_ref().len() > #core::http::h1::head::MAX_BYTES {
            #close(#h1::http::codec::canned::PAYLOAD_TOO_LARGE)
        } else {
            break '__sark_step #native.retain(#turn, #input, #life);
        };
        #turn.reject(#input, #life, (), reason, #native)
    }
}
