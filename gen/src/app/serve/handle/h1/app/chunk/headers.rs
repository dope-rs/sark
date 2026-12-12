use crate::{
    app::{
        route::Method,
        serve::{
            Mode, RouteSpec,
            flat::{self, Flat},
            handle::{
                Context,
                h1::route,
                head,
            },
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
    origin: &syn::Ident,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let core = &paths.core;
    let reject = quote! {
        let (input, source) = origin.into_parts();
        return unsafe {
            turn.reject(state, input, lifecycle, source, error, native)
        };
    };
    let upgrade = item.entry.mode.is_upgrade().then(|| quote! {
        let line = ::core::borrow::Borrow::<#http::h1::head::line::Request<#origin::Wire>>
            ::borrow(head).request();
        let accept = match admission.finish(
            line.method(), line.target(), line.version(), framing.body(),
            connection, b"",
        ) {
            Ok(accept) => accept,
            Err(cause) => {
                let error = #http::h1::head::Error::<::core::convert::Infallible, _>::Admission(cause);
                #reject
            }
        };
        let protocol = (accept, admission.origin(), admission.cookie());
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
                    let (input, source) = origin.into_parts();
                    let exchange = #open;
                    return unsafe {
                        #h1::session::raw::RequestScope::new(state, turn, lifecycle).reject(input, exchange, source, #http::h1::codec::canned::SERVICE_UNAVAILABLE.into(), native)
                    };
                }
            };
        }
    });
    let response = item.entry.method.response(paths);
    let guard = guarded.then(|| quote! {
        let native = 'guard: {
            let ::core::ops::ControlFlow::Break(reply) =
                #h1::session::Check::<'d, #selected::State, #selected::Guard, #selected::Method>
                    ::check(head, &#method, application)
            else {
                break 'guard native;
            };
            let mut native = native;
            let stamp = <#http::field::date::Stamp as #http::field::date::Value>::load(turn.clock);
            let written = <<#selected::Guard as #core::route::guard::Guard<#selected::State>>::Reply<
                '_, 'd, ()> as #http::payload::response::dispatch::Emit<'_, 'd>>::consume(
                reply, #h1::wire::output::Encoder::<_, _, _, _, _, false> {
                    native: #h1::session::Admitted::new(native.get_mut()),
                    date: #h1::wire::output::Headers::<#http::payload::response::dispatch::route::Mounted<(), { #response as u8 }>>::new(
                        &stamp, response.persist(#h1::wire::head::Connection::Close),
                    ),
                    gzip: ::core::option::Option::<&mut ()>::None,
                    id: None,
                    capture: &mut turn.writer.capture,
                    stream: (),
                },
            );
            let written = unsafe { written.retain() };
            let (native, done) = native.take();
            return done.finish(unsafe { origin.finish_guard(state, turn, lifecycle, start, native, written) });
        };
    });
    let start = guarded.then(|| quote!(let start = end.wire_len().get() as usize;));
    quote! {
        let head = origin.head();
        let parts = ::core::borrow::Borrow::<#http::h1::head::line::Parts>::borrow(head);
        let #http::h1::head::request::Admitted { framing, layout, connection, coding } = accepted;
        #upgrade
        let response = #h1::wire::response::Context::admitted(
            parts.version(), connection, coding,
        );
        #next_id
        #start
        #guard
        let exchange = #open;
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
            let case = flat::case(&direct.name, &task.phase("Task"));
            let (_, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
            (
                true,
                quote!((&mut #pool, #case)),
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
    request: &TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let names = &context.plan.spec.state_generics;
    let root = names.ident("__request_state");
    let route = &item.entry.route;
    let [line, turn, life, native, params] =
        names.idents(["line", "turn", "lifecycle", "native", "params"]);
    let fields = names.ident("__query_fields");
    let upgrade = item.entry.mode.is_upgrade();
    let accept = if upgrade {
        quote!(#h1::sark_ws::upgrade::request::Admission)
    } else {
        quote!(())
    };
    let negot = if matches!(item.mode, Mode::Sync) {
        quote!({
            matches!(<#route as #http::payload::response::dispatch::route::PolicyOf>::POLICY.mode,
                #http::payload::response::dispatch::route::Mode::Gzip | #http::payload::response::dispatch::route::Mode::RequiredGzip)
        })
    } else {
        quote!(false)
    };
    let raw = quote!(#h1::session::raw);
    let [identity, wire, mode] = names.idents(["__ID", "__W", "__M"]);
    let env = names.lifetime("env");
    let selected = quote!(<Self as #raw::Head<#env, 'd, #identity, #wire, #mode, #index>>);
    quote! {
        return unsafe {
            match #raw::Scanned::<#request, #accept>::scan::<#negot>(
                &#line, #params, #fields,
                <#selected::Output as #http::payload::response::dispatch::route::PolicyOf>::METHOD,
            ) {
                Ok(Some(scanned)) => #selected::finish_head(
                    self, #line, scanned, #root, #turn, #life, #native,
                ),
                Ok(None) => #native.retain(#turn, &*#root, #line.into_source(), #life),
                Err(error) => #turn.reject(#root, #line.into_source(), #life, (), error, #native),
            }
        };
    }
}

pub(super) fn select_head(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    select: &head::Names,
    [arms, exact]: [TokenStream; 2],
    methods: &TokenStream,
) -> [TokenStream; 2] {
    let names = &context.plan.spec.state_generics;
    let root = names.ident("__request_state");
    let selector = &select.head_plan;
    let path = format_ident!("{}HeadPath", context.plan.spec.name);
    let capture = names.ident("__line_capture");
    let cold = route::cold_type(paths);
    let [turn, life, native, input, line, view, method, target, selected] = names.idents([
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
    let http = &paths.http;
    let close = quote!(#h1::wire::parsing::Rejection::Close);
    let fast = names.idents(["__line_bytes", "__line_method", "__line_target"]);
    let [bytes, key, target_l] = &fast;
    let tokens = Method::lines(proc_macro2::Span::call_site())
        .into_iter()
        .map(|(method, token)| {
            let method = method.key_token(paths);
            quote! {
                if let ::core::option::Option::Some(#target_l) = #bytes.strip_prefix(#token) {
                    break '__sark_method (#method, #target_l);
                }
            }
        });
    let fast = quote! {
        '__sark_fast: {
            let #bytes: &[::core::primitive::u8] = #input.as_ref();
            let (#key, #target_l) = '__sark_method: {
                #( #tokens )*
                break '__sark_fast;
            };
            let ::core::option::Option::Some(#selected) =
                <#selector>::select::<true, true>(#key, #target_l, None)
            else {
                break '__sark_fast;
            };
            match &#selected { #exact _ => {} }
        }
    };
    let general = quote! {
        let mut #capture: #selector = ::core::default::Default::default();
        let large = #input.as_ref().len() > #http::h1::head::MAX_BYTES;
        let #line = match #http::h1::head::line::Request::try_route(
            &mut *#input, #methods, ::core::option::Option::Some(&mut #capture),
        ) {
            Ok(Some(#line)) => #line,
            Ok(None) if large => {
                let reason = #close(#http::h1::codec::canned::PAYLOAD_TOO_LARGE);
                return unsafe { #turn.reject(#root, #input, #life, (), reason, #native) };
            }
            Ok(None) => return #native.retain(#turn, unsafe { &*#root }, #input, #life),
            Err(_) => {
                let reason = #close(#http::h1::codec::canned::BAD_REQUEST);
                return unsafe { #turn.reject(#root, #input, #life, (), reason, #native) };
            }
        };
        if ::core::matches!(#capture.selected.target, #path::Waiting(_)) {
            let #view = #line.request();
            if let Some(#method) = #view.matched()
                && let Some(#target) = #view.path()
                && let Some(#selected) = <#selector>::select::<true, false>(#method, #target, None)
            {
                #capture.choose::<true, false, ()>(#selected, None, None);
            }
        }
        match &#capture.selected.target { #arms _ => {} }
        let reason = #cold::rejection(&#line.request());
        let #input = #line.into_source();
        match reason {
            Some(reason) => unsafe { #turn.reject(#root, #input, #life, (), reason, #native) },
            None => #native.retain(#turn, unsafe { &*#root }, #input, #life),
        }
    };
    [fast, general]
}
