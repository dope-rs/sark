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
    origin: &syn::Ident,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let core = &paths.core;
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
                let (input, source) = parsed.into_origin().into_parts();
                return turn.reject(input, lifecycle, source, error, native);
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
                    let (input, source) = parsed.into_origin().into_parts();
                    let exchange = #open;
                    return #h1::session::serve::RequestScope::new(turn, lifecycle).reject(
                        input, exchange, source,
                        #h1::wire::parsing::Reason::capacity(#http::h1::codec::canned::SERVICE_UNAVAILABLE).into(),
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
                #h1::session::Check::<'d, #selected::State, #selected::Guard, #selected::Method>
                    ::check(head, &#method, application)
            else {
                break 'guard native;
            };
            let (native, done) = native.take();
            let stamp = <#http::field::date::Stamp as #http::field::date::Value>::load(turn.clock);
            let written = <<#selected::Guard as #core::route::guard::Guard<#selected::State>>::Reply<
                '_, 'd, ()> as #http::payload::response::dispatch::Emit<'_, 'd>>::consume(
                reply, #h1::wire::output::Encoder::<_, _, _, _, _, false> {
                    native: #h1::session::Admitted::new(native),
                    date: #h1::wire::output::Headers::<#http::payload::response::dispatch::route::Mounted<(), { #response as u8 }>>::new(
                        &stamp, response.persist(#h1::wire::head::Connection::Close),
                    ),
                    gzip: ::core::option::Option::<&mut ()>::None,
                    id: None,
                    capture: &mut turn.writer.capture,
                    stream: (),
                },
            );
            let start = parsed.end().wire_len().get() as usize;
            return done.finish(parsed.into_origin().finish_guard::<_, _, _, Self::Request>(
                turn, lifecycle, start, written,
            ));
        };
    });
    let id = if next_id.is_some() {
        quote!(request_id)
    } else {
        quote!(())
    };
    quote! {
        let head = parsed.origin().head();
        let parts = ::core::borrow::Borrow::<#http::h1::head::line::Parts>::borrow(head);
        #upgrade
        let response = #h1::wire::response::Context::admitted(
            parts.version(), connection, coding,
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
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let names = &context.plan.spec.state_generics;
    let root = names.ident("__request_state");
    let route = &item.entry.route;
    let [line, turn, life, native, params] =
        names.idents(["line", "turn", "lifecycle", "native", "params"]);
    let fields = names.ident("__query_fields");
    let negot = if matches!(item.mode, Mode::Sync) {
        quote!({
            <#route as #http::payload::response::dispatch::route::PolicyOf>::POLICY.allows_gzip()
        })
    } else {
        quote!(false)
    };
    let serve = quote!(#h1::session::serve);
    let [identity, wire, mode] = names.idents(["__ID", "__W", "__M"]);
    let env = names.lifetime("env");
    let selected = quote!(<Self as #serve::Head<#env, 'd, #identity, #wire, #mode, #index>>);
    quote! {
        return match #serve::Scanned::<
            #selected::Schema, #selected::Admission, #selected::Storage, _,
        >::scan::<#negot>(
            #line, #params, #fields,
            <#selected::Output as #http::payload::response::dispatch::route::PolicyOf>::METHOD,
        ) {
            Ok(::core::ops::ControlFlow::Continue(scanned)) => {
                #selected::finish_head(self, scanned, #root, #turn, #life, #native)
            }
            Ok(::core::ops::ControlFlow::Break(input)) => #native.retain(#turn, input, #life),
            Err(rejected) => {
                let (input, error) = rejected.into_parts();
                #turn.reject(input, #life, (), error, #native)
            },
        };
    }
}

pub(super) fn select_head(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    select: &head::Names,
    arms: TokenStream,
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
    let http = &paths.http;
    let close = quote!(#h1::wire::parsing::Reason::protocol);
    quote! {
        let mut #capture: #selector = ::core::default::Default::default();
        let large = #input.as_ref().len() > #http::h1::head::MAX_BYTES;
        let #line = match #http::h1::head::line::Request::try_route(
            &mut *#input, #methods, ::core::option::Option::Some(&mut #capture),
        ) {
            Ok(Some(#line)) => #line,
            Ok(None) if large => {
                let reason = #close(#http::h1::codec::canned::PAYLOAD_TOO_LARGE);
                return #turn.reject(#input, #life, (), reason, #native);
            }
            Ok(None) => return #native.retain(#turn, #input, #life),
            Err(_) => {
                let reason = #close(#http::h1::codec::canned::BAD_REQUEST);
                return #turn.reject(#input, #life, (), reason, #native);
            }
        };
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
        match reason {
            Some(reason) => #turn.reject(#input, #life, (), reason, #native),
            None => #native.retain(#turn, #input, #life),
        }
    }
}
