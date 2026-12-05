use crate::{
    app::{
        route::Method,
        serve::{
            Mode, RouteSpec,
            flat::{self, Flat},
            handle::{
                Context,
                h1::{plan::H1Plan, route},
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
    fresh: &syn::Ident,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let core = &paths.core;
    let reject = quote! {
        let (input, source) = origin.into_parts();
        return ::core::ops::ControlFlow::Break(unsafe {
            turn.reject_head(state, input, lifecycle, id, source, error, native)
        });
    };
    let upgrade = item.entry.mode.is_upgrade().then(|| quote! {
        let line = ::core::borrow::Borrow::<#http::h1::head::line::Request<#origin::Wire>>
            ::borrow(head).request();
        let accept = match admission.finish(
            line.method(), line.target(), line.version(), framing.body(),
            canonical.routing.connection(), b"",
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
    let response = match item.entry.method {
        Method::Head => quote!(#http::payload::response::Method::Head),
        Method::Connect => quote!(#http::payload::response::Method::Connect),
        _ => quote!(#http::payload::response::Method::Other),
    };
    let stamp = if guarded {
        quote!(let stamp = clock.load(); let date = Some(stamp.as_bytes());)
    } else if matches!(&item.mode, Mode::Sync | Mode::Stream { .. }) {
        quote! {
            let stamp;
            let date = if #selected::WANT_DATE {
                stamp = clock.load();
                Some(stamp.as_bytes())
            } else {
                None
            };
        }
    } else {
        TokenStream::new()
    };
    let open = quote!(#core::life::sequence::Mode::open(lifecycle, &mut turn.writer.output.session, id));
    let ids = tokens::local("ids");
    let next_id = matches!(&item.mode, Mode::Fiber { .. }).then(|| quote! {
        let request_id = match self.as_ref().project_ref().#ids.try_next() {
            Ok(value) => value,
            Err(_) => {
                let (input, source) = origin.into_parts();
                let exchange = #open;
                return ::core::ops::ControlFlow::Break(unsafe {
                    turn.reject(state, input, lifecycle, id, exchange, source,
                        #http::h1::codec::canned::SERVICE_UNAVAILABLE.into(), native)
                });
            }
        };
    });
    let guard = guarded.then(|| quote! {
        'guard: {
            let written = match #h1::session::Check::<'d, #selected::State, #selected::Guard, #selected::Method>
                ::check(head, &#method, application)
            {
                ::core::ops::ControlFlow::Continue(()) => break 'guard,
                ::core::ops::ControlFlow::Break(reply) =>
                    <<#selected::Guard as #core::route::guard::Guard<#selected::State>>::Reply<
                        '_, 'd, ()> as #http::payload::response::dispatch::Emit<'_, 'd>>::consume(
                        reply, #h1::wire::output::Encoder::<_, _, _, _, false> {
                            native,
                            date: #h1::wire::output::Headers {
                                value: date,
                                policy: #h1::route::Policy::new(
                                    #h1::route::Mode::Plain,
                                    #http::h1::head::response::Date::Include,
                                    #http::h1::head::response::Server::Include,
                                ),
                                response: response.with_connection(#h1::wire::head::Connection::Close),
                            },
                            mode: #h1::wire::output::Mode::<()>::Plain,
                            id: None,
                            capture: &mut turn.writer.capture,
                            stream: (),
                        },
                    ),
            };
            return ::core::ops::ControlFlow::Break(unsafe {
                origin.finish_guard(state, turn, lifecycle, id, start, written)
            });
        }
    });
    quote! {
        let head = origin.head();
        let parts = ::core::borrow::Borrow::<#http::h1::head::line::Parts>::borrow(head);
        let (framing, layout) = match canonical.try_admit(parts, #response) {
            Ok(value) => value,
            Err(error) => { #reject }
        };
        #upgrade
        let connection = if canonical.routing.connection().can_persist(parts.version()) {
            #h1::wire::head::Connection::KeepAlive
        } else {
            #h1::wire::head::Connection::Close
        };
        let response = #h1::wire::response::Context::new(#response, parts.version())
            .with_connection(connection).with_coding(canonical.message.coding());
        #stamp
        #next_id
        let start = if #fresh { end.wire_len().get() as usize } else { 0 };
        #guard
        let exchange = #open;
    }
}

pub(super) fn body_call(
    paths: &Paths,
    item: &RouteSpec<'_, Mode<'_>>,
    method: TokenStream,
    fresh: &syn::Ident,
    generics: TokenStream,
    args: TokenStream,
    tags: TokenStream,
) -> TokenStream {
    let route = &item.entry.route;
    let limit = route::chunk_limit(paths, item);
    let call = |empty: bool, maximum: TokenStream| {
        quote! {
            unsafe { #method::<#fresh, #empty, #generics>(#args, #maximum, #limit, #tags, native) }
        }
    };
    let normal = call(item.is_bodyless(), quote!(<#route>::MAX_BODY));
    if !item.is_bodyless() {
        return normal;
    }
    let http = &paths.http;
    let chunks = call(false, quote!(0));
    quote! {
        if matches!(framing.body(), #http::h1::framing::RequestBody::Chunked) {
            #chunks
        } else {
            #normal
        }
    }
}

pub(super) fn response_storage(
    context: &Context<'_, '_, '_>,
    direct: &Flat,
    item: &RouteSpec<'_, Mode<'_>>,
    task: Option<Task<'_, '_>>,
) -> (bool, TokenStream, TokenStream, TokenStream, TokenStream) {
    let names = &context.plan.spec.state_generics;
    let [this, pool] = names.locals(["this", "tasks"]);
    let [f_gzip, f_tasks, f_quotas] = ["gzip", "tasks", "quotas"].map(tokens::local);
    match task {
        Some(task) if item.entry.method != Method::Head => {
            let case = flat::case(&direct.name, &task.phase("Task"));
            let (_, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
            (
                true,
                quote!((&mut #pool, #case)),
                quota,
                quote!(let mut #pool = #this.#f_tasks.as_mut().scope();),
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
    plan: &H1Plan<'_, '_>,
    index: usize,
    item: &RouteSpec<'_, Mode<'_>>,
    request: &TokenStream,
    line_ty: &TokenStream,
) -> [TokenStream; 3] {
    let h1 = &paths.h1;
    let names = &context.plan.spec.state_generics;
    let root = names.local("__request_state");
    let route = &item.entry.route;
    let tag = &plan.state.tag;
    let state = &plan.state.ty;
    let head_tag = format_ident!("{tag}Head{index:04}");
    let [line, input, turn, life, clock, id, native, params, app] = names.locals([
        "line",
        "input",
        "turn",
        "lifecycle",
        "clock",
        "id",
        "native",
        "params",
        "__head_application",
    ]);
    let f_state = tokens::local("state");
    let project = route::projection(paths, request, item.entry.mode.is_upgrade());
    let storage = route::storage(paths, request, line_ty, &project);
    let accept = if item.entry.mode.is_upgrade() {
        quote!(#h1::sark_ws::upgrade::request::Admission)
    } else {
        quote!(())
    };
    let header = route::ty(paths, &plan.state.header, request, &storage, &accept);
    let pending = quote!(#h1::session::raw::Value<#tag, #header>);
    let negot = if matches!(item.mode, Mode::Sync) {
        quote!({
            matches!(<#route as #h1::route::PolicyOf>::POLICY.mode,
                #h1::route::Mode::Gzip | #h1::route::Mode::RequiredGzip)
        })
    } else {
        quote!(false)
    };
    let common = quote!(#root, #turn, #life, #clock, #id, #app, #native);
    let raw = quote!(#h1::session::raw);
    let [identity, wire, mode] = names.idents(["__ID", "__W", "__M"]);
    let env = names.lifetime("env");
    let selected = quote!(<Self as #raw::Head<#env, 'd, #identity, #wire, #mode, #index>>);
    let [place, occupied] = names.locals(["__head_slot", "__header"]);
    let [fields, permit, canon] =
        names.locals(["__head_fields", "__head_admission", "__head_canonical"]);
    let core = &paths.core;
    let vacant = quote!(#core::o3::mem::slot::raw::Vacant);
    [
        quote!({
            let mut #fields = ::core::default::Default::default();
            let mut #permit = ::core::default::Default::default();
            let mut #canon = ::core::default::Default::default();
            let #place = #vacant::new(&mut *#root.cast::<::core::mem::MaybeUninit<#pending>>());
            match <#pending>::scan::<#negot, #request, #project, #line_ty>(
                #place, #head_tag, &#line, &mut #fields, &mut #permit, &mut #canon, #params,
            ) {
                Ok(Some(end)) => #selected::finish_head::<true, _>(
                    self, #line, end, #fields, #permit, #canon, #params, #common,
                ),
                Ok(None) => ::core::ops::ControlFlow::Break(
                    #turn.pause_head(#root, #line.into_source(), #native, #life, #id),
                ),
                Err(error) => ::core::ops::ControlFlow::Break(
                    #turn.reject_head(#root, #line.into_source(), #life, #id, (), error, #native),
                ),
            }
        }),
        quote!({
            let mut #place = ::core::mem::MaybeUninit::uninit();
            let #occupied = match <#header>::try_start(
                #vacant::new(&mut #place), #line, #params,
            ) {
                Ok(value) => value,
                Err(error) => return ::core::ops::ControlFlow::Break(
                    #turn.reject_head(#root, #input, #life, #id, (), error, #native),
                ),
            };
            <#pending>::read::<#negot, false, #index, #identity, #wire, #mode, Self>(
                self, #occupied, #input, #head_tag, #common)
        }),
        quote!({
            let #place = ::core::ptr::addr_of_mut!((*#root.cast::<#pending>()).value)
                .cast::<::core::mem::MaybeUninit<#header>>();
            let #occupied = #vacant::new(&mut *#place).assume_init();
            <#pending>::read::<#negot, true, #index, #identity, #wire, #mode, Self>(
                self, #occupied, #input, 0 as #tag, #common)
        }),
    ]
    .map(|call| {
        quote! {
            const {
                assert!(::core::mem::size_of::<#state>() >= ::core::mem::size_of::<#pending>());
                assert!(::core::mem::align_of::<#state>() >= ::core::mem::align_of::<#pending>());
            }
            let #app = *self.as_ref().project_ref().#f_state;
            return unsafe { #call };
        }
    })
}

pub(super) fn select_head(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    select: &head::Names,
    fresh: bool,
    arms: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let root = names.local("__request_state");
    let h1 = &paths.h1;
    let selector = &select.head_plan;
    let state = &plan.state.name;
    let cold = route::cold_type(paths);
    let header = names.local("unrouted_header");
    let [
        turn,
        life,
        id,
        native,
        input,
        line,
        view,
        method,
        target,
        selected,
    ] = names.locals([
        "turn",
        "lifecycle",
        "id",
        "native",
        "input",
        "line",
        "line_view",
        "method",
        "target",
        "selected",
    ]);
    let take = if fresh {
        quote!(let #input = #line.into_source();)
    } else {
        quote!(drop(#line);)
    };
    quote! {
        let #selected = {
            let #view = #line.request();
            if let Some(#method) = #view.matched()
                && let Some(#target) = #view.path()
            {
                <#selector>::select::<true>(#method, #target, None)
            } else {
                None
            }
        };
        if let Some(#selected) = #selected {
            match #selected { #arms }
        }
        let #header = #cold::try_new(&#line.request());
        #take
        let reason = match #header {
            Ok(mut header) => match header.rejection::<#fresh>(#input.as_ref()) {
                Some(reason) => reason,
                None => {
                    unsafe { #root.write(#state::Unrouted { header }); }
                    return ::core::ops::ControlFlow::Break(unsafe {
                        #turn.pause_head(#root, #input, #native, #life, #id)
                    });
                }
            },
            Err(error) => #h1::wire::parsing::Rejection::cold(error),
        };
        ::core::ops::ControlFlow::Break(unsafe {
            #turn.reject_line(#root, #input, reason, #native, #life, #id)
        })
    }
}
