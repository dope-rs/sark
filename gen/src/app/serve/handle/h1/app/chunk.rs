use std::collections::BTreeMap;

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{
        inputs,
        route::Method,
        serve::{
            Fiber, Mode, RouteSpec,
            flat::{self, Flat},
            handle::{
                self, Context,
                h1::{
                    plan::{self, H1Plan},
                    route,
                },
                head,
                task::body::{Phase, Stage},
            },
            task::Task,
        },
    },
    macros::tokens,
    runtime::paths::Paths,
    types::Generics,
};

fn guard_arguments(paths: &Paths, item: &RouteSpec<'_, Mode<'_>>) -> (TokenStream, TokenStream) {
    handle::guard_type(&item.entry.guards).map_or_else(
        || (quote!(()), quote!(())),
        |guard| {
            let method = item.entry.method.http_token(paths);
            (guard, quote!(&#method))
        },
    )
}

pub(super) fn bindings(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    direct: &Flat,
    params: &TokenStream,
    core_ty: &TokenStream,
    bounds: &TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let [env, brand] = names.lives(["env", "brand"]);
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
    let [fresh, origin, in_wire, in_head] =
        names.idents(["__H1_FRESH", "__H1_ORIGIN", "__H1_INPUT", "__H1_HEAD"]);
    let [l_input, l_cursor, l_fresh, stamp, out, owner, l_wire] = names.lives([
        "__head_input",
        "__head_cursor",
        "__head_fresh",
        "__head_stamp",
        "__head_out",
        "__head_owner",
        "__head_wire",
    ]);
    let app = context.plan.spec.state.ty();
    let tag = &plan.state.tag;
    let flat = &direct.ty;
    let target = flat::destination(context.plan.spec);
    let heap = quote!(#http::o3::depot::arena::slab::Heap);
    let admit = quote!(#fiber::dope::core::executor::task::storage::fixed::direct::Admit<
        '_, #brand, 'd, #flat, #identity, #heap>);
    let [this, pool] = names.locals(["this", "tasks"]);
    let [f_timer, f_ids, f_tasks, f_quotas, f_makers] =
        ["timer", "ids", "tasks", "quotas", "task_producers"].map(tokens::local);
    let id_type = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #identity>);
    let session = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::Session);
    let tag_ty = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::TransportTag);
    let capture = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::Response);
    let native = quote!(#http::o3::mem::slot::Occupied<
        #out,
        #fiber::dope::manifold::network::listener::conn::write::Output<
            #owner, #l_wire, 'd, #identity, #wire,
            #core::manifold::Content<'d, Self::Frame>, #tag_ty, Self::Mode,
            #fiber::dope::manifold::network::connection::egress::reserve::Capacity<{
                #fiber::dope::manifold::network::listener::conn::write::HEADER_CAPACITY
            }>,
            <Self::Mode as #fiber::dope::manifold::network::connection::egress::exec::Mode>::Bound,
            ::core::mem::MaybeUninit<#fiber::dope::net::link::egress::Charge>,
            false,
        >,
    >);
    let impls = plan.heads().map(|(index, item)| {
        let route = &item.entry.route;
        let schema = item.entry.schema(paths, app, &env);
        let line = route::line_type(paths, &schema, item.entry);
        let head = route::projection(paths, &schema, item.entry.mode.is_upgrade());
        let (guard, method_v) = guard_arguments(paths, item);
        let method = if item.entry.guards.is_empty() {
            quote!(())
        } else {
            quote!(&'static #http::method::Method)
        };
        let empty = item.is_bodyless();
        let (fixed, chunked, proof) = plan.state.input_tags(index, empty);
        let query = if item.entry.mode.is_upgrade() {
            quote!(#http::h1::head::line::Request<#in_wire>)
        } else {
            quote!(<<#schema as #core::route::Schema>::Query as
                #core::route::field::query::Fields<#schema>>::Input<
                    #http::h1::head::line::Request<#in_wire>,
                    #http::h1::head::line::Parts>)
        };
        let origin_b = quote! {
            #origin: #h1::session::raw::Origin<
                #l_input, #l_cursor, #l_fresh, #fresh,
                Self::Schema, Self::Storage, Self::Line,
                Wire = #in_wire, Head = #in_head>,
            #in_head: ::core::borrow::Borrow<Self::Input<#in_wire>>,
        };
        let mut accept = quote!(());
        let mut id = quote!(());
        let mut id_error = quote!(::core::convert::Infallible);
        let mut protocol = quote!(());
        let mut date = quote!(());
        let mut wire_out = quote!(());
        let mut date_v = quote!(());
        let mut has_date = quote!(false);
        let mut next = quote!(Ok(()));
        let mut admitted = quote!(Ok(()));
        let execute = match &item.mode {
            Mode::Sync | Mode::Stream { .. } => {
                let task = match &item.mode {
                    Mode::Stream { task } =>
                        Some(Task::new(item, task)),
                    _ => None,
                };
                let (count, dest) = match &item.mode {
                    Mode::Stream { task } => {
                        let task = Task::new(item, task);
                        let slot = task.slot();
                        if item.entry.method == Method::Head {
                            (0, quote!(#target<(), #slot>))
                        } else {
                            (usize::from(task.quota().is_some()), quote!(#target<#admit, #slot>))
                        }
                    }
                    _ => (0, quote!(())),
                };
                let (polled, reserve, quota, storage, gzip) =
                    response_storage(context, item, task);
                let mutable = (!storage.is_empty()).then(|| quote!(mut));
                let repeat = !polled && item.entry.method == Method::Get;
                date = quote!(Option<&#stamp [u8; 29]>);
                wire_out = quote!(*const [u8]);
                date_v = quote!(value);
                has_date = quote!(matches!(
                    <#route as #h1::route::PolicyOf>::POLICY.date,
                    #http::h1::head::response::Date::Include));
                quote! {
                    #proof
                    let #mutable #this = self.project();
                    #storage
                    unsafe { <Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>::run::<
                        #fresh, #empty, #polled, #repeat, #count, 0, false,
                        _, _, #dest, _,
                    >(origin, end, fields, params, framing, layout, response, date,
                        exchange, start, state, turn, lifecycle, id, application,
                        #gzip, #reserve, #quota, <#route>::MAX_BODY,
                        &const { #http::h1::chunk::Limit::with_body(<#route>::MAX_BODY) },
                        0 as #tag, #fixed, #chunked, native) }
                }
            }
            Mode::Fiber { task, fiber: producer } => {
                let task = Task::new(item, task);
                let slot = task.slot();
                let count = usize::from(task.quota().is_some());
                let (_, quota) = flat::quota(
                    task.quota(), quote!(#this.#f_quotas));
                let build = matches!(producer.body, inputs::Body::Json);
                let buffer = Stage::Receiving(Phase::Open)
                    .h1_product(paths, names, tag, &schema, Some(&producer.body), false).layout;
                let maker = syn::Index::from(producer.slot);
                let finished = format_ident!("{tag}FinishBuffered{index:04}");
                let root = &plan.state.ty;
                let work = if matches!(producer.body, inputs::Body::Discarded) {
                    quote!((), ())
                } else if build && !empty {
                    let fixed = format_ident!("{tag}WorkFixed{index:04}");
                    let chunked = format_ident!("{tag}WorkChunked{index:04}");
                    quote!(#fixed, #chunked)
                } else {
                    quote!(0 as #tag, 0 as #tag)
                };
                id = quote!(#http::request::Id<'d>);
                id_error = quote!(#http::payload::fixed::Body<'d>);
                next = quote! {
                    match self.project_ref().#f_ids.try_next() {
                        Ok(id) => Ok(id),
                        Err(_) => Err(#http::h1::codec::canned::SERVICE_UNAVAILABLE),
                    }
                };
                quote! {
                    const { <#root>::__INPUT_LAYOUT };
                    let mut #this = self.project();
                    let mut #pool = #this.#f_tasks.as_mut().scope();
                    unsafe { <Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>::receive_task::<
                        #fresh, #empty, #build, #count,
                        #buffer, _, _,
                        #target<#admit, #slot>, _, _,
                    >(origin, end, fields, params, framing, layout, response,
                        request_id, exchange, start, state, turn, lifecycle, id, application,
                        &mut #pool, #quota, &#this.#f_makers.#maker, &*#this.#f_timer,
                        <#route>::MAX_BODY,
                        &const { #http::h1::chunk::Limit::with_body(<#route>::MAX_BODY) },
                        0 as #tag, #fixed, #chunked, #work, #finished, native) }
                }
            }
            Mode::Duplex { family } if item.entry.mode.is_upgrade() => {
                let family = family.index();
                accept = quote!(#h1::sark_ws::upgrade::request::Admission);
                protocol = quote!(([u8; 28], Option<#http::request::span::Span>,
                    Option<#http::request::span::Span>));
                admitted = quote! {
                    let request = ::core::borrow::Borrow::<
                        #http::h1::head::line::Request<#in_wire>>::borrow(head);
                    let line = request.request();
                    let accept = admission.finish(
                        line.method(), line.target(), line.version(), framing.body(),
                        canonical.routing.connection(), b"",
                    )?;
                    Ok((accept, admission.origin(), admission.cookie()))
                };
                quote! {
                    unsafe { <Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>::upgrade::<
                        #fresh, #family, _,
                    >(origin, end, fields, params, layout, response, protocol,
                        exchange, start, state, turn, lifecycle, id, application, native) }
                }
            }
            Mode::Duplex { family } => {
                let family = family.index();
                quote! {
                    #proof
                    unsafe { <Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>::run::<
                        #fresh, false, true, false, 0, #family, true,
                        (), (), (), _,
                    >(origin, end, fields, params, framing, layout, response, (),
                        exchange, start, state, turn, lifecycle, id, application,
                        (), (), [], <#route>::MAX_BODY,
                        &const { #http::h1::chunk::Limit::with_body(<#route>::MAX_BODY) },
                        0 as #tag, #fixed, #chunked, native) }
                }
            }
        };
        let date_arg = if matches!(item.mode,
            Mode::Sync | Mode::Stream { .. }) {
            quote!(value)
        } else {
            quote!(_)
        };
        let proto_a = if item.entry.mode.is_upgrade() { quote!(protocol) } else { quote!(_) };
        let req_arg = if matches!(item.mode, Mode::Fiber { .. }) {
            quote!(request_id)
        } else {
            quote!(_)
        };
        let date_sel = if matches!(item.mode,
            Mode::Sync | Mode::Stream { .. }) {
            quote!(date)
        } else {
            quote!(_)
        };
        let frame_a = if item.entry.mode.is_upgrade() { quote!(_) } else { quote!(framing) };
        let args = if item.entry.mode.is_upgrade() {
            [quote!(admission), quote!(head), quote!(framing), quote!(canonical)]
        } else {
            [quote!(_), quote!(_), quote!(_), quote!(_)]
        };
        let [accept_a, head_arg, frame_in, canon_a] = args;
        let response = match item.entry.method {
            Method::Head => quote!(#http::payload::response::Method::Head),
            Method::Connect => quote!(#http::payload::response::Method::Connect),
            _ => quote!(#http::payload::response::Method::Other),
        };
        quote! {
            impl<#params>
                #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>
                for #core_ty
            where
                #bounds
            {
                type Route = #route;
                type Wire = #wire_out;
                type Tag = #tag;
                type Schema = #schema;
                type Line = #line;
                type Storage = #head;
                type Admission = #accept;
                type State = #app;
                type Guard = #guard;
                type Method = #method;
                type Id = #id;
                type IdError = #id_error;
                type Protocol = #protocol;
                type Date<#stamp> = #date;
                type Input<#in_wire: #core::o3::buffer::raw::Source> = #query;
                const METHOD: Self::Method = #method_v;
                const RESPONSE: #http::payload::response::Method = #response;
                const WANT_DATE: bool = #has_date;

                fn next(self: ::core::pin::Pin<&Self>) -> Result<Self::Id, Self::IdError> { #next }
                fn date<#stamp>(#date_arg: Option<&#stamp [u8; 29]>) -> Self::Date<#stamp> { #date_v }
                fn wire(#date_arg: *const [u8]) -> Self::Wire { #date_v }
                fn admitted<#in_wire: #core::o3::buffer::raw::Source,
                    #in_head: ::core::borrow::Borrow<Self::Input<#in_wire>>>(
                    #accept_a: Self::Admission,
                    #head_arg: &#in_head,
                    #frame_in: &#http::h1::framing::Admission,
                    #canon_a: &#http::h1::head::request::Fields,
                ) -> Result<Self::Protocol, <Self::Admission as #http::h1::head::Admission>::Error> {
                    #admitted
                }
                unsafe fn execute<#l_input, #l_cursor: #l_input,
                    #l_fresh: #l_input, #out, #owner, #l_wire,
                    const #fresh: bool, #origin,
                    #in_wire: #core::o3::buffer::raw::Source, #in_head>(
                    self: ::core::pin::Pin<&mut Self>,
                    origin: #origin,
                    end: #http::h1::field::End,
                    fields: <Self::Schema as #http::request::Fields>::RawHeaders,
                    params: <Self::Schema as #core::route::Schema>::RawParams,
                    #frame_a: #http::h1::framing::Admission,
                    layout: #http::request::Layout,
                    response: #h1::wire::response::Context,
                    #proto_a: Self::Protocol,
                    #req_arg: Self::Id,
                    #date_sel: Self::Date<'_>,
                    exchange: #core::life::exchange::Id<#id_type, u64>,
                    start: usize,
                    state: *mut Self::Request,
                    turn: &mut #h1::session::raw::Turn<'_, 'd, Self::Activity,
                        #session, Self::Switch, #capture>,
                    lifecycle: &mut #mode,
                    id: #id_type,
                    application: &#env Self::State,
                    native: #native,
                ) -> ::core::ops::ControlFlow<::core::result::Result<
                    ::core::result::Result<#h1::session::Flow,
                        #fiber::dope::manifold::network::listener::conn::write::body::Failure>,
                    #h1::pump::Reject,
                >, #native>
                where 'd: #owner + #l_wire,
                    #origin_b
                { #execute }
            }
        }
    });
    quote!(#(#impls)*)
}

fn response_storage(
    context: &Context<'_, '_, '_>,
    item: &RouteSpec<'_, Mode<'_>>,
    task: Option<Task<'_, '_>>,
) -> (bool, TokenStream, TokenStream, TokenStream, TokenStream) {
    let names = &context.plan.spec.state_generics;
    let [this, pool] = names.locals(["this", "tasks"]);
    let [f_gzip, f_tasks, f_quotas] = ["gzip", "tasks", "quotas"].map(tokens::local);
    match task {
        Some(task) if item.entry.method != Method::Head => {
            let (_, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
            (
                true,
                quote!(&mut #pool),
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

fn head_entries(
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
    let env = names.lifetime("env");
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
    let head = quote!(<Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>);
    [
        quote!(#head::receive::<#negot>(
            self, #line, #params, #head_tag, #common)),
        quote!(#head::read_stored::<#negot>(
            self, #line, #input, #params, #head_tag, #common)),
        quote!(#head::resume::<#negot>(
            self, #input, 0 as #tag, #common)),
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

fn resume_selection(
    paths: &Paths,
    names: &Generics,
    layout: &TokenStream,
    codec: &TokenStream,
    fixed: bool,
    limits: TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let core = &paths.core;
    let [root, selected, progress, input, turn, body, ingress, frame] = names.locals([
        "__request_state",
        "__selected_input",
        "__progress",
        "input",
        "turn",
        "__body",
        "__ingress",
        "__frame",
    ]);
    let fields = fixed.then(|| quote!(frame: #frame,));
    let receive = if fixed {
        quote!(#frame.resume::<#codec>(
            #input.as_ref(), #body.declared(), &mut #body.scan, #ingress, &mut #turn.receive.ranges,
        ))
    } else {
        quote!(#turn.receive.chunked.resume::<#codec>(
            #input.as_ref(), #limits, &mut #body.scan, #ingress, &mut #turn.receive.ranges,
        ))
    };
    quote! {
        let mut #selected = #http::o3::mem::slot::raw::Vacant::new(
            &mut *#root.cast::<::core::mem::MaybeUninit<#layout>>(),
        ).assume_init();
        let #progress = {
            let #h1::session::raw::Input {
                request: #core::decode::incoming::raw::Buffered { body: #body, .. },
                ingress: #ingress, #fields ..
            } = #selected.get_mut();
            #receive
        };
    }
}

fn buffered_inputs(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    direct: &Flat,
    index: usize,
    item: &RouteSpec<'_, Mode<'_>>,
    request: &TokenStream,
    task: Option<Task<'_, '_>>,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let names = &context.plan.spec.state_generics;
    let root = names.local("__request_state");
    let state = &plan.state.name;
    let route = &item.entry.route;
    let tag = &plan.state.tag;
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
    let brand = names.lifetime("brand");
    let [
        input,
        turn,
        life,
        id,
        native,
        clock,
        this,
        selected,
        progress,
    ] = names.locals([
        "input",
        "turn",
        "lifecycle",
        "id",
        "native",
        "clock",
        "this",
        "__selected_input",
        "__progress",
    ]);
    let f_state = tokens::local("state");
    let (_, _, proof) = plan.state.input_tags(index, item.is_bodyless());
    let env = names.lifetime("env");
    let head = quote!(<Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>);
    let (storage, mutable, call) = if let Mode::Duplex { family } = &item.mode {
        let family = family.index();
        (
            TokenStream::new(),
            TokenStream::new(),
            quote!(#head::connect::<
                #family, _, _, _,
            >(#selected, #progress, #input, #root, #turn, #life, #id,
                *#this.#f_state, 0 as #tag, #native)),
        )
    } else {
        let target = flat::destination(context.plan.spec);
        let flat = &direct.ty;
        let dest = match &item.mode {
            Mode::Stream { task } => {
                let task = Task::new(item, task);
                let slot = task.slot();
                if item.entry.method == Method::Head {
                    quote!(#target<(), #slot>)
                } else {
                    quote!(#target<
                        #fiber::dope::core::executor::task::storage::fixed::direct::Admit<
                            '_, #brand, 'd, #flat, #identity,
                            #http::o3::depot::arena::slab::Heap>, #slot>)
                }
            }
            _ => quote!(()),
        };
        let (polled, reserve, quota, storage, gzip) = response_storage(context, item, task);
        let mutable = (!storage.is_empty()).then(|| quote!(mut));
        (
            storage,
            quote!(#mutable),
            quote!(#head::respond::<
                #polled, _, _, _, _, _, _, #dest,
            >(#selected, #progress, #input, #root, #turn, #life, #id,
                *#this.#f_state, #gzip, #clock, #reserve, #quota, 0 as #tag, #native)),
        )
    };
    let [fixed, chunked] = [true, false].map(|fixed| {
        let product =
            Stage::Buffered(Phase::Open).h1_product(paths, names, tag, request, None, fixed);
        let codec = product.codec;
        let layout = product.layout;
        let select = resume_selection(
            paths,
            names,
            &layout,
            &codec,
            fixed,
            quote!(&const { #http::h1::chunk::Limit::with_body(<#route>::MAX_BODY) }),
        );
        quote! {
            #proof
            let #mutable #this = self.project();
            #storage
            return unsafe { #select #call };
        }
    });
    let fixed_v = format_ident!("InputFixed{index:04}");
    let chunk_v = format_ident!("InputChunked{index:04}");
    quote! {
        #state::#fixed_v { .. } => { #fixed },
        #state::#chunk_v { .. } => { #chunked },
    }
}

fn task_work(
    paths: &Paths,
    names: &Generics,
    state: &syn::Ident,
    tag: &syn::Ident,
    variant: &syn::Ident,
    next_tag: &syn::Ident,
    schema: &TokenStream,
    fiber: &Fiber<'_>,
    fixed: bool,
) -> TokenStream {
    let root = names.local("__request_state");
    let http = &paths.http;
    let selected = names.local("__selected_input");
    let layout = Stage::Receiving(Phase::Open)
        .h1_product(paths, names, tag, schema, Some(&fiber.body), fixed)
        .layout;
    let [input, turn, life, native] = names.locals(["input", "turn", "lifecycle", "native"]);
    quote! {
        #state::#variant { .. } => return unsafe {
            let #selected = #http::o3::mem::slot::raw::Vacant::new(
                &mut *#root.cast::<::core::mem::MaybeUninit<#layout>>(),
            ).assume_init();
            <#layout>::work(#selected, #input, #root, #turn, 0 as #tag, #next_tag, #life, #native)
        },
    }
}

fn task_finish(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    index: usize,
    task: Task<'_, '_>,
    fiber: &Fiber<'_>,
    state: &syn::Ident,
    buffered: bool,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let env = names.lifetime("env");
    let [identity, wire, mode] = names.idents(["__ID", "__W", "__M"]);
    let root = names.local("__request_state");
    let h1 = &paths.h1;
    let route = task.route();
    let app = context.plan.spec.state.ty();
    let core = &paths.core;
    let schema = quote!(<#route as #core::manifold::Route<#app>>::Request);
    let tag = &plan.state.tag;
    let variant = if buffered {
        format_ident!("FinishBuffered{index:04}")
    } else {
        format_ident!("Finish{index:04}")
    };
    let stage = if buffered {
        Stage::BufferedFinish
    } else {
        Stage::Receiving(Phase::Finished)
    };
    let layout = stage
        .h1_product(paths, names, tag, &schema, Some(&fiber.body), false)
        .layout;
    let [input, turn, life, native, this, tasks] =
        names.locals(["input", "turn", "lifecycle", "native", "this", "tasks"]);
    let [f_tasks, f_quotas, f_makers, f_state, f_timer] =
        ["tasks", "quotas", "task_producers", "state", "timer"].map(tokens::local);
    let (count, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
    let dest = flat::destination(context.plan.spec);
    let slot = task.slot();
    let maker = syn::Index::from(fiber.slot);
    let state_ty = &plan.state.ty;
    quote! {
        #state::#variant { .. } => {
            let mut #this = self.project();
            let mut #tasks = #this.#f_tasks.as_mut().scope();
            unsafe {
                const {
                    assert!(::core::mem::size_of::<#state_ty>() >= ::core::mem::size_of::<#layout>());
                    assert!(::core::mem::align_of::<#state_ty>() >= ::core::mem::align_of::<#layout>());
                }
                <Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>::finish_task::<
                    #buffered, #count, { ::core::primitive::u32::MAX as ::core::primitive::usize },
                    _, _, #dest<_, #slot>
                >(
                    #input, #root, #turn, #life, &mut #tasks, #quota,
                    &#this.#f_makers.#maker, *#this.#f_state, &*#this.#f_timer,
                    0 as #tag, #native,
                )
            }
        }
    }
}

fn task_input(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    index: usize,
    task: Task<'_, '_>,
    fiber: &Fiber<'_>,
    state: &syn::Ident,
    fixed: bool,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let env = names.lifetime("env");
    let [identity, wire, mode] = names.idents(["__ID", "__W", "__M"]);
    let root = names.local("__request_state");
    let http = &paths.http;
    let h1 = &paths.h1;
    let app = context.plan.spec.state.ty();
    let route = task.route();
    let request = task.route.entry.schema(paths, app, &env);
    let tag = &plan.state.tag;
    let state_ty = &plan.state.ty;
    let phase = if fixed { "Fixed" } else { "Chunked" };
    let variant = format_ident!("Input{phase}{index:04}");
    let discard = matches!(fiber.body, inputs::Body::Discarded);
    let build = matches!(fiber.body, inputs::Body::Json);
    let finished = matches!(fiber.body, inputs::Body::Json | inputs::Body::Contiguous);
    let product = Stage::Receiving(Phase::Open).h1_product(
        paths,
        names,
        tag,
        &request,
        Some(&fiber.body),
        fixed,
    );
    let layout = product.layout;
    let terminal = Stage::Receiving(Phase::Finished)
        .h1_product(paths, names, tag, &request, Some(&fiber.body), false)
        .layout;
    let [input, turn, life, native, this, pool] =
        names.locals(["input", "turn", "lifecycle", "native", "this", "tasks"]);
    let [f_tasks, f_quotas, f_makers, f_state, f_timer] =
        ["tasks", "quotas", "task_producers", "state", "timer"].map(tokens::local);
    let (count, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
    let dest = flat::destination(context.plan.spec);
    let slot = task.slot();
    let maker = syn::Index::from(fiber.slot);
    let method = if discard {
        format_ident!("discard")
    } else {
        format_ident!("resume_task")
    };
    let codec = product.codec;
    let select = resume_selection(
        paths,
        names,
        &layout,
        &codec,
        fixed,
        quote!(&const { #http::h1::chunk::Limit::with_body(<#route>::MAX_BODY) }),
    );
    let [selected, progress] = names.locals(["__selected_input", "__progress"]);
    let extent = if fixed {
        quote!(::core::num::NonZero<usize>)
    } else {
        quote!(usize)
    };
    let frame = if fixed {
        quote!(#h1::wire::raw::Fixed)
    } else {
        quote!(())
    };
    let build_a = (!discard).then(|| quote!(#build,));
    let work = (!discard).then(|| {
        if build {
            let work = format_ident!("{tag}Work{phase}{index:04}");
            quote!(#work,)
        } else {
            quote!(0 as #tag,)
        }
    });
    let finished = (!discard).then(|| {
        if finished {
            let finished = format_ident!("{tag}Finish{index:04}");
            quote!(#finished,)
        } else {
            quote!(0 as #tag,)
        }
    });
    quote! {
        #state::#variant { .. } => {
            const {
                assert!(::core::mem::size_of::<#state_ty>() >= ::core::mem::size_of::<#terminal>());
                assert!(::core::mem::align_of::<#state_ty>() >= ::core::mem::align_of::<#terminal>());
                assert!(::core::mem::offset_of!(#layout, request) == ::core::mem::offset_of!(#terminal, request));
                assert!(::core::mem::offset_of!(#layout, request.body) == ::core::mem::offset_of!(#terminal, request.body));
            }
            let mut #this = self.project();
            let mut #pool = #this.#f_tasks.as_mut().scope();
            unsafe {
                #select
                drop(#selected.into_uninit());
                <Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>::#method::<
                    #build_a #count, { ::core::primitive::u32::MAX as ::core::primitive::usize },
                    #extent, #frame, _, _, _,
                    #dest<_, #slot>
                >(
                    #progress, #input, #root, #turn, #life, &mut #pool, #quota,
                    &#this.#f_makers.#maker, *#this.#f_state, &*#this.#f_timer,
                    0 as #tag, #work #finished #native,
                )
            }
        }
    }
}

pub(super) fn cancel(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let http = &paths.http;
    let env = names.lifetime("env");
    let app = context.plan.spec.state.ty();
    let state = &plan.state.name;
    let tag = &plan.state.tag;
    let [request, life, root, selected] =
        names.locals(["request", "lifecycle", "__request_root", "__selected"]);
    let mut arms = TokenStream::new();
    for (index, item) in plan
        .heads()
        .filter(|(_, item)| !item.entry.mode.is_upgrade())
    {
        let schema = item.entry.schema(paths, app, &env);
        let task = match &item.mode {
            Mode::Fiber { fiber, .. } => Some(fiber),
            _ => None,
        };
        for (phase, stage, fixed) in Stage::h1(&item.mode, item.is_bodyless()) {
            let variant = format_ident!("{phase}{index:04}");
            let layout = stage
                .h1_product(
                    paths,
                    names,
                    tag,
                    &schema,
                    task.map(|task| task.body),
                    fixed,
                )
                .layout;
            let cancel = if stage == Stage::BufferedFinish {
                format_ident!("cancel_buf")
            } else {
                format_ident!("cancel")
            };
            arms.extend(quote! {
                #state::#variant { .. } => unsafe {
                    let #selected = #http::o3::mem::slot::raw::Vacant::new(
                        &mut *#root.cast::<::core::mem::MaybeUninit<#layout>>(),
                    ).assume_init();
                    <#layout>::#cancel(#selected, 0 as #tag, #life);
                },
            });
        }
    }
    quote! {
        let #root = ::core::ptr::from_mut(#request);
        match unsafe { &mut *#root } {
            #arms
            _ => {}
        }
    }
}

fn select_head(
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
    let tag = &plan.state.tag;
    let state = &plan.state.ty;
    let cold_tag = format_ident!("{tag}Unrouted");
    let cold = route::cold_type(paths);
    let pending = quote!(#h1::session::raw::Value<#tag, #cold>);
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
    let cold = if fresh {
        quote! {
            <Self as #h1::session::raw::Dispatch<'d, _, _, _>>::cold::<#tag>(
                #line, #root, #turn, #life, #id, #cold_tag, #native,
            )
        }
    } else {
        quote! {
            <Self as #h1::session::raw::Dispatch<'d, _, _, _>>::cold_stored::<#tag>(
                #line, #input, #root, #turn, #life, #id, #cold_tag, #native,
            )
        }
    };
    quote! {
        let #selected = {
            let #view = #line.request();
            if let Some(#method) = #view.matched()
                && let Some(#target) = #view.path()
            {
                <#selector>::select(#method, #target, None)
            } else {
                None
            }
        };
        if let Some(#selected) = #selected {
            match #selected { #arms }
        }
        const {
            assert!(::core::mem::size_of::<#state>() >= ::core::mem::size_of::<#pending>());
            assert!(::core::mem::align_of::<#state>() >= ::core::mem::align_of::<#pending>());
        }
        unsafe { #cold }
    }
}

pub(super) fn build(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    select: &head::Names,
    direct: &Flat,
) -> [TokenStream; 3] {
    let names = &context.plan.spec.state_generics;
    let root = names.local("__request_state");
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let state = &plan.state.name;
    let state_ty = &plan.state.ty;
    let tag = &plan.state.tag;
    let choice = &select.head_route_ident;
    let app = context.plan.spec.state.ty();
    let env = names.lifetime("env");
    let [params, captures, input, turn, life, clock, id, native] = names.locals([
        "params",
        "captures",
        "input",
        "turn",
        "lifecycle",
        "clock",
        "id",
        "native",
    ]);
    let mut patterns = BTreeMap::new();
    for (selected, &op) in context.plan.entries.iter().zip(&plan.operations) {
        let variant = &selected.prepared;
        let (_, pattern) = patterns.entry(op).or_insert((selected, TokenStream::new()));
        if !pattern.is_empty() {
            pattern.extend(quote!(|));
        }
        pattern.extend(quote!(#choice::#variant { captures: #captures, .. }));
    }
    let mut fresh = TokenStream::new();
    let mut retained = TokenStream::new();
    let mut stored = TokenStream::new();
    let mut receive = TokenStream::new();
    for (index, (item, pattern)) in patterns {
        let request = item.entry.schema(paths, app, &env);
        let line_ty = route::line_type(paths, &request, item.entry);
        let params_v = if context.plan.spec.route_plan.has_params(index) {
            quote!(<<#request as #core::route::Schema>::RawParams
                as #core::route::Params>::from_match(#captures))
        } else {
            quote!(())
        };
        let [fresh_e, retain_e, stored_e] =
            head_entries(paths, context, plan, index, item, &request, &line_ty);
        fresh.extend(quote!(#pattern => { let #params = #params_v; #fresh_e },));
        retained.extend(quote!(#pattern => { let #params = #params_v; #retain_e },));
        let head = plan::State::head(index);
        stored.extend(quote!(#state::#head { .. } => { #stored_e },));
        if item.entry.mode.is_upgrade()
            || (item.is_bodyless() && !matches!(item.mode, Mode::Fiber { .. }))
        {
            continue;
        }
        match &item.mode {
            Mode::Sync => {
                receive.extend(buffered_inputs(
                    paths, context, plan, direct, index, item, &request, None,
                ));
            }
            Mode::Stream { task } => {
                receive.extend(buffered_inputs(
                    paths,
                    context,
                    plan,
                    direct,
                    index,
                    item,
                    &request,
                    Some(Task::new(item, task)),
                ));
            }
            Mode::Fiber { task, fiber } => {
                let task = Task::new(item, task);
                for (phase, stage, fixed) in Stage::h1(&item.mode, item.is_bodyless()) {
                    if matches!(
                        stage,
                        Stage::Receiving(Phase::Finished) | Stage::BufferedFinish
                    ) {
                        receive.extend(task_finish(
                            paths,
                            context,
                            plan,
                            index,
                            task,
                            fiber,
                            state,
                            stage == Stage::BufferedFinish,
                        ));
                    } else if phase == "WorkFixed" || phase == "WorkChunked" {
                        let variant = format_ident!("{phase}{index:04}");
                        let phase_in = if fixed { "InputFixed" } else { "InputChunked" };
                        let next_tag = format_ident!("{tag}{phase_in}{index:04}");
                        receive.extend(task_work(
                            paths, names, state, tag, &variant, &next_tag, &request, fiber, fixed,
                        ));
                    } else {
                        receive.extend(task_input(
                            paths, context, plan, index, task, fiber, state, fixed,
                        ));
                    }
                }
            }
            Mode::Duplex { .. } => {
                receive.extend(buffered_inputs(
                    paths, context, plan, direct, index, item, &request, None,
                ));
            }
        }
    }
    let prefix = plan.cleartext.is_some().then(|| {
        let layout = quote!(#h1::session::raw::Value<#tag, #http::preface::Prefix>);
        quote! {
            #state::Prefix { .. } => {
                const {
                    assert!(::core::mem::size_of::<#state_ty>() >= ::core::mem::size_of::<#layout>());
                    assert!(::core::mem::align_of::<#state_ty>() >= ::core::mem::align_of::<#layout>());
                }
                unsafe { <Self as #h1::session::raw::Dispatch<'d, _, _, _>>::prefix::<#tag>(
                    self, 0 as #tag, #input, #root, #turn, #life, #clock, #id, #native,
                ) }
            },
        }
    });
    let line = route::line_owner(paths);
    let line_raw = quote!(#h1::session::raw::Value<#tag, #line>);
    let cold = route::cold_type(paths);
    let cold_raw = quote!(#h1::session::raw::Value<#tag, #cold>);
    let dispatch = quote! {
        match unsafe { &mut *#root } {
            #state::Empty => #h1::session::Request::begin::<_, _, _, Self>(
                unsafe { &mut *#root }, self, #input, #turn, #life, #clock, #id, #native,
            ),
            #state::Line { .. } => {
                const {
                    assert!(::core::mem::size_of::<#state_ty>() >= ::core::mem::size_of::<#line_raw>());
                    assert!(::core::mem::align_of::<#state_ty>() >= ::core::mem::align_of::<#line_raw>());
                }
                unsafe { <Self as #h1::session::raw::Dispatch<'d, _, _, _>>::line::<#tag>(
                    self, 0 as #tag, #input, #root, #turn, #life, #clock, #id, #native,
                ) }
            },
            #state::Unrouted { .. } => {
                const {
                    assert!(::core::mem::size_of::<#state_ty>() >= ::core::mem::size_of::<#cold_raw>());
                    assert!(::core::mem::align_of::<#state_ty>() >= ::core::mem::align_of::<#cold_raw>());
                }
                unsafe { <Self as #h1::session::raw::Dispatch<'d, _, _, _>>::cold_resume::<#tag>(
                    #input, #root, #turn, #life, #id, 0 as #tag, #native,
                ) }
            },
            #prefix
            #stored
            #receive
        }
    };
    [
        dispatch,
        select_head(paths, context, plan, select, true, fresh),
        select_head(paths, context, plan, select, false, retained),
    ]
}
