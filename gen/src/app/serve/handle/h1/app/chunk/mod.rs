mod headers;
mod receive;

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::app::serve::handle::h1::app::chunk::headers::{
    body_call, guard_arguments, response_storage, select_head,
};
use crate::{
    app::{
        inputs,
        route::Method,
        serve::{
            Mode,
            flat::{self, Flat},
            handle::{
                Context,
                h1::{plan::H1Plan, route},
                head,
                task::body::{Phase, Stage},
            },
            task::Task,
        },
    },
    macros::tokens,
    runtime::paths::Paths,
};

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
    let env = names.lifetime("env");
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
    let [this, pool] = names.locals(["this", "tasks"]);
    let [f_timer, f_ids, f_tasks, f_quotas, f_makers] =
        ["timer", "ids", "tasks", "quotas", "task_producers"].map(tokens::local);
    let id_type = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #identity>);
    let session = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::Session);
    let tag_ty = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::TransportTag);
    let capture = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::Response);
    let native = quote!(#http::o3::mem::slot::Occupied<
        #out,
        #fiber::dope::manifold::network::listener::conn::write::raw::Output<
            #owner, #l_wire, 'd, #identity, #wire,
            #core::manifold::Content<'d, Self::Frame>, #tag_ty, Self::Mode,
            #fiber::dope::manifold::network::conn::egress::reserve::Capacity<{
                #fiber::dope::manifold::network::listener::conn::write::HEADER_CAPACITY
            }>,
            <Self::Mode as #fiber::dope::manifold::network::conn::egress::exec::Mode>::Bound,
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
            #origin: #h1::session::raw::ReadHead<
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
                let count = match task {
                    Some(task) if item.entry.method != Method::Head =>
                        usize::from(task.quota().is_some()),
                    _ => 0,
                };
                let (polled, reserve, quota, storage, gzip) =
                    response_storage(context, direct, item, task);
                let mutable = (!storage.is_empty()).then(|| quote!(mut));
                let repeat = !polled && item.entry.method == Method::Get;
                date = quote!(Option<&#stamp [u8; 29]>);
                wire_out = quote!(*const [u8]);
                date_v = quote!(value);
                has_date = quote!(matches!(
                    <#route as #h1::route::PolicyOf>::POLICY.date,
                    #http::h1::head::response::Date::Include));
                let call = body_call(
                    paths, item,
                    quote!(<Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>::run),
                    &fresh, quote!(#polled, #repeat, #count, 0, false, _, _, _),
                    quote!(origin, end, fields, params, framing, layout, response, date,
                        exchange, start, state, turn, lifecycle, id, application, #gzip, #reserve, #quota),
                    quote!(0 as #tag, #fixed, #chunked),
                );
                quote! {
                    #proof
                    let #mutable #this = self.project();
                    #storage
                    #call
                }
            }
            Mode::Fiber { task, fiber: producer } => {
                let task = Task::new(item, task);
                let case = flat::case(&direct.name, &task.phase("Task"));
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
                } else if build {
                    let fixed = if empty {
                        quote!(0 as #tag)
                    } else {
                        let fixed = format_ident!("{tag}WorkFixed{index:04}");
                        quote!(#fixed)
                    };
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
                let call = body_call(
                    paths, item,
                    quote!(<Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>::receive_task),
                    &fresh,
                    quote!(#build, #count, { ::core::primitive::u32::MAX as ::core::primitive::usize },
                        #buffer, _, _, _, _, _),
                    quote!(origin, end, fields, params, framing, layout, response, request_id,
                        exchange, start, state, turn, lifecycle, id, application,
                        &mut #pool, #case, #quota, &#this.#f_makers.#maker, &*#this.#f_timer),
                    quote!(0 as #tag, #fixed, #chunked, #work, #finished),
                );
                quote! {
                    const { <#root>::__INPUT_LAYOUT };
                    let mut #this = self.project();
                    let mut #pool = #this.#f_tasks.as_mut().scope();
                    #call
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
                        (), (), _,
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
                        #fiber::dope::manifold::network::conn::egress::Failure>,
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

pub(super) fn build(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    select: &head::Names,
    direct: &Flat,
) -> [TokenStream; 3] {
    let names = &context.plan.spec.state_generics;
    let root = names.local("__request_state");
    let http = &paths.http;
    let h1 = &paths.h1;
    let state = &plan.state.name;
    let state_ty = &plan.state.ty;
    let tag = &plan.state.tag;
    let [input, turn, life, clock, id, native] =
        names.locals(["input", "turn", "lifecycle", "clock", "id", "native"]);
    let [fresh, retained, stored, receive] = receive::arms(paths, context, plan, select, direct);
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
