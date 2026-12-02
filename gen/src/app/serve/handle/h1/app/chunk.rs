use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::serve::handle::task::body::{Phase, Stage},
    runtime::paths::Paths,
    types::Generics,
};

fn guard_arguments(
    paths: &Paths,
    item: &crate::app::serve::RouteSpec<'_, crate::app::serve::Mode<'_>>,
) -> (TokenStream, TokenStream) {
    crate::app::serve::handle::guard_type(&item.entry.guards).map_or_else(
        || (quote!(()), quote!(())),
        |guard| {
            let method = item.entry.method.http_token(paths);
            (guard, quote!(&#method))
        },
    )
}

pub(super) fn bindings(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    direct: &crate::app::serve::flat::Flat,
    parameters: &TokenStream,
    core_type: &TokenStream,
    bounds: &TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let [environment, brand] = names.lives(["env", "brand"]);
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
    let [fresh, origin, input_wire, input_head] =
        names.idents(["__H1_FRESH", "__H1_ORIGIN", "__H1_INPUT", "__H1_HEAD"]);
    let [
        input_life,
        cursor_life,
        fresh_life,
        stamp,
        out,
        owner,
        native_wire,
    ] = names.lives([
        "__head_input",
        "__head_cursor",
        "__head_fresh",
        "__head_stamp",
        "__head_out",
        "__head_owner",
        "__head_wire",
    ]);
    let application = context.plan.spec.state.ty();
    let tag = &plan.state.tag;
    let flat = &direct.ty;
    let target = crate::app::serve::flat::destination(context.plan.spec);
    let heap = quote!(#http::o3::depot::arena::slab::Heap);
    let admit = quote!(#fiber::dope::core::executor::task::storage::fixed::direct::Admit<
        '_, #brand, 'd, #flat, #identity, #heap>);
    let [this, pool] = names.locals(["this", "tasks"]);
    let [f_timer, f_ids, f_tasks, f_quotas, f_makers] =
        ["timer", "ids", "tasks", "quotas", "task_producers"].map(crate::macros::tokens::local);
    let id_type = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #identity>);
    let session = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::Session);
    let transport = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::TransportTag);
    let capture = quote!(<#mode as #core::life::sequence::Mode<#id_type>>::Response);
    let native = quote!(#h1::session::drive::Empty<#out, #owner, #native_wire, 'd,
        #identity, #wire, #core::manifold::Content<'d, Self::Frame>, #transport, Self::Mode>);
    let implementations = plan.heads().map(|(index, item)| {
        let route = &item.entry.route;
        let schema = item.entry.schema(paths, application, &environment);
        let line = super::super::route::line_type(paths, &schema, item.entry);
        let head = super::super::route::projection(paths, &schema, item.entry.upgrade);
        let (guard, method_value) = guard_arguments(paths, item);
        let method = if item.entry.guards.is_empty() {
            quote!(())
        } else {
            quote!(&'static #http::method::Method)
        };
        let empty = item.empty_body();
        let (fixed, chunked, proof) = plan.state.input_tags(index, empty);
        let query_input = if item.entry.upgrade {
            quote!(#http::h1::head::line::Request<#input_wire>)
        } else {
            quote!(<<#schema as #core::route::Schema>::Query as
                #core::route::field::query::Fields<#schema>>::Input<
                    #http::h1::head::line::Request<#input_wire>,
                    #http::h1::head::line::Parts>)
        };
        let origin_bounds = quote! {
            #origin: #h1::session::raw::Origin<
                #input_life, #cursor_life, #fresh_life, #fresh,
                Self::Schema, Self::Storage, Self::Line,
                Wire = #input_wire, Head = #input_head>,
            #input_head: ::core::borrow::Borrow<Self::Input<#input_wire>>,
        };
        let mut admission = quote!(());
        let mut id = quote!(());
        let mut id_error = quote!(::core::convert::Infallible);
        let mut protocol = quote!(());
        let mut date = quote!(());
        let mut repeat_wire = quote!(());
        let mut date_value = quote!(());
        let mut want_date = quote!(false);
        let mut next = quote!(Ok(()));
        let mut admitted = quote!(Ok(()));
        let execute = match &item.mode {
            crate::app::serve::Mode::Sync | crate::app::serve::Mode::Stream { .. } => {
                let task = match &item.mode {
                    crate::app::serve::Mode::Stream { task } =>
                        Some(crate::app::serve::Task::new(item, task)),
                    _ => None,
                };
                let (count, destination) = match &item.mode {
                    crate::app::serve::Mode::Stream { task } => {
                        let task = crate::app::serve::Task::new(item, task);
                        let slot = task.slot();
                        if item.entry.method == crate::app::route::Method::Head {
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
                let repeat = !polled && item.entry.method == crate::app::route::Method::Get;
                date = quote!(Option<&#stamp [u8; 29]>);
                repeat_wire = quote!(*const [u8]);
                date_value = quote!(value);
                want_date = quote!(matches!(
                    <#route as #h1::route::PolicyOf>::POLICY.date,
                    #http::h1::head::response::Date::Include));
                quote! {
                    #proof
                    let #mutable #this = self.project();
                    #storage
                    unsafe { #h1::session::raw::receive_request::<
                        #fresh, #empty, #polled, #repeat, #count, 0, false, #index,
                        Self, #identity, #wire, #mode, #schema, _, _, _, #destination, _,
                    >(origin, end, fields, params, framing, layout, response, date,
                        exchange, start, state, turn, lifecycle, id, application,
                        #gzip, #reserve, #quota, <#route>::MAX_BODY,
                        &const { #http::h1::chunk::Limit::with_body(<#route>::MAX_BODY) },
                        0 as #tag, #fixed, #chunked, native) }
                }
            }
            crate::app::serve::Mode::Fiber { task, fiber: producer } => {
                let task = crate::app::serve::Task::new(item, task);
                let slot = task.slot();
                let count = usize::from(task.quota().is_some());
                let (_, quota) = crate::app::serve::flat::quota(
                    task.quota(), quote!(#this.#f_quotas));
                let build = matches!(producer.body, crate::app::inputs::Body::Json);
                let buffering = Stage::Receiving(Phase::Open)
                    .h1_product(paths, names, tag, &schema, Some(&producer.body), false).layout;
                let producer_index = syn::Index::from(producer.slot);
                let work = if matches!(producer.body, crate::app::inputs::Body::Discarded) {
                    quote!((), ())
                } else if build && !empty {
                    let fixed = format_ident!("{tag}WorkFixed{index:04}");
                    let chunked = format_ident!("{tag}WorkChunked{index:04}");
                    quote!(#fixed, #chunked)
                } else {
                    quote!(0 as #tag, 0 as #tag)
                };
                id = quote!(#http::request::Id<'d>);
                id_error = quote!(#http::payload::fixed::Body<'static>);
                next = quote! {
                    match self.project_ref().#f_ids.try_next() {
                        Ok(id) => Ok(id),
                        Err(_) => Err(#http::h1::codec::canned::SERVICE_UNAVAILABLE),
                    }
                };
                quote! {
                    #proof
                    let mut #this = self.project();
                    let mut #pool = #this.#f_tasks.as_mut().scope();
                    unsafe { #h1::session::raw::receive_task::<
                        #fresh, #empty, #build, #count,
                        #tag, _, _, _, #identity, #wire, _, _, #mode,
                        #application, #schema, #buffering, #line, _, _,
                        #target<#admit, #slot>, _, _,
                    >(origin, end, fields, params, framing, layout, response,
                        request_id, exchange, start, state, turn, lifecycle, id, application,
                        &mut #pool, #quota, &#this.#f_makers.#producer_index, &*#this.#f_timer,
                        <#route>::MAX_BODY,
                        &const { #http::h1::chunk::Limit::with_body(<#route>::MAX_BODY) },
                        0 as #tag, #fixed, #chunked, #work, native) }
                }
            }
            crate::app::serve::Mode::Duplex { family } if item.entry.upgrade => {
                let family = family.index();
                admission = quote!(#h1::wire::head::Upgrade);
                protocol = quote!(([u8; 28], Option<#http::request::span::Span>,
                    Option<#http::request::span::Span>));
                admitted = quote!(
                    #h1::session::raw::admit_upgrade(
                        admission,
                        ::core::borrow::Borrow::<#http::h1::head::line::Request<#input_wire>>::borrow(head),
                        framing, canonical)
                );
                quote! {
                    unsafe { #h1::session::raw::receive_upgrade::<
                        #fresh, #family, _, _, _, #identity, #wire, _, _, #mode,
                        #route, #application, Self, _,
                    >(origin, end, fields, params, layout, response, protocol,
                        exchange, start, state, turn, lifecycle, id, application, native) }
                }
            }
            crate::app::serve::Mode::Duplex { family } => {
                let family = family.index();
                quote! {
                    #proof
                    unsafe { #h1::session::raw::receive_request::<
                        #fresh, false, true, false, 0, #family, true, #index,
                        Self, #identity, #wire, #mode, #schema, (), (), (), (), _,
                    >(origin, end, fields, params, framing, layout, response, (),
                        exchange, start, state, turn, lifecycle, id, application,
                        (), (), [], <#route>::MAX_BODY,
                        &const { #http::h1::chunk::Limit::with_body(<#route>::MAX_BODY) },
                        0 as #tag, #fixed, #chunked, native) }
                }
            }
        };
        let date_arg = if matches!(item.mode,
            crate::app::serve::Mode::Sync | crate::app::serve::Mode::Stream { .. }) {
            quote!(value)
        } else {
            quote!(_)
        };
        let protocol_arg = if item.entry.upgrade { quote!(protocol) } else { quote!(_) };
        let request_id_arg = if matches!(item.mode, crate::app::serve::Mode::Fiber { .. }) {
            quote!(request_id)
        } else {
            quote!(_)
        };
        let selected_date = if matches!(item.mode,
            crate::app::serve::Mode::Sync | crate::app::serve::Mode::Stream { .. }) {
            quote!(date)
        } else {
            quote!(_)
        };
        let framing_arg = if item.entry.upgrade { quote!(_) } else { quote!(framing) };
        let admitted_args = if item.entry.upgrade {
            [quote!(admission), quote!(head), quote!(framing), quote!(canonical)]
        } else {
            [quote!(_), quote!(_), quote!(_), quote!(_)]
        };
        let [admission_arg, head_arg, admit_framing, canonical_arg] = admitted_args;
        quote! {
            impl<#parameters>
                #h1::session::raw::Head<#environment, 'd, #identity, #wire, #mode, #index>
                for #core_type
            where
                #bounds
            {
                type Route = #route;
                type Wire = #repeat_wire;
                type Tag = #tag;
                type Schema = #schema;
                type Line = #line;
                type Storage = #head;
                type Admission = #admission;
                type State = #application;
                type Guard = #guard;
                type Method = #method;
                type Id = #id;
                type IdError = #id_error;
                type Protocol = #protocol;
                type Date<#stamp> = #date;
                type Input<#input_wire: #core::o3::buffer::raw::Source> = #query_input;
                const METHOD: Self::Method = #method_value;
                const WANT_DATE: bool = #want_date;

                fn next(self: ::core::pin::Pin<&Self>) -> Result<Self::Id, Self::IdError> { #next }
                fn date<#stamp>(#date_arg: Option<&#stamp [u8; 29]>) -> Self::Date<#stamp> { #date_value }
                fn wire(#date_arg: *const [u8]) -> Self::Wire { #date_value }
                fn admitted<#input_wire: #core::o3::buffer::raw::Source,
                    #input_head: ::core::borrow::Borrow<Self::Input<#input_wire>>>(
                    #admission_arg: Self::Admission,
                    #head_arg: &#input_head,
                    #admit_framing: &#http::h1::framing::Admission,
                    #canonical_arg: &#http::h1::head::request::Fields,
                ) -> Result<Self::Protocol, <Self::Admission as #http::h1::head::Admission>::Error> {
                    #admitted
                }
                unsafe fn execute<#input_life, #cursor_life: #input_life,
                    #fresh_life: #input_life, #out, #owner, #native_wire,
                    const #fresh: bool, #origin,
                    #input_wire: #core::o3::buffer::raw::Source, #input_head>(
                    self: ::core::pin::Pin<&mut Self>,
                    origin: #origin,
                    end: #http::h1::field::End,
                    fields: <Self::Schema as #http::request::Fields>::RawHeaders,
                    params: <Self::Schema as #core::route::Schema>::RawParams,
                    #framing_arg: #http::h1::framing::Admission,
                    layout: #http::request::Layout,
                    response: #h1::wire::response::Context,
                    #protocol_arg: Self::Protocol,
                    #request_id_arg: Self::Id,
                    #selected_date: Self::Date<'_>,
                    exchange: #core::life::exchange::Id<#id_type, u64>,
                    start: usize,
                    state: *mut Self::Request,
                    turn: &mut #h1::session::drive::Turn<'_, 'd, Self::Activity,
                        #session, Self::Switch, #capture>,
                    lifecycle: &mut #mode,
                    id: #id_type,
                    application: &#environment Self::State,
                    native: #native,
                ) -> ::core::ops::ControlFlow<#h1::session::drive::Completion, #native>
                where 'd: #owner + #native_wire,
                    #origin_bounds
                { #execute }
            }
        }
    });
    quote!(#(#implementations)*)
}

fn response_storage(
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    item: &crate::app::serve::RouteSpec<'_, crate::app::serve::Mode<'_>>,
    task: Option<crate::app::serve::Task<'_, '_>>,
) -> (bool, TokenStream, TokenStream, TokenStream, TokenStream) {
    let names = &context.plan.spec.state_generics;
    let [this, pool] = names.locals(["this", "tasks"]);
    let [f_gzip, f_tasks, f_quotas] = ["gzip", "tasks", "quotas"].map(crate::macros::tokens::local);
    match task {
        Some(task) if item.entry.method != crate::app::route::Method::Head => {
            let (_, quota) = crate::app::serve::flat::quota(task.quota(), quote!(#this.#f_quotas));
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
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    item: &crate::app::serve::RouteSpec<'_, crate::app::serve::Mode<'_>>,
    request: &TokenStream,
    line_type: &TokenStream,
) -> [TokenStream; 3] {
    let h1 = &paths.h1;
    let names = &context.plan.spec.state_generics;
    let request_state = names.local("__request_state");
    let route = &item.entry.route;
    let tag = &plan.state.tag;
    let state = &plan.state.ty;
    let head_tag = format_ident!("{tag}Head{index:04}");
    let [
        line,
        input,
        turn,
        lifecycle,
        clock,
        id,
        native,
        params,
        application,
    ] = names.locals([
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
    let f_state = crate::macros::tokens::local("state");
    let projection = super::super::route::projection(paths, request, item.entry.upgrade);
    let storage = super::super::route::storage(paths, request, line_type, &projection);
    let admission = if item.entry.upgrade {
        quote!(#h1::wire::head::Upgrade)
    } else {
        quote!(())
    };
    let header = super::super::route::ty(paths, &plan.state.header, request, &storage, &admission);
    let pending = quote!(#h1::session::raw::Value<#tag, #header>);
    let negotiate = if matches!(item.mode, crate::app::serve::Mode::Sync) {
        quote!({
            matches!(<#route as #h1::route::PolicyOf>::POLICY.mode,
                #h1::route::Mode::Gzip | #h1::route::Mode::RequiredGzip)
        })
    } else {
        quote!(false)
    };
    let common = quote!(#request_state, #turn, #lifecycle, #clock, #id, #application, #native);
    let types = quote!(#negotiate, #index, _, _, _, Self);
    [
        quote!(#h1::session::raw::receive::<#types>(
            self, #line, #params, #head_tag, #common)),
        quote!(#h1::session::raw::receive_stored::<#types>(
            self, #line, #input, #params, #head_tag, #common)),
        quote!(#h1::session::raw::resume::<#types>(
            self, #input, 0 as #tag, #common)),
    ]
    .map(|call| {
        quote! {
            const {
                assert!(::core::mem::size_of::<#state>() >= ::core::mem::size_of::<#pending>());
                assert!(::core::mem::align_of::<#state>() >= ::core::mem::align_of::<#pending>());
            }
            let #application = *self.as_ref().project_ref().#f_state;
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
            #input.as_ref(), #body.declared(), #body.scan(), #ingress, #turn.ranges,
        ))
    } else {
        quote!(#turn.chunked.resume::<#codec>(
            #input.as_ref(), #limits, #body.scan(), #ingress, #turn.ranges,
        ))
    };
    quote! {
        let mut #selected = #http::o3::mem::slot::raw::Vacant::new(
            &mut *#root.cast::<::core::mem::MaybeUninit<#layout>>(),
        ).assume_init();
        let #progress = {
            let #h1::session::raw::Input {
                body: #body, ingress: #ingress, #fields ..
            } = #selected.get_mut();
            #receive
        };
    }
}

fn buffered_inputs(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    direct: &crate::app::serve::flat::Flat,
    index: usize,
    item: &crate::app::serve::RouteSpec<'_, crate::app::serve::Mode<'_>>,
    request: &TokenStream,
    task: Option<crate::app::serve::Task<'_, '_>>,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let names = &context.plan.spec.state_generics;
    let request_state = names.local("__request_state");
    let state = &plan.state.name;
    let route = &item.entry.route;
    let tag = &plan.state.tag;
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
    let brand = names.lifetime("brand");
    let application = context.plan.spec.state.ty();
    let [
        input,
        turn,
        lifecycle,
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
    let f_state = crate::macros::tokens::local("state");
    let (_, _, proof) = plan.state.input_tags(index, item.empty_body());
    let (storage, mutable, call) = if let crate::app::serve::Mode::Duplex { family } = &item.mode {
        let family = family.index();
        (
            TokenStream::new(),
            TokenStream::new(),
            quote!(#h1::session::raw::resume_connect::<
                #family, _, _, _, #tag, _, _, _, #identity, #wire, _, _, #mode,
                #route, #application, Self,
            >(#selected, #progress, #input, #request_state, #turn, #lifecycle, #id,
                *#this.#f_state, 0 as #tag, #native)),
        )
    } else {
        let target = crate::app::serve::flat::destination(context.plan.spec);
        let flat = &direct.ty;
        let destination = match &item.mode {
            crate::app::serve::Mode::Stream { task } => {
                let task = crate::app::serve::Task::new(item, task);
                let slot = task.slot();
                if item.entry.method == crate::app::route::Method::Head {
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
            quote!(#h1::session::raw::resume_response::<
                #polled, _, _, _, _, #tag, _, _, _, #identity, #wire, _, _, #mode,
                #route, #application, _, _, #destination,
            >(#selected, #progress, #input, #request_state, #turn, #lifecycle, #id,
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
    let fixed_variant = format_ident!("InputFixed{index:04}");
    let chunked_variant = format_ident!("InputChunked{index:04}");
    quote! {
        #state::#fixed_variant { .. } => { #fixed },
        #state::#chunked_variant { .. } => { #chunked },
    }
}

fn task_work(
    paths: &Paths,
    names: &Generics,
    state: &syn::Ident,
    tag: &syn::Ident,
    variant: &syn::Ident,
    input_tag: &syn::Ident,
    schema: &TokenStream,
    fiber: &crate::app::serve::Fiber<'_>,
    fixed: bool,
) -> TokenStream {
    let request_state = names.local("__request_state");
    let h1 = &paths.h1;
    let http = &paths.http;
    let selected = names.local("__selected_input");
    let layout = Stage::Receiving(Phase::Open)
        .h1_product(paths, names, tag, schema, Some(&fiber.body), fixed)
        .layout;
    let [input, turn, lifecycle, native] = names.locals(["input", "turn", "lifecycle", "native"]);
    let extent = if fixed {
        quote!(::core::num::NonZero<usize>)
    } else {
        quote!(usize)
    };
    let frame = if fixed {
        quote!(#h1::wire::body::fixed::Fixed)
    } else {
        quote!(())
    };
    quote! {
        #state::#variant { .. } => return unsafe {
            let #selected = #http::o3::mem::slot::raw::Vacant::new(
                &mut *#request_state.cast::<::core::mem::MaybeUninit<#layout>>(),
            ).assume_init();
            #h1::session::raw::work_task::<
                #tag, #schema, #extent, #frame, _, _, _, _, _, _, _, _
            >(#selected, #input, #request_state, #turn, 0 as #tag, #input_tag, #lifecycle, #native)
        },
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
    let request_state = names.local("__request_state");
    let h1 = &paths.h1;
    let http = &paths.http;
    let selected = names.local("__selected_input");
    let route = task_plan.route();
    let app = context.plan.spec.state.ty();
    let core = &paths.core;
    let schema = quote!(<#route as #core::manifold::Route<#app>>::Request);
    let tag = &plan.state.tag;
    let variant = format_ident!("Finish{index:04}");
    let layout = Stage::Receiving(Phase::Finished)
        .h1_product(paths, names, tag, &schema, Some(&fiber_plan.body), false)
        .layout;
    let [input, turn, lifecycle, native, this, tasks] =
        names.locals(["input", "turn", "lifecycle", "native", "this", "tasks"]);
    let [f_tasks, f_quotas, f_makers, f_state, f_timer] =
        ["tasks", "quotas", "task_producers", "state", "timer"].map(crate::macros::tokens::local);
    let (count, quota) = crate::app::serve::flat::quota(task_plan.quota(), quote!(#this.#f_quotas));
    let destination = crate::app::serve::flat::destination(context.plan.spec);
    let slot = task_plan.slot();
    let maker_index = syn::Index::from(fiber_plan.slot);
    let future = &fiber_plan.future;
    quote! {
        #state::#variant { .. } => {
            let mut #this = self.project();
            let mut #tasks = #this.#f_tasks.as_mut().scope();
            unsafe {
                let #selected = #http::o3::mem::slot::raw::Vacant::new(
                    &mut *#request_state.cast::<::core::mem::MaybeUninit<#layout>>(),
                ).assume_init();
                #h1::session::raw::finish_task::<
                    #count, { ::core::primitive::u32::MAX as ::core::primitive::usize },
                    #tag, _, _, _, _, _, _, _, _, #schema, _, _, _, #future, _, _,
                    #destination<_, #slot>
                >(
                    #selected, #input, #request_state, #turn, #lifecycle, &mut #tasks, #quota,
                    &#this.#f_makers.#maker_index, *#this.#f_state, &*#this.#f_timer,
                    0 as #tag, #native,
                )
            }
        }
    }
}

fn task_input(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    index: usize,
    task: crate::app::serve::Task<'_, '_>,
    fiber: &crate::app::serve::Fiber<'_>,
    state: &syn::Ident,
    fixed: bool,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let request_state = names.local("__request_state");
    let http = &paths.http;
    let h1 = &paths.h1;
    let app = context.plan.spec.state.ty();
    let route = task.route();
    let request = task.route.entry.schema(paths, app, &names.lifetime("env"));
    let tag = &plan.state.tag;
    let state_type = &plan.state.ty;
    let phase = if fixed { "Fixed" } else { "Chunked" };
    let variant = format_ident!("Input{phase}{index:04}");
    let discarded = matches!(fiber.body, crate::app::inputs::Body::Discarded);
    let build = matches!(fiber.body, crate::app::inputs::Body::Json);
    let finished = matches!(
        fiber.body,
        crate::app::inputs::Body::Json | crate::app::inputs::Body::Contiguous
    );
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
    let [input, turn, lifecycle, native, this, pool] =
        names.locals(["input", "turn", "lifecycle", "native", "this", "tasks"]);
    let [f_tasks, f_quotas, f_makers, f_state, f_timer] =
        ["tasks", "quotas", "task_producers", "state", "timer"].map(crate::macros::tokens::local);
    let (count, quota) = crate::app::serve::flat::quota(task.quota(), quote!(#this.#f_quotas));
    let destination = crate::app::serve::flat::destination(context.plan.spec);
    let slot = task.slot();
    let maker = syn::Index::from(fiber.slot);
    let future = &fiber.future;
    let method = if discarded {
        format_ident!("resume_discarded_input")
    } else {
        format_ident!("resume_task_input")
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
    let build_arg = (!discarded).then(|| quote!(#build,));
    let work = (!discarded).then(|| {
        if build {
            let work = format_ident!("{tag}Work{phase}{index:04}");
            quote!(#work,)
        } else {
            quote!(0 as #tag,)
        }
    });
    let finished = (!discarded).then(|| {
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
                assert!(::core::mem::size_of::<#state_type>() >= ::core::mem::size_of::<#terminal>());
                assert!(::core::mem::align_of::<#state_type>() >= ::core::mem::align_of::<#terminal>());
                assert!(::core::mem::offset_of!(#layout, body) == ::core::mem::offset_of!(#terminal, body));
            }
            let mut #this = self.project();
            let mut #pool = #this.#f_tasks.as_mut().scope();
            unsafe {
                #select
                #h1::session::raw::#method::<
                    #build_arg #count, { ::core::primitive::u32::MAX as ::core::primitive::usize },
                    #tag, _, _, _, _, _, _, _, _, _, _, _, #request, _, _, _, #future, _, _,
                    #destination<_, #slot>
                >(
                    #selected, #progress, #input, #request_state, #turn, #lifecycle, &mut #pool, #quota,
                    &#this.#f_makers.#maker, *#this.#f_state, &*#this.#f_timer,
                    0 as #tag, #work #finished #native,
                )
            }
        }
    }
}

pub(super) fn cancel(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let h1 = &paths.h1;
    let http = &paths.http;
    let environment = names.lifetime("env");
    let app = context.plan.spec.state.ty();
    let state = &plan.state.name;
    let tag = &plan.state.tag;
    let [request, lifecycle, root, selected] =
        names.locals(["request", "lifecycle", "__request_root", "__selected"]);
    let mut arms = TokenStream::new();
    for (index, item) in plan
        .heads()
        .filter(|(_, item)| !item.entry.upgrade && !item.empty_body())
    {
        let schema = item.entry.schema(paths, app, &environment);
        let task = match &item.mode {
            crate::app::serve::Mode::Fiber { fiber, .. } => Some(fiber),
            _ => None,
        };
        let method = match task {
            Some(task) if matches!(task.body, crate::app::inputs::Body::Discarded) => {
                format_ident!("cancel_discarded")
            }
            Some(_) => format_ident!("cancel_received"),
            None => format_ident!("cancel_buffered"),
        };
        for (phase, stage, fixed) in item.h1_stages() {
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
            arms.extend(quote! {
                #state::#variant { .. } => unsafe {
                    let #selected = #http::o3::mem::slot::raw::Vacant::new(
                        &mut *#root.cast::<::core::mem::MaybeUninit<#layout>>(),
                    ).assume_init();
                    #h1::session::raw::#method(#selected, 0 as #tag, #lifecycle);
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
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    selection: &crate::app::serve::handle::head::Names,
    fresh: bool,
    arms: TokenStream,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let request_state = names.local("__request_state");
    let h1 = &paths.h1;
    let selector = &selection.head_plan;
    let tag = &plan.state.tag;
    let state = &plan.state.ty;
    let cold_tag = format_ident!("{tag}Unrouted");
    let cold = super::super::route::cold_type(paths, &plan.state.header);
    let pending = quote!(#h1::session::raw::Value<#tag, #cold>);
    let [
        turn,
        lifecycle,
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
            #h1::session::raw::receive_cold::<#tag, _, _, _, _, _, _, _, _>(
                #line, #request_state, #turn, #lifecycle, #id, #cold_tag, #native,
            )
        }
    } else {
        quote! {
            #h1::session::raw::receive_stored_cold::<#tag, _, _, _, _, _, _, _, _>(
                #line, #input, #request_state, #turn, #lifecycle, #id, #cold_tag, #native,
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
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    plan: &crate::app::serve::handle::H1Plan<'_, '_>,
    selection: &crate::app::serve::handle::head::Names,
    direct: &crate::app::serve::flat::Flat,
) -> [TokenStream; 3] {
    let names = &context.plan.spec.state_generics;
    let request_state = names.local("__request_state");
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let state = &plan.state.name;
    let state_type = &plan.state.ty;
    let tag = &plan.state.tag;
    let choice = &selection.head_route_ident;
    let application = context.plan.spec.state.ty();
    let environment = names.lifetime("env");
    let [params, captures, input, turn, lifecycle, clock, id, native] = names.locals([
        "params",
        "captures",
        "input",
        "turn",
        "lifecycle",
        "clock",
        "id",
        "native",
    ]);
    let mut patterns = ::std::collections::BTreeMap::new();
    for (selected, &operation) in context.plan.entries.iter().zip(&plan.operations) {
        let variant = &selected.prepared;
        let (_, pattern) = patterns
            .entry(operation)
            .or_insert((selected, TokenStream::new()));
        if !pattern.is_empty() {
            pattern.extend(quote!(|));
        }
        pattern.extend(quote!(#choice::#variant { captures: #captures, .. }));
    }
    let mut fresh = TokenStream::new();
    let mut retained = TokenStream::new();
    let mut stored = TokenStream::new();
    let mut receiving = TokenStream::new();
    for (index, (item, pattern)) in patterns {
        let request = item.entry.schema(paths, application, &environment);
        let line_type = super::super::route::line_type(paths, &request, item.entry);
        let params_value = if context.plan.spec.route_plan.has_params(index) {
            quote!(<<#request as #core::route::Schema>::RawParams
                as #core::route::Params>::from_match(#captures))
        } else {
            quote!(())
        };
        let [fresh_entry, retained_entry, stored_entry] =
            head_entries(paths, context, plan, index, item, &request, &line_type);
        fresh.extend(quote!(#pattern => { let #params = #params_value; #fresh_entry },));
        retained.extend(quote!(#pattern => { let #params = #params_value; #retained_entry },));
        let head = super::super::plan::State::head(index);
        stored.extend(quote!(#state::#head { .. } => { #stored_entry },));
        if item.entry.upgrade || item.empty_body() {
            continue;
        }
        match &item.mode {
            crate::app::serve::Mode::Sync => {
                receiving.extend(buffered_inputs(
                    paths, context, plan, direct, index, item, &request, None,
                ));
            }
            crate::app::serve::Mode::Stream { task } => {
                receiving.extend(buffered_inputs(
                    paths,
                    context,
                    plan,
                    direct,
                    index,
                    item,
                    &request,
                    Some(crate::app::serve::Task::new(item, task)),
                ));
            }
            crate::app::serve::Mode::Fiber { task, fiber } => {
                let task = crate::app::serve::Task::new(item, task);
                for (phase, stage, fixed) in item.h1_stages() {
                    if matches!(stage, Stage::Receiving(Phase::Finished)) {
                        receiving
                            .extend(task_finish(paths, context, plan, index, task, fiber, state));
                    } else if phase.starts_with("Work") {
                        let variant = format_ident!("{phase}{index:04}");
                        let input_phase = if fixed { "InputFixed" } else { "InputChunked" };
                        let input_tag = format_ident!("{tag}{input_phase}{index:04}");
                        receiving.extend(task_work(
                            paths, names, state, tag, &variant, &input_tag, &request, fiber, fixed,
                        ));
                    } else {
                        receiving.extend(task_input(
                            paths, context, plan, index, task, fiber, state, fixed,
                        ));
                    }
                }
            }
            crate::app::serve::Mode::Duplex { .. } => {
                receiving.extend(buffered_inputs(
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
                    assert!(::core::mem::size_of::<#state_type>() >= ::core::mem::size_of::<#layout>());
                    assert!(::core::mem::align_of::<#state_type>() >= ::core::mem::align_of::<#layout>());
                }
                unsafe { #h1::session::raw::resume_prefix::<#tag, _, _, _, Self>(
                    self, 0 as #tag, #input, #request_state, #turn, #lifecycle, #clock, #id, #native,
                ) }
            },
        }
    });
    let line = super::super::route::line_owner(paths);
    let line_layout = quote!(#h1::session::raw::Value<#tag, #line>);
    let cold = super::super::route::cold_type(paths, &plan.state.header);
    let cold_layout = quote!(#h1::session::raw::Value<#tag, #cold>);
    let dispatch = quote! {
        match unsafe { &mut *#request_state } {
            #state::Empty => #h1::session::drive::begin::<_, _, _, Self>(
                self, #input, unsafe { &mut *#request_state }, #turn, #lifecycle, #clock, #id, #native,
            ),
            #state::Line { .. } => {
                const {
                    assert!(::core::mem::size_of::<#state_type>() >= ::core::mem::size_of::<#line_layout>());
                    assert!(::core::mem::align_of::<#state_type>() >= ::core::mem::align_of::<#line_layout>());
                }
                unsafe { #h1::session::raw::resume_line::<#tag, _, _, _, Self>(
                    self, 0 as #tag, #input, #request_state, #turn, #lifecycle, #clock, #id, #native,
                ) }
            },
            #state::Unrouted { .. } => {
                const {
                    assert!(::core::mem::size_of::<#state_type>() >= ::core::mem::size_of::<#cold_layout>());
                    assert!(::core::mem::align_of::<#state_type>() >= ::core::mem::align_of::<#cold_layout>());
                }
                unsafe { #h1::session::raw::resume_cold::<#tag, _, _, _, _, _, _, _, _>(
                    #input, #request_state, #turn, #lifecycle, #id, 0 as #tag, #native,
                ) }
            },
            #prefix
            #stored
            #receiving
        }
    };
    [
        dispatch,
        select_head(paths, context, plan, selection, true, fresh),
        select_head(paths, context, plan, selection, false, retained),
    ]
}
