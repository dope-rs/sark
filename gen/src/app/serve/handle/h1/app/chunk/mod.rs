mod headers;
mod receive;

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use self::headers::{admission, response_storage, select_head};
use crate::{
    app::{
        inputs,
        route::Method,
        serve::{
            Mode,
            flat::Flat,
            handle::{
                self, Context,
                h1::{plan::H1Plan, route},
                head,
            },
            task::Task,
        },
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) fn bindings(
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    direct: &Flat,
    params: &TokenStream,
    core_ty: &TokenStream,
    bounds: &TokenStream,
    [turn_ty, native, result]: [&TokenStream; 3],
) -> TokenStream {
    let paths = context.paths;
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let env = names.lifetime("env");
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
    let [origin, in_wire] = names.idents(["__H1_ORIGIN", "__H1_INPUT"]);
    let [work, l_input, l_cursor, l_fresh, out, owner, l_wire] = names.lives([
        "__work",
        "__head_input",
        "__head_cursor",
        "__head_fresh",
        "__output",
        "__native",
        "__native_wire",
    ]);
    let app = context.plan.spec.state.ty();
    let tag = &plan.state.tag;
    let this = names.ident("this");
    let impls = plan.heads().map(|(index, item)| {
        let route = &item.entry.route;
        let schema = &item.schema;
        let line = route::line_type(paths, schema, item.entry);
        let head = route::projection(paths, schema, item.entry.mode.is_upgrade());
        let guard = handle::guard_type(&item.entry.guards).unwrap_or_else(|| quote!(()));
        let no_guard = item.entry.guards.is_empty();
        let method = if no_guard {
            quote!(())
        } else {
            quote!(&'static #http::method::Method)
        };
        let empty = item.is_bodyless();
        let (fixed, chunked, proof) = plan.state.input_tags(index, empty);
        let chunked = if item.entry.mode.is_upgrade() {
            quote!(0 as #tag)
        } else {
            chunked
        };
        let query = if item.entry.mode.is_upgrade() {
            quote!(#http::h1::head::line::Request<#in_wire>)
        } else {
            quote!(<<#schema as #core::route::Schema>::Query as
                #core::route::field::query::Fields<#schema>>::Input<
                    #http::h1::head::line::Request<#in_wire>,
                    #http::h1::head::line::Parts>)
        };
        let selected = quote!(<Self as #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>>);
        let origin_b = quote! {
            #origin: #h1::session::raw::ReadHead<
                #l_input, #l_cursor, #l_fresh,
                Self::Schema, Self::Storage, Self::Line>,
            #origin::Head: #h1::session::Check<'d, Self::State, Self::Guard, Self::Method>
                + ::core::borrow::Borrow<Self::Input<#origin::Wire>>,
        };
        let mut accept = quote!(());
        let response = item.entry.method.response(paths);
        let mut output = quote!(#http::payload::response::dispatch::route::Mounted<(), { #response as u8 }>);
        let mut task_def = TokenStream::new();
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
                output = quote!(#http::payload::response::dispatch::route::Mounted<#route, { #response as u8 }>);
                quote! {
                    #proof
                    let #mutable #this = self.project();
                    #storage
                    unsafe { #h1::session::raw::Parsed::dispatch::<
                        #polled, #count, 0, false, #index, Self, _, #identity, #wire, #mode, _, _,
                    >(#h1::session::raw::Parsed { origin, end, fields, params, layout }, framing,
                        #h1::session::raw::RequestScope::new(state, turn, lifecycle),
                        #h1::session::raw::Message { response, exchange, id: () },
                        #h1::session::raw::Resources { app: application, gzip: #gzip, stream: #reserve, quota: #quota },
                        native) }
                }
            }
            Mode::Fiber { task, fiber: producer } => {
                let task = Task::new(item, task);
                let start = direct.start(paths, task, producer.slot);
                let build = matches!(producer.body, inputs::Body::Json);
                let buffer = &plan.state.inputs[index].open[0];
                let finished = format_ident!("{tag}FinishBuffered{index:04}");
                let root = &plan.state.ty;
                let work = if matches!(producer.body, inputs::Body::Discarded) {
                    quote!(const WORK: [(); 2] = [(); 2];)
                } else if build {
                    let fixed = if empty {
                        quote!(0 as #tag)
                    } else {
                        let fixed = format_ident!("{tag}WorkFixed{index:04}");
                        quote!(#fixed)
                    };
                    let chunked = format_ident!("{tag}WorkChunked{index:04}");
                    quote!(const WORK: [#tag; 2] = [#fixed, #chunked];)
                } else {
                    quote!(const WORK: [#tag; 2] = [0; 2];)
                };
                task_def = quote! {
                    // SAFETY: admission precedes construction, and the published key parks this task.
                    unsafe impl<#params>
                        #h1::session::raw::Task<#env, 'd, #identity, #wire, #mode, #index>
                        for #core_ty
                    where #bounds
                    {
                        type Buffer = #buffer;
                        #work
                        const BUFFERED_FINISH: #tag = #finished;

                        fn try_start(
                            self: ::core::pin::Pin<&mut Self>,
                            request: <#schema as #core::route::Own<'d>>::Ready,
                            id: #http::request::Id<'d>,
                            response: #h1::wire::response::Context,
                            active: &mut Self::Activity,
                        ) -> Result<(), #http::payload::fixed::Body<'d>> {
                            #start
                        }
                    }
                };
                quote! {
                    const { <#root>::__INPUT_LAYOUT };
                    unsafe { <Self as #h1::session::raw::Task<#env, 'd, #identity, #wire, #mode, #index>>::receive::<
                        #build, _,
                    >(self, #h1::session::raw::Parsed { origin, end, layout, params, fields }, framing,
                        #h1::session::raw::RequestScope::new(state, turn, lifecycle),
                        #h1::session::raw::Message { response, exchange, id: request_id },
                        native) }
                }
            }
            Mode::Duplex { family } if item.entry.mode.is_upgrade() => {
                let family = family.index();
                accept = quote!(#h1::sark_ws::upgrade::request::Admission);
                quote! {
                    unsafe {
                        #h1::session::raw::RequestScope::new(state, turn, lifecycle).upgrade::<
                            #family, Self, #route, _, #wire, _,
                        >(#h1::session::raw::Parsed { origin, end, fields, params, layout },
                          #h1::session::raw::Message { exchange, response, id: () },
                          protocol, application, native)
                    }
                }
            }
            Mode::Duplex { family } => {
                let family = family.index();
                quote! {
                    #proof
                    unsafe { #h1::session::raw::Parsed::dispatch::<
                        true, 0, #family, true, #index, Self, _, #identity, #wire, #mode, (), (),
                    >(#h1::session::raw::Parsed { origin, end, fields, params, layout }, framing,
                        #h1::session::raw::RequestScope::new(state, turn, lifecycle),
                        #h1::session::raw::Message { response, exchange, id: () },
                        #h1::session::raw::Resources { app: application, gzip: (), stream: (), quota: [] },
                        native) }
                }
            }
        };
        let f_state = local("state");
        let bind_app = (!matches!(item.mode, Mode::Fiber { .. }) || !no_guard)
            .then(|| quote!(let application = *self.as_ref().project_ref().#f_state;));
        let permit = if item.entry.mode.is_upgrade() { quote!(admission) } else { quote!(_) };
        let complete = admission(paths, item, &selected, &origin);
        quote! {
            #task_def
            impl<#params>
                #h1::session::raw::Head<#env, 'd, #identity, #wire, #mode, #index>
                for #core_ty
            where
                #bounds
            {
                type Route = #route;
                type Tag = #tag;
                type Schema = #schema;
                type Line = #line;
                type Storage = #head;
                type Admission = #accept;
                type State = #app;
                type Guard = #guard;
                type Method = #method;
                type Output = #output;
                type Input<#in_wire: #core::o3::buffer::raw::Source> = #query;
                const EMPTY_TAG: Self::Tag = 0 as #tag;
                const FIXED_TAG: Self::Tag = #fixed;
                const CHUNKED_TAG: Self::Tag = #chunked;
                const LIMIT: #h1::wire::body::Limit =
                    #h1::wire::body::Limit::new(<#route>::MAX_BODY, #empty);


                unsafe fn finish_head<#work, #l_input, #l_cursor: #l_input,
                    #l_fresh: #l_input, #out, #owner, #l_wire, #origin>(
                    self: ::core::pin::Pin<&mut Self>,
                    origin: #origin,
                    scanned: #h1::session::raw::Scanned<Self::Schema, Self::Admission>,
                    state: *mut Self::Request,
                    turn: &mut #turn_ty,
                    lifecycle: &mut #mode,
                    native: #native,
                ) -> #result
                where 'd: #owner + #l_wire,
                    #origin_b
                {
                    let #h1::session::raw::Scanned { end, fields, params, permit: #permit, head: accepted } = scanned;
                    #bind_app #complete #execute
                }
            }
        }
    });
    quote!(#(#impls)*)
}

pub(super) fn build(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    select: &head::Names,
    direct: &Flat,
    methods: &TokenStream,
) -> [TokenStream; 2] {
    let names = &context.plan.spec.state_generics;
    let root = names.ident("__request_state");
    let state = &plan.state.name;
    let [fresh, exact, receive] = receive::arms(paths, context, plan, direct);
    let [fast, general] = select_head(paths, context, select, [fresh, exact], methods);
    [
        quote! {
            if ::core::matches!(unsafe { &*#root }, #state::Empty) { #fast }
        },
        quote! {
            match unsafe { &mut *#root } {
                #state::Empty => { #general }
                #receive
            }
        },
    ]
}
