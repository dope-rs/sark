mod headers;
mod receive;

use proc_macro2::TokenStream;
use quote::quote;

use self::headers::{admission, response_storage, select_head};
use crate::{
    app::{
        inputs,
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
    let h1 = &paths.h1;
    let serve = quote!(#h1::session::serve);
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
    let this = names.ident("this");
    let impls = plan.heads().map(|(index, item, row)| {
        let route = &item.entry.route;
        let schema = &item.schema;
        let upgrade = item.entry.mode.is_upgrade();
        let line = route::line_type(paths, schema, item.entry);
        let head = route::projection(paths, schema, upgrade);
        let guard = handle::guard_type(&item.entry.guards).unwrap_or_else(|| quote!(()));
        let no_guard = item.entry.guards.is_empty();
        let method = if no_guard {
            quote!(())
        } else {
            quote!(&'static #core::http::method::Method)
        };
        let empty = item.is_bodyless();
        let [chunk, fixed] = &row.input;
        let [w_chunk, w_fixed] = &row.work;
        let fixed = if empty {
            quote!(())
        } else {
            quote!((#fixed, #w_fixed))
        };
        let phases = quote!(#fixed, (#chunk, #w_chunk));
        let query = if upgrade {
            quote!(#core::http::h1::head::line::Request<#in_wire>)
        } else {
            quote!(<<#schema as #core::route::Schema>::Query as
                #core::route::field::query::Fields<#schema>>::Input<
                    #core::http::h1::head::line::Request<#in_wire>,
                    #core::http::h1::head::line::Parts>)
        };
        let route_ty = quote!(#serve::Head<#env, 'd, #identity, #wire, #mode, #index>);
        let selected = quote!(<Self as #route_ty>);
        let origin_b = quote! {
            #origin: #serve::ReadHead<
                #l_input, #l_cursor, #l_fresh,
                Self::Schema, Self::Storage, Self::Line>,
            #origin::Head: #h1::session::Check<'d, Self::State, Self::Guard, Self::Method>
                + ::core::borrow::Borrow<Self::Input<#origin::Wire>>,
        };
        let mut accept = quote!(());
        let response = item.entry.method.response(paths);
        let mut output = quote!(#core::http::payload::response::dispatch::route::Mounted<(), { #response as u8 }>);
        let mut task_def = TokenStream::new();
        let execute = match &item.mode {
            Mode::Sync | Mode::Stream { .. } => {
                let task = match &item.mode {
                    Mode::Stream { task } =>
                        Some(Task::new(item, task)),
                    _ => None,
                };
                let (polled, reserve, quota, storage, gzip) =
                    response_storage(context, direct, item, task);
                let mutable = (!storage.is_empty()).then(|| quote!(mut));
                output = quote!(#core::http::payload::response::dispatch::route::Mounted<#route, { #response as u8 }>);
                quote! {
                    let #mutable #this = self.project();
                    #storage
                    parsed.dispatch::<
                        #polled, _, 0, false, #index, Self, _, #identity, #wire, #mode, _, _, _,
                        #phases, _, _,
                    >(framing, state, scope, message,
                        #serve::Resources { app: application, gzip: #gzip, stream: #reserve, quota: #quota },
                        native)
                }
            }
            Mode::Fiber { task, fiber: producer } => {
                let task = Task::new(item, task);
                let grant = names.lifetime("__start");
                let start = direct.start(paths, task, producer.slot);
                let task_ty = quote!(#serve::Task<#env, 'd, #identity, #wire, #mode, #index>);
                let build = matches!(producer.body, inputs::Body::Json);
                let buffered = &row.buffered;
                let buffer = if matches!(producer.body, inputs::Body::Discarded) {
                    quote!(())
                } else {
                    quote!(#core::body::credit::Single)
                };
                task_def = quote! {
                    impl<#params> #task_ty for #core_ty
                    where #bounds
                    {
                        type Buffer = #buffer;

                        fn try_start<#grant>(
                            self: ::core::pin::Pin<&mut Self>,
                            request: <#schema as #core::route::Own<'d>>::Ready,
                            id: #core::request::Id<'d>,
                            response: #h1::wire::response::Context,
                            active: #serve::Start<#grant, Self::Activity>,
                        ) -> #serve::Installed<#grant, 'd> {
                            #start
                        }
                    }
                };
                quote! {
                    <Self as #task_ty>::receive::<
                        #build, _, #phases, #buffered, _, _,
                    >(self, parsed, framing, state, scope, message, native)
                }
            }
            Mode::Duplex { family } if upgrade => {
                let family = family.index();
                accept = quote!(#h1::sark_ws::upgrade::request::Admission);
                quote! {
                    scope.upgrade::<#family, Self, #route, _, #wire, _>(
                        parsed, message, protocol, application, native,
                    )
                }
            }
            Mode::Duplex { family } => {
                let family = family.index();
                quote! {
                    parsed.dispatch::<
                        true, 0, #family, true, #index, Self, _, #identity, #wire, #mode, (), (), _,
                        #phases, _, _,
                    >(framing, state, scope, message,
                        #serve::Resources { app: application, gzip: (), stream: (), quota: [] },
                        native)
                }
            }
        };
        let f_state = local("state");
        let bind_app = (!matches!(item.mode, Mode::Fiber { .. }) || !no_guard)
            .then(|| quote!(let application = *self.as_ref().project_ref().#f_state;));
        let (permit, vacancy) = if upgrade {
            (quote!(admission), quote!(_))
        } else {
            (quote!(_), quote!(state))
        };
        let complete = admission(paths, item, &selected, &origin);
        quote! {
            #task_def
            impl<#params> #route_ty for #core_ty
            where
                #bounds
            {
                type Route = #route;
                type Schema = #schema;
                type Line = #line;
                type Storage = #head;
                type Admission = #accept;
                type State = #app;
                type Guard = #guard;
                type Method = #method;
                type Output = #output;
                type Input<#in_wire: #core::o3::buffer::raw::Source> = #query;
                const LIMIT: #h1::wire::body::Limit =
                    #h1::wire::body::Limit::new(<#route>::MAX_BODY, #empty);

                fn finish_head<#work, #l_input, #l_cursor: #l_input,
                    #l_fresh: #l_input, #out, #owner, #l_wire, #origin>(
                    self: ::core::pin::Pin<&mut Self>,
                    scanned: #serve::Scanned<'_, Self::Schema, Self::Admission, Self::Storage, #origin>,
                    #vacancy: <Self::Request as #h1::session::Request>::Empty<'_>,
                    turn: &mut #turn_ty,
                    lifecycle: &mut #mode,
                    native: #native,
                ) -> #result
                where 'd: #owner + #l_wire,
                    #origin_b
                {
                    let #serve::Scanned {
                        parsed,
                        permit: #permit,
                        head: #core::http::h1::head::request::Admitted { framing, connection, coding, .. },
                    } = scanned;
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
) -> [TokenStream; 3] {
    let [fresh, fast, receive] = receive::arms(paths, context, plan, direct);
    [
        fast,
        select_head(paths, context, select, fresh, methods),
        receive,
    ]
}
