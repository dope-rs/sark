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
    let env = &context.plan.env;
    let [identity, mode, wire] = names.idents(["__ID", "__M", "__W"]);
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
    let policy = head::policy_ty(context.plan.spec, &plan.source.entries);
    let this = names.ident("this");
    let impls = plan.heads().map(|(index, item, row)| {
        let route = &item.entry.route;
        let schema = &item.schema;
        let upgrade = item.entry.mode.is_upgrade();
        let (line, binding) = route::input(paths, schema, item.entry, &policy, index);
        let head = route::projection(paths, schema, upgrade);
        let guard = handle::guard_type(&item.entry.guards).unwrap_or_else(|| quote!(()));
        let no_guard = item.entry.guards.is_empty();
        let empty = item.is_bodyless();
        let [chunk, fixed] = &row.input;
        let [w_chunk, w_fixed] = &row.work;
        let fixed = if empty {
            quote!(())
        } else {
            quote!((#fixed, #w_fixed))
        };
        let phases = quote!(#fixed, (#chunk, #w_chunk));
        let route_ty = quote!(#serve::Head<#env, 'd, #identity, #wire, #mode, #index>);
        let selected = quote!(<Self as #route_ty>);
        let mut accept = quote!(Self::Output);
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
                    scope.upgrade::<#family, Self::Binding, Self, #route, _, #wire, _>(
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
        let admitted = quote!(#core::http::h1::head::request::Admitted);
        let complete = admission(paths, item, &selected, &guard);
        quote! {
            #task_def
            impl<#params> #route_ty for #core_ty
            where
                #bounds
            {
                type Route = #route;
                type Schema = #schema;
                type Queries = #policy;
                type Binding = #binding;
                type Line = #line;
                type Storage = #head;
                type Admission = #accept;
                type State = #app;
                type Output = #output;
                const LIMIT: #h1::wire::body::Limit =
                    #h1::wire::body::Limit::new(<#route>::MAX_BODY, #empty);

                fn serve<#work, #l_input, #l_cursor: #l_input,
                    #l_fresh: #l_input, #out, #owner, #l_wire>(
                    self: ::core::pin::Pin<&mut Self>,
                    parsed: #serve::Parsed<'_,
                        #core::http::h1::head::line::Request<&#l_input mut
                            #core::o3::buffer::bytes::window::Cursor<#l_cursor, #l_fresh, { #h1::wire::recv::BODY_CAPACITY }>>,
                        <#schema as #core::request::Fields>::RawHeaders, <#schema as #core::route::Schema>::RawParams,
                        <Self::Storage as #core::request::Read<#schema>>::Layout>,
                    #admitted { framing, connection, coding, .. }: #admitted<()>,
                    #permit: Self::Admission,
                    #vacancy: <Self::Request as #h1::session::Request>::Empty<'_>,
                    (turn, lifecycle): (&mut #turn_ty, &mut #mode),
                    native: #native,
                ) -> #result
                where 'd: #owner + #l_wire,
                {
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
    let [fresh, fast, receive] = receive::arms(paths, context, plan, direct);
    [
        select_head(paths, context, select, [fresh, fast], methods),
        receive,
    ]
}
