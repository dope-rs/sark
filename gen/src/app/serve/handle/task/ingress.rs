use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{
        serve::{
            self,
            handle::{
                self, head,
                task::{
                    body::{Body, Phase, Stage},
                    route,
                },
            },
        },
        spec,
    },
    macros::tokens,
    runtime::paths::{Path, Paths},
};

pub(super) fn build(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    parser: &head::Head,
    h3: &Path,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let [root, native, boundary, this, code] =
        names.idents(["__root", "__native", "__boundary", "this", "__head_status"]);
    let [f_core, f_state] = ["core", "state"].map(tokens::local);
    let entries: Vec<_> = context
        .plan
        .entries
        .iter()
        .map(|item| h3_entry(paths, context, h3, item))
        .collect();
    let reject = quote! {
        if ::core::matches!(#boundary, #core::manifold::stream::Boundary::End) {
            #native.input_end(&#root);
        }
        #root.vacant().status(#code, #native);
    };
    let mut select = parser.parse(
        paths,
        spec,
        &context.plan.entries,
        true,
        Some((&entries, &reject)),
    );
    let [rejected, closed] = names.lives(["__h3_body_rejected", "__h3_head_closed"]);
    if context
        .plan
        .entries
        .iter()
        .any(|item| !matches!(item.mode, serve::Mode::Duplex { .. }))
    {
        select = quote! {
            let #code = #rejected: { #select };
            return #native.fail_start::<false, _>(#root, #code);
        };
    }
    if !context.plan.entries.is_empty() {
        select = quote! {
            let #code = #closed: { #select };
            #native.fail_start::<true, _>(#root, #code);
        };
    }
    let state = context
        .plan
        .entries
        .iter()
        .any(|item| {
            !item.entry.guards.is_empty()
                || matches!(
                    item.mode,
                    serve::Mode::Sync | serve::Mode::Stream { .. } | serve::Mode::Duplex { .. }
                )
        })
        .then(|| quote!(let #this = self.#f_core.#f_state;));
    quote!(#state #select)
}

fn h3_entry(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h3: &Path,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let state = spec.state.ty();
    let route = &item.entry.route;
    let schema = &item.schema;
    let method = item.entry.method.http_token(paths);
    let [
        root,
        ledger,
        buffers,
        native,
        head,
        length,
        boundary,
        this,
        start,
        initial,
        response,
        code,
    ] = names.idents([
        "__root",
        "__ledger",
        "__buffers",
        "__native",
        "__head",
        "__content_length",
        "__boundary",
        "this",
        "__start",
        "__initial",
        "__response",
        "__code",
    ]);
    let [rejected, closed] = names.lives(["__h3_body_rejected", "__h3_head_closed"]);
    let admit = (!matches!(item.mode, serve::Mode::Duplex { .. })).then(|| {
        let buffer = if item.kind == spec::Kind::Fiber {
            quote!(<<#schema as #core::route::Own<
                'd, (), ::core::convert::Infallible,
            >>::Codec as #core::body::flow::Codec<'d>>::Buffer)
        } else {
            quote!(<#schema as #core::route::Schema>::Body)
        };
        quote! {
            let #start = match #native.start::<#buffer, _>(
                &#root, #length, <#route>::MAX_BODY, #buffers, #boundary,
            ) {
                ::core::result::Result::Ok(#start) => #start,
                ::core::result::Result::Err(#code) => break #rejected #code,
            };
        }
    });
    let guarded = if let Some(guard) = handle::guard_type(&item.entry.guards) {
        quote! {
            let mut #initial = ::core::mem::MaybeUninit::uninit();
            let #head = match #native.encoder(
                #root.id(),
                #root.method(),
                #http::o3::mem::slot::Vacant::new(&mut #initial),
                #core::manifold::task::response::State::Complete(#core::life::Outcome::Rejected),
            ).admit::<#schema, #guard, #state>(#head, &#method, #this)
            {
                ::core::ops::ControlFlow::Continue(#head) =>
                    <<#schema as #core::route::Schema>::Head
                        as #core::request::Read<#schema>>::project(#head),
                ::core::ops::ControlFlow::Break(::core::result::Result::Ok(#response)) => {
                    return #root.vacant().guarded(#response, #native);
                }
                ::core::ops::ControlFlow::Break(::core::result::Result::Err(#response)) => {
                    let #code = #root.id();
                    let mut #root = #root.vacant();
                    #root.reserve();
                    let #code = #native.error(#code, #response);
                    return #root.reject_input(#code, #native);
                }
            };
        }
    } else {
        TokenStream::new()
    };
    let init = match &item.mode {
        serve::Mode::Duplex { family } if !item.entry.mode.is_upgrade() => {
            let family = family.index();
            quote! {
                #h3::manifold::server::run::Duplex::open::<#route, #state, #schema, _, #family, _, _>(
                    #root, #head, #length, #boundary, #this, #native, #buffers,
                )
            }
        }
        serve::Mode::Duplex { .. } => quote! {
            drop(#head);
            #root.vacant().status(
                #http::payload::response::status::Code::INTERNAL_SERVER_ERROR,
                #native,
            )
        },
        serve::Mode::Fiber { .. } => {
            let incoming = Body::name(spec);
            let open = Stage::Receiving(Phase::Open).name(item);
            let finished = Stage::Receiving(Phase::Finished).name(item);
            let [f_core, f_ids] = ["core", "ids"].map(tokens::local);
            let [id, fields, error] = names.idents(["__id", "__fields", "__error"]);
            let own = quote!(<#schema as #core::route::Own<'d, (), ::core::convert::Infallible>>);
            quote! {
                let #id = match self.#f_core.#f_ids.try_next() {
                    ::core::result::Result::Ok(#id) => #id,
                    ::core::result::Result::Err(_) => {
                        drop(#head);
                        let mut #root = #root.vacant();
                        #root.reserve();
                        return #root.reject_input(#h3::frame::ErrorCode::ExcessiveLoad, #native);
                    }
                };
                let #fields = match #own::fields(
                    <<#schema as #core::route::Schema>::Head
                        as #core::request::Projection<#schema>>::retain(#head), #id,
                ) {
                    ::core::result::Result::Ok(#fields) => #fields,
                    ::core::result::Result::Err(#error) => {
                        return #root.vacant().status(#own::reject(#error).status(), #native);
                    }
                };
                #root.open_task::<#own::Codec, _>(
                    #start, #fields, #id, #incoming::#open, #incoming::#finished, #ledger,
                )
            }
        }
        serve::Mode::Sync | serve::Mode::Stream { .. } => {
            let incoming = Body::name(spec);
            let method = item.entry.method.response(paths);
            let open = Stage::Buffered(Phase::Open).name(item);
            let ready = route::ready(spec, item, &incoming);
            quote! {
                #root.open_buffer::<#route, #state, #schema, { #method as ::core::primitive::u8 }>(
                    #start, #head, #incoming::#open, #ready, (#this, #ledger, #native),
                )
            }
        }
    };
    quote! {
        #admit
        if let ::core::result::Result::Err(#code) = #native.admitted(&#root, #boundary) {
            break #closed #code;
        }
        #guarded
        #init
    }
}
