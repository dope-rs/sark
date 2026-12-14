use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::serve::{
        self,
        handle::{
            self, head,
            task::{
                body::{Body, Phase},
                route,
            },
        },
    },
    macros::tokens,
    runtime::paths::Path,
};

pub(super) fn build(
    incoming: &syn::Ident,
    context: &handle::Context<'_, '_, '_>,
    parser: &head::Head,
    h3: &Path,
) -> TokenStream {
    let paths = context.paths;
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let [f_core, f_state] = ["core", "state"].map(tokens::local);
    let state = spec.state.ty();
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
        status,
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
        "__head_status",
    ]);
    let [rejected] = names.lives(["__h3_body_rejected"]);
    let mut entries = Vec::with_capacity(context.plan.entries.len());
    let mut rejects = false;
    let mut needed = false;
    let body = names.ident("__body");
    let phase = quote!(#core::body::admit::Start);
    let work = quote!(#h3::manifold::server::task::ingress::head::InputWork);
    for item in &context.plan.entries {
        let route = &item.entry.route;
        let schema = &item.schema;
        let admit = if matches!(item.mode, serve::Mode::Duplex { .. }) {
            quote!(#native.admitted(&mut #root, #boundary);)
        } else {
            rejects = true;
            let buffer = if matches!(item.mode, serve::Mode::Fiber { .. }) {
                quote!(<<#schema as #core::route::Own<
                    'd, (), ::core::convert::Infallible,
                >>::Codec as #core::body::flow::Codec<'d>>::Buffer)
            } else {
                quote!(<#schema as #core::route::Schema>::Body)
            };
            quote! {
                let #start = match #native.start::<#buffer, _>(
                    &mut #root, #length, <#route>::MAX_BODY, #buffers, #boundary,
                ) {
                    ::core::result::Result::Ok(#start) => #start,
                    ::core::result::Result::Err(#code) => break #rejected #code,
                };
            }
        };
        let guarded = if let Some(guard) = handle::guard_type(&item.entry.guards) {
            needed = true;
            let method = item.entry.method.http_token(paths);
            quote! {
                let mut #initial = ::core::mem::MaybeUninit::uninit();
                let #head = match #native.encoder(
                    #root.id(),
                    #root.method(),
                    #core::o3::mem::slot::Vacant::new(&mut #initial),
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
                        let #code = #native.error(#root.id(), #response);
                        return #root.vacant().reject_input(#code, #native);
                    }
                };
            }
        } else {
            TokenStream::new()
        };
        let init = match &item.mode {
            serve::Mode::Duplex { family } if !item.entry.mode.is_upgrade() => {
                needed = true;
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
                    #core::http::payload::response::status::Code::INTERNAL_SERVER_ERROR,
                    #native,
                )
            },
            serve::Mode::Fiber { .. } => {
                let open = Body::Receiving(Phase::Open).name(item);
                let finished = Body::Receiving(Phase::Finished).name(item);
                let [f_core, f_ids] = ["core", "ids"].map(tokens::local);
                let [id, fields, error] = names.idents(["__id", "__fields", "__error"]);
                let own =
                    quote!(<#schema as #core::route::Own<'d, (), ::core::convert::Infallible>>);
                quote! {
                    let #id = match self.#f_core.#f_ids.try_next() {
                        ::core::result::Result::Ok(#id) => #id,
                        ::core::result::Result::Err(_) => {
                            drop(#head);
                            return #root.vacant().reject_input(#h3::frame::ErrorCode::ExcessiveLoad, #native);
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
                    let #body = match #start {
                        #phase::Open(#start) => #incoming::#open(
                            #ledger.open::<#own::Codec, (), ::core::convert::Infallible>(#id, #start)
                                .product(#id, #fields),
                        ),
                        #phase::Finished(#start) => #incoming::#finished(
                            #ledger.finish::<#own::Codec, (), ::core::convert::Infallible>(#id, #start)
                                .product(#id, #fields),
                        ),
                    };
                    let _ = #root.wait(#body, #work::PollRequired);
                }
            }
            serve::Mode::Sync | serve::Mode::Stream { .. } => {
                needed |= matches!(item.mode, serve::Mode::Sync);
                let open = Body::Buffered(Phase::Open).name(item);
                let ready = route::ready(context, item, incoming, h3, quote!(#this));
                let codec = quote!(<#schema as #core::route::Schema>::Body, (), ::core::convert::Infallible);
                quote! {
                    match #start {
                        #phase::Open(#start) => {
                            let #body = #ledger.start::<#codec>(#start).product((), #head);
                            let _ = #root.wait(#incoming::#open(#body), #work::NeedInput);
                        }
                        #phase::Finished(#start) => {
                            let #body = #ledger.empty::<#codec>(#start);
                            #ready
                        }
                    }
                }
            }
        };
        entries.push(quote! {
            #admit
            #guarded
            #init
        });
    }
    let reject = quote! {
        #native.input_end(&#root, #boundary);
        #root.vacant().status(#status, #native);
    };
    let mut select = parser.parse(
        paths,
        spec,
        &context.plan.entries,
        true,
        Some((&entries, &reject)),
    );
    if rejects {
        select = quote! {
            let #status = #rejected: { #select };
            #root.vacant().reject_input(#status, #native);
        };
    }
    let state = needed.then(|| quote!(let #this = self.#f_core.#f_state;));
    quote!(#state #select)
}
