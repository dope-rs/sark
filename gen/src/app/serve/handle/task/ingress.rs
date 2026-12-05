use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{
        serve::{
            self,
            handle::{
                self, head,
                task::body::{self, Body, Phase, Stage},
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
    let http = &paths.http;
    let [loan, scope] = names.lives(["__loan", "__scope"]);
    let [origin, observer, deadline, buffer, identity] = names.idents([
        "__Origin",
        "__Observer",
        "__Deadline",
        "__Buffer",
        "__H3_ID",
    ]);
    let [
        root,
        input,
        ledger,
        segments,
        native,
        head,
        boundary,
        limit,
        this,
        code,
    ] = names.locals([
        "__root",
        "__input",
        "__ledger",
        "__segments",
        "__native",
        "__head",
        "__boundary",
        "__limit",
        "this",
        "__head_status",
    ]);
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
        #root.vacant(#input.into_vacant()).status(#code, #native);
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
            return #native.fail_start::<false, _>(#root, #input, #code);
        };
    }
    if !context.plan.entries.is_empty() {
        select = quote! {
            let #code = #closed: { #select };
            #native.fail_start::<true, _>(#root, #input, #code);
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
    quote! {
        fn h3_begin<#loan, #scope, #origin, #observer, #deadline, #buffer>(
            &self,
            #head: #http::field::metadata::section::state::RetainedHead<
                <Self::Plan as #http::field::metadata::section::Policy>::Block,
                #http::field::metadata::section::state::Selected<Self::Plan>,
                #http::field::metadata::block::Plan,
            >,
            #root: #h3::manifold::server::raw::Input<
                #loan, 'd, Self, #observer::Retention, #origin, #identity,
            >,
            #input: #core::body::credit::raw::Loan<
                &#loan mut ::core::mem::MaybeUninit<Self::Incoming>, #origin,
            >,
            #ledger: &mut #core::body::credit::raw::Ledger<'_, #origin>,
            #segments: &#core::o3::buffer::segments::raw::Header<
                #core::o3::buffer::storage::NonEmpty<
                    #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                >,
            >,
            #native: &mut #h3::manifold::server::task::ingress::head::Head<
                '_, #scope, 'd, Self, #observer, #deadline, #buffer, #identity,
            >,
            #limit: usize,
            #boundary: #core::manifold::stream::Boundary,
        )
        where
            Self: #loan,
            #origin: #core::body::credit::Origin,
            #observer: #core::life::Mode<
                    #h3::dope_quic::conn::id::Handle<#h3::dope_quic::conn::id::Driver<'d>, #identity>,
                    #h3::dope_quic::wire::stream::Id,
                > + #h3::manifold::server::failure::Sink<
                    #h3::dope_quic::conn::id::Handle<#h3::dope_quic::conn::id::Driver<'d>, #identity>,
                >,
            #observer::Retention: #h3::dope_quic::stream::release::Mode,
            #deadline: #h3::manifold::server::deadline::State<'d>,
            #buffer: #h3::dope_quic::stream::Recv,
        {
            #state
            #select
        }
    }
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
    let schema = item.entry.schema(paths, state, &names.lifetime("env"));
    let method = item.entry.method.http_token(paths);
    let [
        root,
        input,
        ledger,
        segments,
        native,
        head,
        length,
        boundary,
        limit,
        this,
        start,
        initial,
        response,
        code,
    ] = names.locals([
        "__root",
        "__input",
        "__ledger",
        "__segments",
        "__native",
        "__head",
        "__content_length",
        "__boundary",
        "__limit",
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
            >>::Codec as #core::body::flow::raw::Codec<'d>>::Buffer)
        } else {
            quote!(<#schema as #core::route::Schema>::Body)
        };
        quote! {
            let #start = match #native.start::<#buffer, _>(
                &#root, #length, <#route>::MAX_BODY, #limit, #boundary,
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
                #http::o3::mem::slot::raw::Vacant::new(&mut #initial),
                #core::manifold::task::response::State::Complete(#core::life::Outcome::Rejected),
            ).admit::<#schema, #guard, #state>(#head, &#method, #this)
            {
                ::core::ops::ControlFlow::Continue(#head) =>
                    <<#schema as #core::route::Schema>::Head
                        as #core::request::Read<#schema>>::project(#head),
                ::core::ops::ControlFlow::Break(::core::result::Result::Ok(#response)) => {
                    return #root.vacant(#input.into_vacant()).guarded(#response, #native);
                }
                ::core::ops::ControlFlow::Break(::core::result::Result::Err(#response)) => {
                    let #code = #root.id();
                    let mut #root = #root.vacant(#input.into_vacant());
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
                #h3::manifold::server::raw::Duplex::open::<#route, #state, #schema, _, _, _, #family, Self, _, _, _>(
                    #root, #input, #head, #length, #boundary, #this, #native, #segments,
                )
            }
        }
        serve::Mode::Duplex { .. } => quote! {
            drop(#head);
            #root.vacant(#input.into_vacant()).status(
                #http::payload::response::status::Code::INTERNAL_SERVER_ERROR,
                #native,
            )
        },
        _ if item.kind == spec::Kind::Fiber => {
            let raw = Body::raw(spec);
            let open = body::tag(&Stage::Receiving(Phase::Open).name(item));
            let finished = body::tag(&Stage::Receiving(Phase::Finished).name(item));
            let [f_core, f_ids] = ["core", "ids"].map(tokens::local);
            let [vacant, id, fields, owner, error, built, result] = names.locals([
                "__vacant",
                "__id",
                "__fields",
                "__owner",
                "__error",
                "__initialized",
                "__result",
            ]);
            let layout = Stage::Receiving(Phase::Open)
                .product(paths, spec, item)
                .layout;
            let own = quote!(<#schema as #core::route::Own<'d, (), ::core::convert::Infallible>>);
            quote! {
                const { <Self::Incoming>::__LAYOUT };
                let mut #vacant = #input.into_vacant();
                let #id = match self.#f_core.#f_ids.try_next() {
                    ::core::result::Result::Ok(#id) => #id,
                    ::core::result::Result::Err(_) => {
                        drop(#head);
                        let mut #root = #root.vacant(#vacant);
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
                        return #root.vacant(#vacant).status(#own::reject(#error).status(), #native);
                    }
                };
                let #built = {
                    let #result = unsafe { <#layout>::initialize(
                        &mut #vacant, #fields, #id, #start, [#raw::#open, #raw::#finished],
                    ) };
                    match #result {
                        ::core::result::Result::Ok(::core::ops::ControlFlow::Continue(#owner)) => {
                            drop(#owner.into_uninit());
                            ::core::result::Result::Ok(())
                        }
                        ::core::result::Result::Ok(::core::ops::ControlFlow::Break(#owner)) => {
                            drop(#owner.into_uninit());
                            ::core::result::Result::Ok(())
                        }
                        ::core::result::Result::Err(#error) => ::core::result::Result::Err(#error),
                    }
                };
                if let ::core::result::Result::Err(#error) = #built {
                    return #root.vacant(#vacant).status(#error.status(), #native);
                }
                let #input = unsafe { #vacant.assume_init() };
                let _ = #root.wait::<true>(
                    #input, #h3::manifold::server::task::ingress::head::InputWork::PollRequired,
                );
            }
        }
        _ => {
            let raw = Body::raw(spec);
            let open = body::tag(&Stage::Buffered(Phase::Open).name(item));
            let stream = item.kind == spec::Kind::Stream;
            let ready = if item.kind == spec::Kind::Stream {
                body::tag(&Stage::Ready.name(item))
            } else {
                open.clone()
            };
            quote! {
                const { <Self::Incoming>::__LAYOUT };
                unsafe {
                    #root.open_buffer::<#stream, #route, #state, #schema, _, _, _, _>(
                        #input, #start, #head, [#raw::#open, #raw::#ready],
                        #this, #ledger, #native,
                    )
                }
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
