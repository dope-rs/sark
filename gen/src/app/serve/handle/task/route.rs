use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{
        route,
        serve::{
            self, flat,
            handle::{
                self,
                task::body::{Body, Phase, Stage},
            },
        },
        spec,
    },
    macros::tokens,
    runtime::paths::{Path, Paths},
};

pub(super) fn ready(
    spec: &spec::Spec,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
    incoming: &syn::Ident,
) -> TokenStream {
    if item.kind == spec::Kind::Stream {
        let value = spec.state_generics.ident("__value");
        let ready = Stage::Ready.name(item);
        quote!(|#value| ::core::result::Result::Ok(#incoming::#ready(#value)))
    } else {
        quote!(::core::result::Result::Err)
    }
}

fn dispatch(root: &syn::Ident, input: &syn::Ident, arms: TokenStream) -> TokenStream {
    quote! {
        let (#root, #input) = #root.into_parts();
        match #input { #arms }
    }
}

pub(super) fn h3_update(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    data: bool,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let incoming = Body::name(spec);
    let state = spec.state.ty();
    let [f_core, f_state] = ["core", "state"].map(tokens::local);
    let [root, input, ledger, native, source, buffers] = names.idents([
        "__root",
        "__input",
        "__ledger",
        "__native",
        "__source",
        "__buffers",
    ]);
    let (task, buffer, extra, late) = if data {
        (
            quote!(push_task),
            quote!(push_buffer),
            quote!(#source, #buffers,),
            quote! {
                drop(#source);
                #root.late_data(#input, #ledger, #native);
            },
        )
    } else {
        (
            quote!(finish_task),
            quote!(finish_body),
            TokenStream::new(),
            quote! {
                #root.end_error(#input, #ledger, #native, #core::body::Error::InputFinished);
            },
        )
    };
    let mut arms = TokenStream::new();
    let mut ended = Vec::new();
    for item in &context.plan.entries {
        let schema = &item.schema;
        match item.kind {
            spec::Kind::Fiber => {
                let open = Stage::Receiving(Phase::Open).name(item);
                let finished = Stage::Receiving(Phase::Finished).name(item);
                let own =
                    quote!(<#schema as #core::route::Own<'d, (), ::core::convert::Infallible>>);
                arms.extend(quote! {
                    #incoming::#open(#input) => #root.#task::<#own::Codec, _>(
                        #input, #incoming::#open, #incoming::#finished,
                        (#ledger, #native), #extra
                    ),
                });
                ended.push(quote!(#incoming::#finished(_)));
            }
            spec::Kind::Sync | spec::Kind::Stream => {
                let route = &item.entry.route;
                let method = item.entry.method.response(paths);
                let open = Stage::Buffered(Phase::Open).name(item);
                let ready = ready(spec, item, &incoming);
                arms.extend(quote! {
                    #incoming::#open(#input) => #root.#buffer::<
                        #route, #state, #schema, { #method as ::core::primitive::u8 },
                    >(
                        #input, #incoming::#open, #ready,
                        (self.#f_core.#f_state, #ledger, #native), #extra
                    ),
                });
                if item.kind == spec::Kind::Stream {
                    let ready = Stage::Ready.name(item);
                    ended.push(quote!(#incoming::#ready(_)));
                }
            }
            spec::Kind::Duplex => {}
        }
    }
    if !ended.is_empty() {
        arms.extend(quote! { #input @ (#(#ended)|*) => { #late } });
    }
    dispatch(&root, &input, arms)
}

pub(super) fn h3_poll(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h3: &Path,
    queued: &syn::Ident,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let incoming = Body::name(spec);
    let [root, input, ledger, native, budget, parent, this] = names.idents([
        "__root", "__input", "__ledger", "__native", "__budget", "__parent", "this",
    ]);
    let [f_core, f_state, f_tasks, f_quotas] =
        ["core", "state", "tasks", "quotas"].map(tokens::local);
    let mut arms = TokenStream::new();
    let mut waiting = Vec::new();
    for item in &context.plan.entries {
        if let serve::Mode::Fiber { task, fiber: kind } = &item.mode {
            let schema = &item.schema;
            let codec =
                quote!(<#schema as #core::route::Own<'d, (), ::core::convert::Infallible>>::Codec);
            let finished = Stage::Receiving(Phase::Finished).name(item);
            let open = Stage::Receiving(Phase::Open).name(item);
            let task = serve::Task::new(item, task);
            let case = flat::case(queued, &task.phase("Future"));
            let handler = super::handler(paths, &this, kind.slot);
            let (count, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
            arms.extend(quote! {
                #incoming::#open(#input) => #root.poll_open::<#codec, _>(
                    #input, #incoming::#open, #ledger, #native, #budget,
                ),
                #incoming::#finished(#input) => {
                    let #this = self.as_mut().project().#f_core.project();
                    #root.poll_task::<#schema, _, _, _, _, _, #count>(
                        #input, #incoming::#finished, (#ledger, #native), #budget,
                        #h3::manifold::server::run::Tasks {
                            scope: #this.#f_tasks.reborrow(), quota: #quota,
                            parent: #parent.into(), tag: #case::Value,
                        },
                        #handler,
                    )
                }
            });
        } else if matches!(item.kind, spec::Kind::Sync | spec::Kind::Stream) {
            let open = Stage::Buffered(Phase::Open).name(item);
            waiting.push(quote!(#incoming::#open(_)));
            if let serve::Mode::Stream { task } = &item.mode {
                let state = spec.state.ty();
                let route = &item.entry.route;
                let schema = &item.schema;
                let ready = Stage::Ready.name(item);
                let method = item.entry.method.response(paths);
                let invoke = if item.entry.method == route::Method::Head {
                    quote! {
                        #root.respond::<#route, #state, #schema, { #method as ::core::primitive::u8 }>(
                            #input, self.as_ref().get_ref().#f_core.#f_state, #ledger, #native,
                        );
                        ::core::ops::ControlFlow::Break(())
                    }
                } else {
                    let task = serve::Task::new(item, task);
                    let case = flat::case(queued, &task.phase("Body"));
                    let (count, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
                    let storage = names.ident("__storage");
                    quote! {
                        let #this = self.as_mut().project().#f_core.project();
                        let #storage = #h3::manifold::server::run::Tasks::<_, _, _, #count> {
                            scope: #this.#f_tasks.reborrow(), quota: #quota,
                            parent: #parent.into(), tag: #case::Value,
                        };
                        #storage.open::<#route, #state, #schema, _, _>(
                            #root, #input, *#this.#f_state, #ledger, #native,
                        )
                    }
                };
                arms.extend(quote! {
                    #incoming::#ready(#input) => { #invoke }
                });
            }
        }
    }
    if !waiting.is_empty() {
        arms.extend(quote! {
            #input @ (#(#waiting)|*) => ::core::ops::ControlFlow::Continue(
                #root.wait::<true>(#input, #h3::manifold::server::task::ingress::head::InputWork::NeedInput),
            ),
        });
    }
    dispatch(&root, &input, arms)
}
