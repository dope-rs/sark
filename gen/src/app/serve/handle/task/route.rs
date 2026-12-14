use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{
        route,
        serve::{
            self, flat,
            handle::{
                self,
                task::body::{Body, Phase},
            },
        },
    },
    macros::tokens,
    runtime::paths::Path,
};

pub(super) fn ready(
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'_, serve::Mode<'_>>,
    incoming: &syn::Ident,
    h3: &Path,
    app: TokenStream,
) -> TokenStream {
    let spec = context.plan.spec;
    let [root, body, head, ledger, native] = spec
        .state_generics
        .idents(["__root", "__body", "__head", "__ledger", "__native"]);
    if matches!(item.mode, serve::Mode::Stream { .. }) {
        let ready = Body::Ready.name(item);
        quote! {
            let _ = #root.wait(
                #incoming::#ready(#body.product((), #head)),
                #h3::manifold::server::task::ingress::head::InputWork::PollRequired,
            );
        }
    } else {
        let route = &item.entry.route;
        let schema = &item.schema;
        let method = item.entry.method.response(context.paths);
        let state = spec.state.ty();
        quote! {
            #root.respond::<#route, #state, #schema, { #method as ::core::primitive::u8 }>(
                #head, #body, #app, #ledger, #native,
            );
        }
    }
}

fn dispatch(root: &syn::Ident, input: &syn::Ident, arms: TokenStream) -> TokenStream {
    quote! {
        let (#root, #input) = #root.into_parts();
        match #input { #arms }
    }
}

pub(super) fn h3_update(
    incoming: &syn::Ident,
    context: &handle::Context<'_, '_, '_>,
    h3: &Path,
) -> TokenStream {
    let core = &context.paths.core;
    let names = &context.plan.spec.state_generics;
    let [f_core, f_state] = ["core", "state"].map(tokens::local);
    let [
        root,
        input,
        ledger,
        native,
        source,
        bytes,
        boundary,
        prefix,
        body,
        head,
        error,
    ] = names.idents([
        "__root",
        "__input",
        "__ledger",
        "__native",
        "__source",
        "__bytes",
        "__boundary",
        "__prefix",
        "__body",
        "__head",
        "__error",
    ]);
    let mut arms = TokenStream::new();
    let mut ended = Vec::new();
    for item in &context.plan.entries {
        let task = matches!(item.mode, serve::Mode::Fiber { .. });
        let (open, finish, resume) = match item.mode {
            serve::Mode::Fiber { .. } => {
                let finished = Body::Receiving(Phase::Finished).name(item);
                ended.push(quote!(#incoming::#finished(_)));
                let store = quote! {
                    #root.received(#incoming::#finished(#body.product(#prefix, #head)),
                        #bytes, #boundary, #native);
                };
                (Body::Receiving(Phase::Open), quote!(try_close), store)
            }
            serve::Mode::Sync | serve::Mode::Stream { .. } => {
                if matches!(item.mode, serve::Mode::Stream { .. }) {
                    let ready = Body::Ready.name(item);
                    ended.push(quote!(#incoming::#ready(_)));
                }
                let complete = ready(context, item, incoming, h3, quote!(self.#f_core.#f_state));
                (Body::Buffered(Phase::Open), quote!(try_buffered), complete)
            }
            serve::Mode::Duplex { .. } => continue,
        };
        let open = open.name(item);
        arms.extend(quote! {
            #incoming::#open(mut #input) => {
                let mut #root = #root;
                let (#boundary, #bytes) = match #root.advance::<_, #task>(
                    #input.body(), #source, #ledger, #native,
                ) {
                    ::core::result::Result::Ok(#input) => #input,
                    ::core::result::Result::Err(#error) => return #root.failed(
                        #incoming::#open(#input), #error, #ledger, #native,
                    ),
                };
                if #boundary == #core::manifold::stream::Boundary::More {
                    return #root.received(#incoming::#open(#input), #bytes, #boundary, #native);
                }
                let (#prefix, #head, #body) = #input.into_parts();
                let #body = match #body.#finish() {
                    ::core::result::Result::Ok(#body) => #body,
                    ::core::result::Result::Err(#error) => {
                        let (#body, #error) = #error.into_parts();
                        return #root.end_error(#incoming::#open(#body.product(#prefix, #head)),
                            #error, #bytes.is_some(), #ledger, #native);
                    }
                };
                #resume
            }
        });
    }
    if !ended.is_empty() {
        arms.extend(quote! {
            #input @ (#(#ended)|*) => {
                let #bytes = #source.is_some();
                drop(#source);
                #root.end_error(#input, #core::body::Error::InputFinished, #bytes, #ledger, #native);
            }
        });
    }
    dispatch(&root, &input, arms)
}

pub(super) fn h3_poll(
    incoming: &syn::Ident,
    context: &handle::Context<'_, '_, '_>,
    h3: &Path,
    queued: &syn::Ident,
) -> TokenStream {
    let paths = context.paths;
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let state = spec.state.ty();
    let [root, input, ledger, native, budget, parent, this] = names.idents([
        "__root", "__input", "__ledger", "__native", "__budget", "__parent", "this",
    ]);
    let [f_core, f_state, f_tasks, f_quotas] =
        ["core", "state", "tasks", "quotas"].map(tokens::local);
    let mut arms = TokenStream::new();
    let mut waiting = Vec::new();
    for item in &context.plan.entries {
        let route = &item.entry.route;
        let schema = &item.schema;
        let (task, phase, maker) = match &item.mode {
            serve::Mode::Fiber { task, fiber } => (task, "Future", Some(fiber.slot)),
            serve::Mode::Duplex { .. } => continue,
            mode => {
                let open = Body::Buffered(Phase::Open).name(item);
                waiting.push(quote!(#incoming::#open(_)));
                let serve::Mode::Stream { task } = mode else {
                    continue;
                };
                if item.entry.method == route::Method::Head {
                    let ready = Body::Ready.name(item);
                    let method = item.entry.method.response(paths);
                    let [head, body] = names.idents(["__head", "__body"]);
                    arms.extend(quote! {
                        #incoming::#ready(#input) => {
                            let ((), #head, #body) = #input.into_parts();
                            #root.respond::<#route, #state, #schema, { #method as ::core::primitive::u8 }>(
                                #head, #body, self.as_ref().get_ref().#f_core.#f_state, #ledger, #native,
                            );
                            ::core::ops::ControlFlow::Break(())
                        }
                    });
                    continue;
                }
                (task, "Body", None)
            }
        };
        let task = serve::Task::new(item, task);
        let case = flat::case(queued, &task.phase(phase));
        let (count, quota) = flat::quota(task.quota(), quote!(#this.#f_quotas));
        let storage = quote! {
            #h3::manifold::server::run::Tasks::<_, _, #count> {
                scope: #fiber::task::Slot(#this.#f_tasks.reborrow()), quota: #quota,
                parent: #parent, tag: #case,
            }
        };
        if let Some(slot) = maker {
            let finished = Body::Receiving(Phase::Finished).name(item);
            let open = Body::Receiving(Phase::Open).name(item);
            let handler = super::handler(paths, &this, slot);
            let [id, part, evidence, error, value] =
                names.idents(["__id", "__part", "__evidence", "__error", "__value"]);
            let work = quote!(#h3::manifold::server::task::ingress::head::InputWork);
            let install = quote! {
                let #id = #input.get().prefix;
                let #value = #core::decode::State::request::<#schema, _, _, _, _>(
                    #input, #part, #ledger, &mut #evidence,
                );
                drop(#evidence);
                let #this = self.as_mut().project().#f_core.project();
                #root.install::<#schema, _, _, _, _, _, #count>(
                    #id, #value, #native, #storage, #handler,
                )
            };
            let wait = quote! {
                drop(#evidence);
                ::core::ops::ControlFlow::Continue(
                    #root.wait(#incoming::#open(#input), #work::NeedInput),
                )
            };
            for (variant, step, part, done) in [
                (open, quote!(poll_open), quote!(()), wait),
                (finished, quote!(step_closed), quote!(#part), install),
            ] {
                arms.extend(quote! {
                    #incoming::#variant(mut #input) => {
                        let mut #evidence = #native.evidence(#root.id());
                        match #core::body::flow::Codec::#step(
                            #input.body(), #ledger, &mut #evidence, #budget,
                        ) {
                            ::core::task::Poll::Ready(::core::result::Result::Ok(#part)) => { #done }
                            ::core::task::Poll::Pending => {
                                drop(#evidence);
                                ::core::ops::ControlFlow::Continue(
                                    #root.wait(#incoming::#variant(#input), #work::PollRequired),
                                )
                            }
                            ::core::task::Poll::Ready(::core::result::Result::Err(#error)) => {
                                drop(#evidence);
                                #root.step_error(#incoming::#variant(#input), #error, #ledger, #native);
                                ::core::ops::ControlFlow::Break(())
                            }
                        }
                    }
                });
            }
        } else {
            let ready = Body::Ready.name(item);
            arms.extend(quote! {
                #incoming::#ready(#input) => {
                    let #this = self.as_mut().project().#f_core.project();
                    #storage.open::<#route, #state, #schema, _, _, _>(
                        #root, #input, *#this.#f_state, #ledger, #native,
                    )
                }
            });
        }
    }
    if !waiting.is_empty() {
        arms.extend(quote! {
            #input @ (#(#waiting)|*) => ::core::ops::ControlFlow::Continue(
                #root.wait(#input, #h3::manifold::server::task::ingress::head::InputWork::NeedInput),
            ),
        });
    }
    dispatch(&root, &input, arms)
}
