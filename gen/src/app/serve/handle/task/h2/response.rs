use crate::{
    app::serve::{
        self,
        handle::{
            self,
            task::{
                h2::{Input, request::response_storage, select, streams},
                handler,
            },
        },
    },
    macros::tokens::local,
    runtime::paths::{Path, Paths},
};
use proc_macro2::TokenStream;
use quote::quote;
use std::iter;

pub(super) fn task_events(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
    def: &Input<'_>,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let [router, current] = names.idents(["__http_router", "__current"]);
    let turn = quote!(#current.turn);
    let core = &paths.core;
    let phase = &def.phase;
    let lanes = super::lanes(h2);
    let [value, data, boundary] = names.idents(["__value", "__data", "__boundary"]);
    let input = quote!(#current.row);
    let ledger = quote!(#current.ledger);
    let conn = quote!(#current.native);
    let [this, storage] = names.idents(["this", "__storage"]);
    let count = names.ident("__DATA");
    let quotas = super::quotas(context.plan.quotas.len(), &this);
    let origin = names.ident("__Origin");
    let incoming = quote!(<Self::Incoming<#origin> as #h2::server::task::run::Incoming<'d>>);
    let mut arms = TokenStream::new();
    let mut outputs = quote!(#phase::Status(_) | #phase::Head(_) | #phase::Body(..));
    if def.end {
        outputs.extend(quote!(| #phase::End));
    }
    if def.task {
        outputs.extend(quote!(| #phase::Task));
    }
    for plan in &def.routes {
        let item = plan.item;
        if let Some((fixed, ..)) = &plan.fixed {
            outputs.extend(quote!(| #phase::#fixed(..)));
        }
        let route = (&plan.open, &plan.done, &plan.head, &plan.codec, true);
        let guarded = plan
            .guard
            .iter()
            .map(|guard| (&guard.open, &guard.done, &guard.head, &plan.buffer, false));
        for (open, done, head, codec, admitted) in iter::once(route).chain(guarded) {
            let project = select(phase, open, &value);
            let Some(done) = done else {
                arms.extend(quote! {
                    #phase::#open(_) => {
                        #h2::server::response::opening::Duplex::<#head,#h2::conn::event::Buf<'d>>::receive::<_,_,_,_,#count>(
                            #input, #project, #data, #boundary, #conn, #turn.owner, #turn.mode,
                        );
                    }
                });
                continue;
            };
            if admitted && let serve::Mode::Fiber { task, fiber } = &item.mode {
                let schema = &item.schema;
                let (case, quota) = serve::Task::new(item, task).future(spec);
                let handler = handler(paths, &this, fiber.slot);
                let key = quote!(#input.key());
                let streams = streams(
                    paths,
                    [&router, &this, &storage],
                    &turn,
                    key,
                    &case,
                    &quotas,
                    None,
                );
                arms.extend(quote! {
                    #phase::#open(_) => {
                        #streams
                        return #storage.consume::<_, #schema, _, _, _, _, _, #quota, #count>(
                            #current, (#project, #project), #phase::#done, #data, #boundary, #handler,
                        );
                    }
                    #phase::#done(_) => {
                        #streams
                        #storage.closed::<_,_,_,#count>(#input,#data,#boundary,#ledger,#conn,#turn.mode);
                    }
                });
                continue;
            }
            let finished = if admitted {
                quote!(#incoming::output::<_, _, #lanes, #count, false>(
                    #input, #data, #boundary, #turn.owner, #turn.mode,
                );)
            } else {
                quote!(#incoming::finished::<_, _, _, _, _, #lanes, true, #count>(
                    #input, #data, #boundary, #ledger, #conn, #turn.owner, #turn.mode,
                );)
            };
            arms.extend(quote! {
                #phase::#open(_) => {
                    #incoming::receive::<_, _, #codec, #head, #lanes, true, #count, #admitted>(
                        #current, #project, #project, #phase::#done, #data, #boundary,
                    );
                }
                #phase::#done(_) => { #finished }
            });
        }
    }
    if let Some(session) = &def.duplex {
        arms.extend(quote! {
            #phase::Duplex(_) => {
                #h2::server::response::active::DuplexState::<#session>::receive::<_,_,_,_,#count>(
                    #input, #data, #boundary, #conn, #turn.owner, #turn.mode,
                );
            }
        });
    }
    quote! {
        match #input.get() {
            #arms
            #outputs => #incoming::output::<_, _, #lanes, #count, true>(
                #input, #data, #boundary, #turn.owner, #turn.mode,
            ),
        }
        #core::manifold::schedule::ControlTurn::idle()
    }
}

pub(super) fn task_response(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
    def: &Input<'_>,
    queued: &TokenStream,
    ctor: &TokenStream,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let [router, turn] = names.idents(["__http_router", "__turn"]);
    let core = &paths.core;
    let fiber = &paths.fiber;
    let state = spec.state.ty();
    let identity = names.ident("__ID");
    let phase = &def.phase;
    let lanes = super::lanes(h2);
    let [row, this, storage, origin] = names.idents(["__input", "this", "__storage", "__Origin"]);
    let [conn, value, vacant, id] = names.idents(["__connection", "__value", "__vacant", "__id"]);
    let duplex = context.plan.duplex.ty(paths, true);
    let [f_state, f_tasks] = ["state", "tasks"].map(local);
    let quotas = super::quotas(context.plan.quotas.len(), &this);
    let scope = quote!(#fiber::task::Slot(#this.#f_tasks.reborrow()));
    let (out_p, out_e) = if def.end || !context.exec.fibers().is_empty() {
        (
            quote!(let #this=#router.core.as_mut().project();),
            quote!(::core::ops::ControlFlow::Continue((#scope, #quotas, &mut *#router.registry, &mut *#router.index))),
        )
    } else {
        (
            TokenStream::new(),
            quote!(::core::ops::ControlFlow::<_,::core::convert::Infallible>::Break(#core::life::Outcome::Completed)),
        )
    };
    let output = quote!(#h2::server::task::response::Output);
    let stage = quote!(#core::o3::depot::map::keyed::exact::phase);
    let idle = quote!(#core::manifold::schedule::ControlTurn::idle().apply(#row));
    let admit = quote! {
        if !#conn.protocol().is_idle() {
            return #core::manifold::schedule::ControlTurn::blocked(#h2::conn::DataBlock::Egress).apply(#row);
        }
    };
    let mut arms = TokenStream::new();
    for (case, plan) in def.routes.iter().enumerate() {
        let item = plan.item;
        let schema = &item.schema;
        let open = &plan.open;
        let route = &item.entry.route;
        if let Some(guard) = &plan.guard {
            let open = &guard.open;
            let done = guard.done.iter();
            arms.extend(quote!(#phase::#open(_) #(| #phase::#done(_))* => { #idle }));
        }
        match &item.mode {
            serve::Mode::Sync | serve::Mode::Stream { .. } => {
                let Some(done) = &plan.done else {
                    unreachable!("ready")
                };
                let source =
                    response_storage(context, item, &quote!(#vacant.key()), &this, &storage);
                let method = item.entry.method.response(paths);
                arms.extend(quote! {
                    #phase::#open(_) => { #idle }
                    #phase::#done(_) => {
                        #admit
                        let (#phase::#done(#value), #vacant) = #row.take() else {
                            ::core::unreachable!("ready")
                        };
                        #source
                        <Self as #h2::server::task::run::Select<'d, #identity, #lanes>>::respond::<
                            #route, #state, #origin, _, _, { #method as ::core::primitive::u8 },
                        >(#vacant, #value, #conn, #this, #storage, #turn)
                    }
                });
            }
            serve::Mode::Fiber { .. } => {
                let Some(done) = &plan.done else {
                    unreachable!("build")
                };
                arms.extend(quote!(#phase::#open(_) | #phase::#done(_) => { #idle }));
                if let Some((fixed, reply, _)) = &plan.fixed {
                    arms.extend(quote! {
                        #phase::#fixed(..) => {
                            #admit
                            let (#phase::#fixed(#id, #value), #vacant) = #row.take() else {
                                ::core::unreachable!("fixed")
                            };
                            #output::<'_, 'd, _, #lanes, #stage::Vacant, true, false>::complete::<#identity, _, #route, #reply>(
                                #vacant, #id, #value, #conn.egress(), #turn,
                            )
                        }
                    });
                }
            }
            serve::Mode::Duplex { family } => {
                let family = family.index();
                let head = &plan.head;
                let opening = quote!(#h2::server::response::opening::Duplex::<#head, #h2::conn::event::Buf<'d>>);
                let code = quote!(#core::http::payload::response::status::Code);
                if item.entry.mode.is_upgrade() {
                    arms.extend(quote! {
                        #phase::#open(_) => #opening::reject(#row, #code::INTERNAL_SERVER_ERROR, #conn, #turn),
                    });
                    continue;
                }
                arms.extend(quote! {
                    #phase::#open(#value) if #value.nonempty_content_length =>
                        #opening::reject(#row, #code::BAD_REQUEST, #conn, #turn),
                    #phase::#open(_) => {
                        let #this = *#router.core.as_ref().project_ref().#f_state;
                        #opening::open::<_, #ctor, #duplex, #schema, #route, #state, _, #family, #case>(
                            #row, #this, #conn, #turn,
                        )
                    }
                });
            }
        }
    }
    let code = names.ident("__status");
    arms.extend(quote! {
        #phase::Status(#code) => {
            let #code = *#code;
            #h2::server::response::Head::reject::<_,Self::Evidence,_,_,_,#lanes,true>(
                #row, #code, (#turn.clock, #turn.now.into()), #conn.egress(), #turn.owner, #turn.mode, #turn.report,
            )
        }
    });
    for (case, head) in [(local("Head"), true), (local("Body"), false)] {
        arms.extend(quote! {
            #phase::#case(..) => {
                #out_p
                #output::<_, #lanes, #stage::Occupied, #head, true>::selected(#row)
                    .write::<Self::Evidence, _, _, _, _, true>(#conn.egress(), #turn.owner, #out_e, #turn.mode, #turn.report)
            }
        });
    }
    if def.task {
        arms.extend(quote! {
            #phase::Task => {
                let #this = #router.core.as_mut().project();
                <#queued as #h2::server::task::run::Queued<'d, #identity, Self>>::write::<#origin, _>(
                    #turn, #row, #conn, #router.registry, #router.index, #scope, #quotas,
                )
            }
        });
    }
    if def.end {
        arms.extend(quote! {
            #phase::End => #output::<'_, 'd, _, #lanes, #stage::Occupied, false, true>::end(
                #row, #conn.egress(), #turn.owner, #turn.mode, #turn.report,
            ),
        });
    }
    if let Some(session) = &def.duplex {
        arms.extend(quote! {
            #phase::Duplex(_) => #h2::server::response::active::DuplexState::<#session>::send(
                #row, #conn, #turn.owner, #turn.mode, #turn.report,
            ),
        });
    }
    quote! {
        match #row.get() { #arms }
    }
}
