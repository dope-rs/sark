use crate::{
    app::{
        serve::{
            self, flat,
            handle::{
                self,
                task::{
                    h2::{Input, request::response_storage, selected_row, streams},
                    handler,
                },
            },
        },
        spec,
    },
    macros::tokens::local,
    runtime::paths::{Path, Paths},
};
use proc_macro2::TokenStream;
use quote::quote;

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
    let duplex = context.plan.duplex.ty(paths, true);
    let [pointer, data, boundary] = names.idents(["__pointer", "__data", "__boundary"]);
    let input = quote!(#current.row);
    let ledger = quote!(#current.ledger);
    let conn = quote!(#current.native);
    let row = names.ident("__selected_row");
    let [this, storage] = names.idents(["this", "__storage"]);
    let count = names.ident("__DATA");
    let quotas = super::quotas(context.plan.quotas.len(), &this);
    let take = selected_row(spec, &input);
    let mut arms = TokenStream::new();
    for plan in &def.routes {
        let item = plan.item;
        let schema = &item.schema;
        let [open, finished] = &plan.phases;
        if let serve::Mode::Fiber {
            task,
            fiber: producer,
        } = &item.mode
        {
            let task = serve::Task::new(item, task);
            let case = flat::case(&flat::name(spec, true), &task.phase("Future"));
            let quota = task.quota_args();
            let handler = handler(paths, &this, producer.slot);
            let key = quote!(#input.key());
            let streams = streams(h2, [&router, &this, &storage], &turn, key, &case, &quotas, None);
            for (variant, done) in [(open, false), (finished, true)] {
                let call = if done {
                    let layout = &finished.ty;
                    quote! {
                        #storage.closed::<#layout,_,_,_,#count>(#input,#data,#boundary,#ledger,#conn,#turn.mode);
                        #core::manifold::schedule::ControlTurn::idle()
                    }
                } else {
                    quote! {
                        #storage.consume::<Self::Incoming, #schema, _, _, _, _, _, #quota, #count>(
                            #current,#phase::#finished,#data,#boundary,#handler)
                    }
                };
                arms.extend(quote!(#phase::#variant=>{
                    #streams
                    unsafe{#call}
                }));
            }
        } else {
            let h = &plan.head;
            if item.kind == spec::Kind::Duplex {
                for (variant, done) in [(open, false), (finished, true)] {
                    arms.extend(quote!(#phase::#variant=>{#take unsafe{
                        #h2::server::response::opening::raw::Duplex::<'d,#phase,#h,#h2::conn::event::Buf<'d>>::receive::<Self::Incoming,_,_,_,#count,#done>(
                            #row,#phase::#finished,#data,#boundary,#conn,#turn.owner,#turn.mode);
                    } #core::manifold::schedule::ControlTurn::idle()}));
                }
            } else {
                let codec = &plan.codec;
                arms.extend(quote!{
                    #phase::#open=>{unsafe{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::receive::<_, _, #codec, #h, 9, true, #count, true>(
                        #conn,#input,#phase::#finished,#data,#boundary,#ledger,#turn)};
                        #core::manifold::schedule::ControlTurn::idle()}
                    #phase::#finished=>{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::output::< _, _, _, 9, #count, false>(#input,#data,#boundary,#turn.owner,#turn.mode);
                        #core::manifold::schedule::ControlTurn::idle()}
                });
            }
        }
        if let Some(guard) = &plan.guard {
            let [open, finished] = &guard.phases;
            let product = &finished.ty;
            let h = &guard.head;
            let codec = &plan.buffer;
            for (variant, done) in [(open, false), (finished, true)] {
                let call = if item.kind == spec::Kind::Duplex {
                    quote! {#take unsafe{
                        #h2::server::response::opening::raw::Duplex::<'d,#phase,#h,#h2::conn::event::Buf<'d>>::receive::<Self::Incoming,_,_,_,#count,#done>(
                            #row,#phase::#finished,#data,#boundary,#conn,#turn.owner,#turn.mode);
                    }}
                } else if done {
                    quote! {unsafe{
                        <Self::Incoming as #h2::server::task::raw::Incoming<'d>>::finished::< #product, _, _, _, _, _, 9, true, #count>(#input,#data,#boundary,#ledger,#conn,#turn.owner,#turn.mode);
                    }}
                } else {
                    quote! {unsafe{
                        <Self::Incoming as #h2::server::task::raw::Incoming<'d>>::receive::<_, _, #codec, #h, 9, true, #count, false>(
                            #conn,#input,#phase::#finished,#data,#boundary,#ledger,#turn);
                    }}
                };
                arms.extend(quote!(#phase::#variant=>{#call #core::manifold::schedule::ControlTurn::idle()}));
            }
        }
    }
    let outputs = def
        .routes
        .iter()
        .filter_map(|route| route.fixed.as_ref().map(|fixed| &fixed.0))
        .chain(&def.tail)
        .map(|case| quote!(#phase::#case));
    arms.extend(quote! { #(#outputs)|* => {
        <Self::Incoming as #h2::server::task::raw::Incoming<'d>>::output::< _, _, _, 9, #count, true>(#input,#data,#boundary,#turn.owner,#turn.mode);
        #core::manifold::schedule::ControlTurn::idle()
    }});
    if let Some(pair) = &def.duplex {
        for (variant, head) in pair.iter().zip([true, false]) {
            arms.extend(quote!{#phase::#variant=>{#take unsafe{
                #h2::server::response::active::raw::DuplexState::<#phase,#core::duplex::input::State<'d,#duplex,#h2::conn::event::Buf<'d>>>::receive::<Self::Incoming,_,_,_,#count,#head>(#row,#data,#boundary,#conn,#turn.owner,#turn.mode);
            } #core::manifold::schedule::ControlTurn::idle()}});
        }
    }
    quote! {
        const { assert!(#count <= 1); }
        let #pointer = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        );
        match unsafe { #pointer.cast::<#phase>().as_ptr().read() } { #arms }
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
    let http = &paths.http;
    let state = spec.state.ty();
    let identity = names.ident("__ID");
    let phase = &def.phase;
    let duplex = context.plan.duplex.ty(paths, true);
    let [input, pointer, this, storage] =
        names.idents(["__input", "__pointer", "this", "__storage"]);
    let [conn, key] = names.idents(["__connection", "__key"]);
    let row = names.ident("__selected_row");
    let [f_state, f_tasks] = ["state", "tasks"].map(local);
    let quotas = super::quotas(context.plan.quotas.len(), &this);
    let (out_p, out_e) = if context.exec.queued().next().is_some() {
        (
            quote!(let #this=#router.core.as_mut().project();),
            quote!(::core::ops::ControlFlow::Continue((#this.#f_tasks, #quotas, &mut *#router.registry, &mut *#router.index))),
        )
    } else {
        (
            TokenStream::new(),
            quote!(::core::ops::ControlFlow::<_,::core::convert::Infallible>::Break(#core::life::Outcome::Completed)),
        )
    };
    let take = selected_row(spec, &input);
    let idle = quote!(#take #core::manifold::schedule::ControlTurn::idle().apply(#row));
    let mut arms = TokenStream::new();
    for plan in &def.routes {
        let item = plan.item;
        let schema = &item.schema;
        let [open, done] = &plan.phases;
        let route = &item.entry.route;
        if let Some(guard) = &plan.guard {
            let [open, closed] = &guard.phases;
            arms.extend(quote!(#phase::#open|#phase::#closed=>{#idle}));
        }
        match &item.mode {
            serve::Mode::Sync | serve::Mode::Stream { .. } => {
                let source = response_storage(context, item, &key, &this, &storage);
                let method = item.entry.method.response(paths);
                arms.extend(quote!{
                    #phase::#open=>{#idle}
                    #phase::#done=>{#source unsafe{<Self as #h2::server::task::raw::Select<'d, #identity, 9>>::respond::<#route, #state, _, _, _, { #method as ::core::primitive::u8 }>(
                        #input,#conn,#this,#storage,#turn)}}
                });
            }
            serve::Mode::Fiber { .. } => {
                arms.extend(quote!(#phase::#open|#phase::#done=>{#idle}));
                if let Some((fixed, output)) = &plan.fixed {
                    arms.extend(quote!(#phase::#fixed=>{#take unsafe{
                        #h2::server::task::response::raw::Output::<'_, 'd, Self::Incoming, 9, #core::o3::depot::map::keyed::exact::phase::Occupied, true, false>::fixed::<#identity, _, #route, #output, #phase>(#row,#conn.egress(),#turn)
                    }}));
                }
            }
            serve::Mode::Duplex { family } => {
                let family = family.index();
                let head = &plan.head;
                for (variant, finished) in [(open, false), (done, true)] {
                    let call = if item.entry.mode.is_upgrade() {
                        quote! {
                            #h2::server::response::opening::raw::Duplex::<'d,#phase,#head,#h2::conn::event::Buf<'d>>::reject::<Self::Incoming,_,_,_,_>(
                                #row,#http::payload::response::status::Code::INTERNAL_SERVER_ERROR,(#turn.clock,#turn.now.into()),#conn,#turn.owner,#turn.mode,#turn.report)
                        }
                    } else {
                        quote! {
                            #h2::server::response::opening::raw::Duplex::<'d, #phase, #head, #h2::conn::event::Buf<'d>>::open::<Self::Incoming, #ctor, #duplex, #schema, #route, #state, _, #family, #finished>(
                                #row,#phase::DuplexHead,#phase::Duplex,#this,#conn,#turn)
                        }
                    };
                    arms.extend(quote!(#phase::#variant=>{#take let #this=*#router.core.as_ref().project_ref().#f_state;unsafe{#call}}));
                }
            }
        }
    }
    let code = names.ident("__status");
    arms.extend(quote!{
        #phase::Status=>{#take let mut #row=#row;let #code=unsafe{(*#row.as_mut_ptr().cast::<#h2::server::response::raw::Status<#phase>>().as_ptr()).code};
            unsafe{#h2::server::response::raw::Status::<#phase>::respond::<Self::Incoming,Self::Evidence,_,_,_,9,true>(#row,#code,(#turn.clock,#turn.now.into()),#conn.egress(),#turn.owner,#turn.mode,#turn.report)}}
        #phase::Head=>{#take #out_p unsafe{#h2::server::task::response::raw::Output::<Self::Incoming, 9, #core::o3::depot::map::keyed::exact::phase::Occupied, true, true>::selected(#row).write::<Self::Evidence, _, _, _, _, true>(#conn.egress(), #turn.owner, #out_e, #turn.mode, #turn.report)}}
        #phase::Body=>{#take #out_p unsafe{#h2::server::task::response::raw::Output::<Self::Incoming, 9, #core::o3::depot::map::keyed::exact::phase::Occupied, false, true>::selected(#row).write::<Self::Evidence, _, _, _, _, true>(#conn.egress(), #turn.owner, #out_e, #turn.mode, #turn.report)}}
    });
    if def.task {
        let id = names.ident("__ID");
        arms.extend(
            quote!(#phase::Task=>{#take let #this=#router.core.as_mut().project();unsafe{
                <#queued as #h2::server::task::raw::Queued<'d, #id, Self>>::write(
                    #turn,#row,#conn,#router.registry,#router.index,#this.#f_tasks,#quotas)
            }}),
        );
    }
    if def.end {
        arms.extend(quote!(#phase::End=>{#take unsafe{#h2::server::task::response::raw::Output::<'_, 'd, Self::Incoming, 9, #core::o3::depot::map::keyed::exact::phase::Occupied, false, true>::end::<_, _, _>(#row,#conn.egress(),#turn.owner,#turn.mode,#turn.report)}}));
    }
    if def.duplex.is_some() {
        arms.extend(quote!{
            #phase::DuplexHead=>{#take unsafe{#h2::server::response::active::raw::DuplexState::<#phase,#core::duplex::input::State<'d,#duplex,#h2::conn::event::Buf<'d>>>::head::<Self::Incoming,_,_,_,_>(#row,#phase::Duplex,#conn,#turn.owner,#turn.mode,#turn.report)}}
            #phase::Duplex=>{#take unsafe{#h2::server::response::active::raw::DuplexState::<#phase,#core::duplex::input::State<'d,#duplex,#h2::conn::event::Buf<'d>>>::send::<Self::Incoming,_,_,_,_>(#row,#conn,#turn.owner,#turn.mode,#turn.report)}}
        });
    }
    let dispatch = quote!(match unsafe{#pointer.cast::<#phase>().as_ptr().read()}{#arms});
    quote! {
        let #key = #input.key();
        let #pointer = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        );
        #dispatch
    }
}
