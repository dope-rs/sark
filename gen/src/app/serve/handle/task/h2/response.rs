use crate::{
    app::{
        serve::{
            self, flat,
            handle::{
                self,
                task::{
                    body,
                    h2::{
                        field_type, find_case, input::task_input, product, request::response_storage,
                        selected_parts, selected_row,
                    },
                },
            },
        },
        spec,
    },
    macros::tokens::local,
    runtime::paths::{Path, Paths},
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

pub(super) fn task_events(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let turn = names.local("__turn");
    let core = &paths.core;
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let duplex = context.plan.duplex.ty(paths, true);
    let (def, _) = task_input(paths, context)?;
    let [input, pointer, ledger, data, boundary] =
        names.locals(["__input", "__pointer", "__ledger", "__data", "__boundary"]);
    let [conn, registry, index, limits] =
        names.locals(["__connection", "__registry", "__index", "__limits"]);
    let [row, value] = names.locals(["__selected_row", "__selected_value"]);
    let [this, storage] = names.locals(["this", "__storage"]);
    let [f_tasks, f_quotas, f_makers, f_state, f_timer] =
        ["tasks", "quotas", "task_producers", "state", "timer"].map(local);
    let count = names.ident("__DATA");
    let identity = names.ident("__ID");
    let total = context
        .exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
    let take = selected_row(spec, &input);
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        let schema = item
            .entry
            .schema(paths, spec.state.ty(), &names.lifetime("env"));
        let open = format_ident!("{}Open", item.prepared);
        if let serve::Mode::Fiber {
            task,
            fiber: producer,
        } = &item.mode
        {
            let task = serve::Task::new(item, task);
            let case = flat::case(&flat::name(spec, true), &task.phase("Future"));
            let quota_i = context.exec.queued_quota(task).map_or(0, |index| index);
            let quota = usize::from(producer.quota.is_some());
            let maker = syn::Index::from(producer.slot);
            let codec = quote!(<#schema as #core::route::Own<'d,::core::convert::Infallible,::core::convert::Infallible>>::Codec);
            let finished = format_ident!("{}Build", item.prepared);
            let quotas = if total == 0 {
                quote!(&mut [])
            } else {
                quote!(#this.#f_quotas)
            };
            for (variant, done) in [(&open, false), (&finished, true)] {
                let layout = product(&def, find_case(&def, variant)?);
                let selected = if done {
                    selected_parts(spec, &input, &quote!(#layout))
                } else {
                    selected_parts(spec, &input, &quote!(Self::Incoming))
                };
                let call = if done {
                    quote! {
                        <Self as #h2::server::task::raw::Worker<'d,#identity>>::closed::<_, #schema, #codec, #phase, _, _, _, #case, true, #count>(
                            #row,#value,#data,#boundary,#ledger,#conn,#storage,#turn.mode);
                        #core::manifold::schedule::ControlTurn::idle()
                    }
                } else {
                    quote! {
                        #storage.consume::<Self::Incoming, #schema, #codec, #phase, _, _, _, _, _, _, #quota_i, #quota, true, #count>(
                            #row,#value.into_uninit(),#phase::#finished,#data,#boundary,#ledger,#core::body::DEFAULT_BUILD_STEP_BUDGET,#conn,
                            &#this.#f_makers.#maker,#this.#f_state,#this.#f_timer,#limits,#turn.mode)
                    }
                };
                arms.extend(quote!(#phase::#variant=>{
                    #selected
                    let #this=self.as_mut().project();
                    let #storage=#h2::server::task::raw::Streams {
                        scope:#this.#f_tasks.scope(),table:#registry,index:#index,quota:#quotas,
                        connection:#turn.owner,key:#row.key(),parent:#turn.wake.into(),tag:#case::Value,
                    };
                    unsafe{#call}
                }));
            }
        } else {
            let finished = format_ident!(
                "{}{}",
                item.prepared,
                if item.kind == spec::Kind::Duplex {
                    "Closed"
                } else {
                    "Ready"
                }
            );
            if item.kind == spec::Kind::Duplex {
                for (variant, done) in [(&open, false), (&finished, true)] {
                    let h = field_type(find_case(&def, variant)?, "head")?;
                    arms.extend(quote!(#phase::#variant=>{#take unsafe{
                        #h2::server::response::opening::raw::Duplex::<'d,#phase,#h,#h2::conn::event::Buf<'d>>::receive::<Self::Incoming,_,_,_,#count,#done>(
                            #row,#phase::#finished,#data,#boundary,#conn,#turn.owner,#turn.mode);
                    } #core::manifold::schedule::ControlTurn::idle()}));
                }
            } else {
                let h = field_type(find_case(&def, &open)?, "head")?;
                let codec = quote!(<#schema as #core::route::Schema>::Body);
                arms.extend(quote!{
                    #phase::#open=>{unsafe{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::receive::< _, _, _, _, _, #codec, #h, #phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>, 9, true, #count, 1>(
                        #conn,#turn.owner,#limits,#input,#phase::#finished,[#phase::#finished],#data,#boundary,#ledger,#turn.mode)};
                        #core::manifold::schedule::ControlTurn::idle()}
                    #phase::#finished=>{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::output::< _, _, _, 9, #count, false>(#input,#data,#boundary,#turn.owner,#turn.mode);
                        #core::manifold::schedule::ControlTurn::idle()}
                });
            }
        }
        if !item.entry.guards.is_empty() {
            let open = format_ident!("{}GuardedOpen", item.prepared);
            let finished = format_ident!("{}GuardedClosed", item.prepared);
            let codec = body::codec(
                paths,
                &schema,
                &quote!(::core::convert::Infallible),
                &quote!(::core::convert::Infallible),
                item.kind,
                true,
            );
            for (variant, done) in [(&open, false), (&finished, true)] {
                let selected = find_case(&def, variant)?;
                let product = product(&def, selected);
                let h = field_type(selected, "head")?;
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
                        <Self::Incoming as #h2::server::task::raw::Incoming<'d>>::receive::< _, _, _, _, _, #codec, #h, #phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>, 9, true, #count, 0>(
                            #conn,#turn.owner,#limits,#input,#phase::#finished,[],#data,#boundary,#ledger,#turn.mode);
                    }}
                };
                arms.extend(quote!(#phase::#variant=>{#call #core::manifold::schedule::ControlTurn::idle()}));
            }
        }
    }
    let outputs = def
        .variants
        .iter()
        .filter(|variant| {
            matches!(
                variant.ident.to_string().as_str(),
                "Status" | "Head" | "Body" | "Task" | "End"
            ) || variant.ident.to_string().ends_with("Fixed")
        })
        .map(|variant| {
            let variant = &variant.ident;
            quote!(#phase::#variant)
        });
    arms.extend(quote! { #(#outputs)|* => {
        <Self::Incoming as #h2::server::task::raw::Incoming<'d>>::output::< _, _, _, 9, #count, true>(#input,#data,#boundary,#turn.owner,#turn.mode);
        #core::manifold::schedule::ControlTurn::idle()
    }});
    if context
        .plan
        .entries
        .iter()
        .any(|item| item.kind == spec::Kind::Duplex && !item.entry.mode.is_upgrade())
    {
        for (variant, head) in [
            (format_ident!("DuplexHead"), true),
            (format_ident!("Duplex"), false),
        ] {
            arms.extend(quote!{#phase::#variant=>{#take unsafe{
                #h2::server::response::active::raw::DuplexState::<#phase,#core::duplex::input::State<'d,#duplex,#h2::conn::event::Buf<'d>>>::receive::<Self::Incoming,_,_,_,#count,#head>(#row,#data,#boundary,#conn,#turn.owner,#turn.mode);
            } #core::manifold::schedule::ControlTurn::idle()}});
        }
    }
    Ok(quote! {
        const { assert!(#count <= 1); }
        let #pointer = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        );
        match unsafe { #pointer.cast::<#phase>().as_ptr().read() } { #arms }
    })
}

pub(super) fn task_response(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
    queued: &TokenStream,
    ctor: &TokenStream,
) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let turn = names.local("__turn");
    let core = &paths.core;
    let http = &paths.http;
    let state = spec.state.ty();
    let identity = names.ident("__ID");
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let duplex = context.plan.duplex.ty(paths, true);
    let (def, _) = task_input(paths, context)?;
    let [input, pointer, this, storage] =
        names.locals(["__input", "__pointer", "this", "__storage"]);
    let [conn, registry, index, key] =
        names.locals(["__connection", "__registry", "__index", "__key"]);
    let row = names.local("__selected_row");
    let [f_state, f_tasks, f_quotas] = ["state", "tasks", "quotas"].map(local);
    let quotas = if context.exec.queued().any(|task| task.capacity().is_some()) {
        quote!(#this.#f_quotas)
    } else {
        quote!(&mut [])
    };
    let (out_p, out_e) = if context.exec.queued().next().is_some() {
        (
            quote!(let #this=self.as_mut().project();),
            quote!(::core::ops::ControlFlow::Continue((#this.#f_tasks, #quotas, #registry, #index))),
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
    for item in &context.plan.entries {
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let route = &item.entry.route;
        if !item.entry.guards.is_empty() {
            let open = format_ident!("{}GuardedOpen", item.prepared);
            let closed = format_ident!("{}GuardedClosed", item.prepared);
            arms.extend(quote!(#phase::#open|#phase::#closed=>{#idle}));
        }
        let open = format_ident!("{}Open", item.prepared);
        match &item.mode {
            serve::Mode::Sync | serve::Mode::Stream { .. } => {
                let ready = format_ident!("{}Ready", item.prepared);
                let codec = quote!(<#schema as #core::route::Schema>::Body);
                let source =
                    response_storage(context, item, h2, &key, &registry, &index, &this, &storage);
                arms.extend(quote!{
                    #phase::#open=>{#idle}
                    #phase::#ready=>{#source unsafe{<Self as #h2::server::task::raw::Select<'d, #identity, 9>>::respond::<#phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>, #schema, #codec, #route, #state, _, _, _, _, _>(
                        #input,#conn,#turn.owner,#this,#storage,#turn.mode,#turn.report)}}
                });
            }
            serve::Mode::Fiber {
                fiber: producer, ..
            } => {
                let build = format_ident!("{}Build", item.prepared);
                arms.extend(quote!(#phase::#open|#phase::#build=>{#idle}));
                if !producer.stream {
                    let fixed = format_ident!("{}Fixed", item.prepared);
                    let output = field_type(find_case(&def, &fixed)?, "output")?;
                    arms.extend(quote!(#phase::#fixed=>{#take unsafe{
                        #h2::server::task::response::raw::Output::<'_, 'd, Self::Incoming, 9, true, true, false>::fixed::<#identity, _, _, _, #route, #output, #phase>(#row,#conn,#turn)
                    }}));
                }
            }
            serve::Mode::Duplex { family } => {
                let family = family.index();
                let closed = format_ident!("{}Closed", item.prepared);
                let head = field_type(find_case(&def, &open)?, "head")?;
                for (variant, finished) in [(&open, false), (&closed, true)] {
                    let call = if item.entry.mode.is_upgrade() {
                        quote! {
                            #h2::server::response::opening::raw::Duplex::<'d,#phase,#head,#h2::conn::event::Buf<'d>>::reject::<Self::Incoming,_,_,_,_>(
                                #row,#http::payload::response::status::Code::INTERNAL_SERVER_ERROR,#phase::Status,#conn,#turn.owner,#turn.mode,#turn.report)
                        }
                    } else {
                        quote! {
                            #h2::server::response::opening::raw::Duplex::<'d, #phase, #head, #h2::conn::event::Buf<'d>>::open::<Self::Incoming, #ctor, #duplex, #schema, #route, #state, _, _, _, _, #family, #finished>(
                                #row,#phase::Status,#phase::DuplexHead,#phase::Duplex,#this,#conn,#turn.owner,#turn.mode,#turn.report)
                        }
                    };
                    arms.extend(quote!(#phase::#variant=>{#take let #this=*self.as_ref().project_ref().#f_state;unsafe{#call}}));
                }
            }
        }
    }
    let code = names.local("__status");
    arms.extend(quote!{
        #phase::Status=>{#take let mut #row=#row;let #code=unsafe{(*#row.as_mut_ptr().cast::<#h2::server::response::raw::Status<#phase>>().as_ptr()).code};
            unsafe{#h2::server::response::raw::Status::<#phase>::respond::<Self::Incoming,_,_,_,_,_,9,true>(#row,#code,#conn,#turn.owner,#turn.mode,#turn.report)}}
        #phase::Head=>{#take #out_p unsafe{#h2::server::task::response::raw::Output::<Self::Incoming, 9, true, true, true>::selected(#row).write::<_, _, _, _, _, _, true>(#conn, #turn.owner, #out_e, #turn.mode, #turn.report)}}
        #phase::Body=>{#take #out_p unsafe{#h2::server::task::response::raw::Output::<Self::Incoming, 9, true, false, true>::selected(#row).write::<_, _, _, _, _, _, true>(#conn, #turn.owner, #out_e, #turn.mode, #turn.report)}}
    });
    if def.variants.iter().any(|v| v.ident == "Task") {
        let id = names.ident("__ID");
        arms.extend(
            quote!(#phase::Task=>{#take let #this=self.as_mut().project();unsafe{
                <#queued as #h2::server::task::raw::Queued<'d, #id, Self>>::write(
                    #turn,#row,#conn,#registry,#index,#this.#f_tasks,#quotas)
            }}),
        );
    }
    if def.variants.iter().any(|v| v.ident == "End") {
        arms.extend(quote!(#phase::End=>{#take unsafe{#h2::server::task::response::raw::Output::<'_, 'd, Self::Incoming, 9, true, false, true>::end::<_, _, _, _>(#row,#conn,#turn.owner,#turn.mode,#turn.report)}}));
    }
    if def.variants.iter().any(|v| v.ident == "Duplex") {
        arms.extend(quote!{
            #phase::DuplexHead=>{#take unsafe{#h2::server::response::active::raw::DuplexState::<#phase,#core::duplex::input::State<'d,#duplex,#h2::conn::event::Buf<'d>>>::head::<Self::Incoming,_,_,_,_>(#row,#phase::Duplex,#conn,#turn.owner,#turn.mode,#turn.report)}}
            #phase::Duplex=>{#take unsafe{#h2::server::response::active::raw::DuplexState::<#phase,#core::duplex::input::State<'d,#duplex,#h2::conn::event::Buf<'d>>>::send::<Self::Incoming,_,_,_,_>(#row,#conn,#turn.owner,#turn.mode,#turn.report)}}
        });
    }
    let dispatch = quote!(match unsafe{#pointer.cast::<#phase>().as_ptr().read()}{#arms});
    Ok(quote! {
        let #key = #input.key();
        let #pointer = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        );
        #dispatch
    })
}
