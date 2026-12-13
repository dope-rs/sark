use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::serve::{
        Fiber, Mode, Task,
        flat::{self, Flat},
        handle::{Context, H1Plan},
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

fn response_arms(
    context: &Context<'_, '_, '_>,
    task: Task<'_, '_>,
    source: &Fiber<'_>,
    phase: &syn::Ident,
    quota: &TokenStream,
    active: bool,
) -> [TokenStream; 2] {
    let names = &context.plan.spec.state_generics;
    let h1 = &context.paths.h1;
    let fiber = &context.paths.fiber;
    let [identity, wire, mode] = names.idents(["__ID", "__W", "__M"]);
    let drive = quote!(#identity, #wire, #mode, Self);
    let route = task.route();
    let method = task.route.entry.method.response(context.paths);
    let [member, arm, id, response, output, exchange, turn] = names.idents([
        "member", "__arm", "id", "response", "output", "exchange", "turn",
    ]);
    let [activate, polling, reply, slot] =
        names.idents(["__ACTIVATE_ONLY", "polling", "reply", "slot"]);
    let [writer, fields, cause, result] = names.idents(["writer", "fields", "cause", "result"]);
    let admitted = names.lifetime("__writer");
    let case = flat::case(phase, &task.phase("Task"));
    let streams = source.stream;
    let stream = if active { quote!((#case,)) } else { quote!(()) };
    [true, false].map(|fresh| {
        let (prepare, take, deferred, denied, poll) = if fresh {
            (
                quote! {
                    let (#reply, (#id, #response)) = match #output.poll_future::<#activate, #drive, _>(
                        #fiber::task::Slot(#arm), #exchange, #turn, #polling,
                    ) {
                        ::core::ops::ControlFlow::Break(#result) => return #result,
                        ::core::ops::ControlFlow::Continue(#result) => #result,
                    };
                },
                quote!((#reply, #id, #response)),
                quote!(_),
                quote!([(#case, #reply, #id, #response)]),
                quote!(#h1::session::output::Polling::Wait),
            )
        } else {
            (
                TokenStream::new(),
                quote!(#arm.take().metadata),
                quote!(Self::Task),
                quote!([]),
                quote!(#polling),
            )
        };
        quote! {
            #prepare
            let mut #slot = ::core::mem::MaybeUninit::uninit();
            let #result = #admitted: {
                let #cause = match #output.admit::<#activate, #fresh, #drive>(
                    #turn, &#poll, &mut #slot,
                ) {
                    ::core::result::Result::Ok(#writer) => {
                        let #fields = #take;
                        break #admitted #output.complete::<
                            #fresh, #streams, { #method as u8 }, _, #drive, _, #route, _, _, _,
                        >(#member, #fields, (#stream, #quota), #exchange, #writer);
                    }
                    ::core::result::Result::Err(#cause) => #cause,
                };
                return #output.denied::<#fresh, _, #drive, #deferred, _>(
                    #cause, #member, #quota, #exchange, #turn, #denied,
                );
            };
            #output.settle::<#fresh, #drive>(#result, #exchange, #turn)
        }
    })
}

fn selected(paths: &Paths, context: &Context<'_, '_, '_>, flat: &Flat) -> [TokenStream; 2] {
    let names = &context.plan.spec.state_generics;
    let h1 = &paths.h1;
    let fiber = &paths.fiber;
    let core = &paths.core;
    let state = context.plan.spec.state.ty();
    let phase = &flat.name;
    let [active, member, life, exchange, quotas, output, turn] = names.idents([
        "active",
        "member",
        "lifecycle",
        "exchange",
        "quotas",
        "output",
        "turn",
    ]);
    let [activate, arm, polling, progress] =
        names.idents(["__ACTIVATE_ONLY", "__arm", "polling", "progress"]);
    let drive = quote!(#h1::session::output::Turn);
    let mut poll = Vec::new();
    let mut cancel = Vec::new();
    let mut ends = (false, false);
    for task in context.exec.queued() {
        let (_, quota) = flat::quota(task.quota(), quote!(#quotas));
        let mut push = |staged: bool, body: TokenStream| {
            poll.push(body);
            cancel.push(quote! {
                #arm.clear();
                <Self::Activity as #h1::session::output::Activity>::cancel::<#staged, _, _, _, _>(
                    #active, #member, #quota, #life, #exchange,
                )
            });
        };
        if let Mode::Fiber { fiber, .. } = &task.route.mode {
            let stream = task.route.is_streaming();
            let [future, head] = response_arms(context, task, fiber, phase, &quota, stream);
            push(false, future);
            push(true, head);
            if !stream {
                continue;
            }
        }
        let route = task.route();
        let route = quote!(<#route as #core::manifold::Route<#state>>);
        let staged = task.is_stream();
        let fresh = !staged;
        let (end, emit) = flat::end(task, &mut ends);
        let case = flat::case(phase, &end);
        push(
            staged,
            quote! {
                ::core::mem::drop(#polling);
                let #progress = #drive::poll_stream::<#activate, #route::Stream<'d>, #route::Kind, _, _>(
                    #output, #fiber::task::Slot(#arm), #exchange, #turn,
                );
                #drive::stream_done::<#fresh, _, _, _>(#progress, #member, #case, #quota, #exchange, #turn)
            },
        );
        if emit {
            push(
                true,
                quote! {
                    #drive::poll_end::<#activate, _, _, _>(#output, #member, #quota, #exchange, #turn)
                },
            );
        }
    }
    [poll, cancel].map(|arms| flat::select(paths, phase, quote!(#member.value()), &arm, &arms))
}

pub(super) fn methods(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
    flat: &Flat,
    native: &TokenStream,
    work: &syn::Lifetime,
) -> TokenStream {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let h1 = &paths.h1;
    let [identity, wire, mode, activate, polling] =
        names.idents(["__ID", "__W", "__M", "__ACTIVATE_ONLY", "polling"]);
    let [
        this,
        output,
        life,
        active,
        tasks,
        quotas,
        exchange,
        turn,
        member,
        id_value,
    ] = names.idents([
        "this",
        "output",
        "lifecycle",
        "active",
        "tasks",
        "quotas",
        "exchange",
        "turn",
        "member",
        "id",
    ]);
    let [f_tasks, f_quotas] = ["tasks", "quotas"].map(local);
    let count = context.plan.quotas.len();
    let (credits, quota) = if count == 0 {
        (quote!(()), quote!(&mut ()))
    } else {
        (quote!([u32; #count]), quote!(#this.#f_quotas))
    };
    let (slot, poll, close, [selected, canceled]) = if plan.has_tasks(context.exec) {
        let pool = quote! {
            let mut #this = self.project();
            let mut #tasks = #fiber::task::Slot(#this.#f_tasks.as_mut().reborrow());
        };
        let drive = quote!(#identity, #wire, #mode, Self);
        let poll = quote! {
            #pool
            #output.poll::<#activate, #drive>(&mut #tasks, #quota, #turn, #polling)
        };
        let close = quote! {
            #pool
            #output.cancel::<#drive>(&mut #tasks, #quota, #life, #id_value);
        };
        (flat.ty.clone(), poll, close, selected(paths, context, flat))
    } else {
        let empty = quote!(match *#member.value() {});
        (
            quote!(::core::convert::Infallible),
            quote!({ ::core::mem::drop(#polling); ::core::ops::ControlFlow::Continue(()) }),
            TokenStream::new(),
            [quote!({ ::core::mem::drop(#polling); #empty }), empty],
        )
    };
    let id = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #identity>);
    let ex_id = quote!(#core::life::exchange::Id<#id, u64>);
    let turn_ty = quote!(#h1::session::output::Turn<'_, 'd, #mode, #native>);
    let response = quote!(#h1::session::output::Response<
        'd, Self::Activity, <#mode as #core::life::sequence::Mode<#id>>::Session,
    >);
    quote! {
        type Task = #slot;
        type Quotas = #credits;

        fn poll<#work, const #activate: bool>(
            self: ::core::pin::Pin<&mut Self>,
            #output: &mut #response, #turn: &mut #turn_ty, #polling: #h1::session::output::Polling<#work, 'd>,
        ) -> ::core::ops::ControlFlow<()> { #poll }

        fn cancel(
            self: ::core::pin::Pin<&mut Self>,
            #output: &mut #response, #life: &mut #mode, #id_value: #id,
        ) { #close }

        fn poll_slot<#work, const #activate: bool>(
            mut #member: #core::o3::depot::arena::slab::raw::Anchored<'_, Self::Task, #identity>,
            #output: &mut #response,
            #quotas: &mut Self::Quotas, #turn: &mut #turn_ty,
            #polling: #h1::session::output::Polling<#work, 'd>, #exchange: #ex_id,
        ) -> ::core::ops::ControlFlow<()> { #selected }

        fn cancel_slot(
            mut #member: #core::o3::depot::arena::slab::raw::Anchored<'_, Self::Task, #identity>,
            #active: &mut Self::Activity, #quotas: &mut Self::Quotas,
            #life: &mut #mode, #exchange: Option<#ex_id>,
        ) { #canceled }
    }
}
