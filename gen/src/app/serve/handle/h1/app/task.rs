use proc_macro2::TokenStream;
use quote::quote;
use std::mem;

use crate::{
    app::serve::{
        Fiber, Mode, Task,
        flat::{self, Flat},
        handle::{Context, H1Plan},
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) fn pending_type(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    plan: &H1Plan<'_, '_>,
) -> TokenStream {
    let fiber = &paths.fiber;
    let core = &paths.core;
    let h1 = &paths.h1;
    let names = &context.plan.spec.state_generics;
    let mode = names.ident("__M");
    let id = names.ident("__ID");
    let bound = &plan.egress_bound;
    quote!((
        #fiber::dope::manifold::network::conn::egress::NonEmpty<
            #core::manifold::Content<'d, #h1::session::output::Frame<'d>>, #bound
        >,
        <#mode as #core::life::sequence::Mode<
            #fiber::dope::manifold::network::listener::conn::Id<'d, #id>
        >>::TransportTag,
    ))
}

fn response_arms(
    context: &Context<'_, '_, '_>,
    task: Task<'_, '_>,
    source: &Fiber<'_>,
    case: &syn::Ident,
    quota: &TokenStream,
    active: bool,
) -> [TokenStream; 2] {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let identity = names.ident("__ID");
    let wire = names.ident("__W");
    let mode = names.ident("__M");
    let future = &source.future;
    let route = task.route();
    let method = task.route.entry.method.response(context.paths);
    let [member, parent, child, id, response, output, exchange, turn] = names.idents([
        "member", "parent", "child", "id", "response", "output", "exchange", "turn",
    ]);
    let activate = names.ident("__ACTIVATE_ONLY");
    let polling = names.ident("polling");
    let streams = source.stream;
    let stream = if active { quote!((#case,)) } else { quote!(()) };
    [false, true].map(|stored| {
        let fresh = !stored;
    let (field, pointer) = if stored {
        (
            quote!(completed),
            quote!(::core::ptr::NonNull::from(#child).cast::<()>()),
        )
    } else {
        (
            quote!(future),
            quote!(::core::ptr::NonNull::from(unsafe { #child.get_unchecked_mut() }).cast::<()>()),
        )
    };
    quote! {
        { #field: #child, id: #id, response: #response } => {
            let #child = #pointer;
            let #id = ::core::ptr::from_ref(&*#id);
            let #response = ::core::ptr::from_ref(&*#response);
            unsafe {
                #output.complete::<
                    #activate, #fresh, #streams, { #method as u8 }, _, #identity, #wire, #mode, Self,
                    #future, _, #route, _, _, _, _>(
                    #member, (#child, #id, #response), (#parent, #case, #stream, #quota),
                    #exchange, #turn, #polling,
                )
            }
        }
    }
    })
}

fn stream_arm(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    task: Task<'_, '_>,
    end_case: &syn::Ident,
    quota: &TokenStream,
    fresh: bool,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let [member, parent, child, output, exchange, turn] =
        names.idents(["member", "parent", "child", "output", "exchange", "turn"]);
    let activate = names.ident("__ACTIVATE_ONLY");
    let polling = names.ident("polling");
    let route = task.route();
    let state = spec.state.ty();
    let core = &paths.core;
    let stream = quote!(<#route as #core::manifold::Route<#state>>::Stream<'d>);
    let kind = quote!(<#route as #core::manifold::Route<#state>>::Kind);
    let counter = names.ident("counter");
    quote! {
        { stream: #child, counter: #counter } => {
            let #child = ::core::ptr::NonNull::from(unsafe { #child.get_unchecked_mut() });
            let #counter = ::core::ptr::NonNull::from(#counter);
            ::core::mem::drop(#polling);
            unsafe {
                #output.poll_stream::<#activate, #fresh, _, #stream, #kind, _, _, _, _, _, _, _>(
                    #member, (#child, #counter), (#parent, #end_case), #quota, #exchange, #turn,
                )
            }
        }
    }
}

fn selected(
    paths: &Paths,
    context: &Context<'_, '_, '_>,
    flat: &Flat,
) -> (TokenStream, TokenStream) {
    let names = &context.plan.spec.state_generics;
    let h1 = &paths.h1;
    let phase = flat::name(context.plan.spec, false);
    let project = quote::format_ident!("{}Projection", phase);
    let [active, member, parent, life, exchange, quotas, output, turn] = names.idents([
        "active",
        "member",
        "parent",
        "lifecycle",
        "exchange",
        "quotas",
        "output",
        "turn",
    ]);
    let activate = names.ident("__ACTIVATE_ONLY");
    let mut poll = TokenStream::new();
    let mut cancel = TokenStream::new();
    let mut ends = [false; 2];
    for &task in context.exec.tasks() {
        let limit = task.quota();
        let (_, quota) = flat::quota(limit, quote!(#quotas));
        let stream = task.route.is_streaming();
        let mut arm = |variant: &syn::Ident, staged: bool, body: TokenStream| {
            poll.extend(quote!(#project::#variant));
            poll.extend(body);
            cancel.extend(quote! {
                #phase::#variant { .. } => <Self::Activity as #h1::session::output::Activity>::cancel::<#staged, _, _, _, _>(
                    #active, #member, #quota, #life, #exchange,
                ),
            });
        };
        if let Mode::Fiber { fiber, .. } = &task.route.mode {
            let case = flat::case(&phase, &task.phase("Task"));
            let [future, head] = response_arms(context, task, fiber, &case, &quota, stream);
            arm(&task.phase("Future"), false, future);
            arm(&task.phase("Head"), true, head);
        }
        if stream {
            let staged = task.is_stream();
            let end = flat::end(task);
            let case = flat::case(&phase, &end);
            arm(
                &task.phase("Body"),
                staged,
                stream_arm(paths, context, task, &case, &quota, !staged),
            );
            if limit.is_some() || !mem::replace(&mut ends[usize::from(staged)], true) {
                arm(
                    &end,
                    true,
                    quote! { {} => unsafe {
                        #output.poll_end::<#activate, _, _, _, _, _, _, _>(#member, #quota, #exchange, #turn)
                    }, },
                );
            }
        }
    }
    let layout = &flat.ty;
    let selected = quote! {
        let #parent: ::core::ptr::NonNull<#layout> = ::core::ptr::NonNull::from(unsafe {
            #member.value().get_unchecked_mut()
        });
        match unsafe {
            ::core::pin::Pin::new_unchecked(&mut *#parent.as_ptr())
        }.project() { #poll }
    };
    (selected, quote!(match #member.get() { #cancel }))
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
    let http = &paths.http;
    let fiber = &paths.fiber;
    let h1 = &paths.h1;
    let identity = names.ident("__ID");
    let wire = names.ident("__W");
    let mode = names.ident("__M");
    let activate = names.ident("__ACTIVATE_ONLY");
    let polling = names.ident("polling");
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
    let enabled = plan.has_tasks(context.exec);
    let count = context.plan.quotas.len();
    let credits = if count == 0 {
        quote!(())
    } else {
        quote!([u32; #count])
    };
    let slot = if enabled {
        flat.ty.clone()
    } else {
        quote!(::core::convert::Infallible)
    };
    let quota = if count == 0 {
        quote!(&mut ())
    } else {
        quote!(#this.#f_quotas)
    };
    let poll = if enabled {
        quote! {
            let mut #this = self.project();
            let mut #tasks = #this.#f_tasks.as_mut().reborrow();
            #output.poll::<
                #activate, { ::core::primitive::u32::MAX as ::core::primitive::usize },
                #identity, #wire, #mode, Self,
            >(&mut #tasks, #quota, #turn, #polling)
        }
    } else {
        quote!({ ::core::mem::drop(#polling); ::core::ops::ControlFlow::Continue(()) })
    };
    let close = if enabled {
        quote! {
            let mut #this = self.project();
            let mut #tasks = #this.#f_tasks.as_mut().reborrow();
            #output.cancel::<
                { ::core::primitive::u32::MAX as ::core::primitive::usize },
                #wire, #mode, Self,
            >(&mut #tasks, #quota, #life, #id_value);
        }
    } else {
        TokenStream::new()
    };
    let (selected, canceled) = if enabled {
        selected(paths, context, flat)
    } else {
        let empty = quote!(match *#member.get() {});
        (quote!({ ::core::mem::drop(#polling); #empty }), empty)
    };
    let id = quote!(#fiber::dope::manifold::network::listener::conn::Id<'d, #identity>);
    let ex_id = quote!(#core::life::exchange::Id<#id, u64>);
    let turn_ty = quote!(#h1::session::output::raw::Turn<'_, 'd, #mode, #native>);
    let response = quote!(#h1::session::output::raw::Response<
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
            mut #member: #http::o3::depot::arena::slab::raw::Anchored<'_, Self::Task, #identity>,
            #output: &mut #response,
            #quotas: &mut Self::Quotas, #turn: &mut #turn_ty,
            #polling: #h1::session::output::Polling<#work, 'd>, #exchange: #ex_id,
        ) -> ::core::ops::ControlFlow<()> { #selected }

        fn cancel_slot(
            #member: #http::o3::depot::arena::slab::raw::Anchored<'_, Self::Task, #identity>,
            #active: &mut Self::Activity, #quotas: &mut Self::Quotas,
            #life: &mut #mode, #exchange: Option<#ex_id>,
        ) { #canceled }
    }
}
