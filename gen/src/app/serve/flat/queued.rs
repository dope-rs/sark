use std::iter;

use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{
        route::Method,
        serve::{
            self,
            flat::{self, Flat},
        },
    },
    runtime::paths::Paths,
};

enum Phase {
    Future,
    Head,
    Body,
}

pub(in crate::app::serve) fn build(
    paths: &Paths,
    plan: &serve::ProtocolPlan<'_>,
    exec: &serve::Execution<'_, '_>,
    h2: bool,
) -> Flat {
    let spec = plan.spec;
    let ns = &paths.fiber;
    let http = &paths.http;
    let core = &paths.core;
    let flat = if h2 {
        flat::name(spec, true)
    } else {
        format_ident!("__{}Quic", spec.name)
    };
    let enabled = if h2 {
        paths.h2().is_some()
    } else {
        paths.h3().is_some()
    };
    if !enabled {
        return Flat::empty(flat);
    }
    let schedule = quote!(#ns::dope_fiber::task::storage::fixed::schedule::entry);
    let child = quote!(#ns::dope_fiber::task::context::Child);
    let task_ns = quote!(#core::manifold::task);
    let slots = quote!(#core::o3::mem::slot);
    let flow = quote!(::core::ops::ControlFlow);
    let fibers = !exec.fibers().is_empty();
    let lifetime = fibers.then(|| quote!('d,));
    let mut params = Vec::new();
    let mut args = Vec::new();
    let mut cases = Vec::new();
    for task in exec.queued() {
        if let serve::Mode::Fiber { fiber, .. } = &task.route.mode {
            let actual = &fiber.future;
            params.push(task.phase("F"));
            args.push(quote!(#actual));
            cases.push((task, Phase::Future));
            if h2 && fiber.stream {
                params.push(task.phase("O"));
                args.push(quote!(
                    <#actual as #ns::dope_fiber::task::Fiber<'d>>::Output
                ));
                cases.push((task, Phase::Head));
            }
            if !fiber.stream || task.route.entry.method == Method::Head {
                continue;
            }
        }
        let route = task.route();
        let state = spec.state.ty();
        params.push(task.phase("S"));
        args.push(quote!(<#route as #core::manifold::Route<#state>>::Stream<'d>));
        cases.push((task, Phase::Body));
    }
    if cases.is_empty() {
        return Flat::empty(flat);
    }
    let layout = quote!(#flat<#lifetime #(#params),*>);
    let generics = quote!(<#lifetime #(#params),*>);
    let quota_n = plan.quotas.len();
    let quota_t = if quota_n == 0 && !h2 {
        quote!(())
    } else {
        quote!([u32; #quota_n])
    };
    let [entry, quotas, value, arm] = spec
        .state_generics
        .idents(["__entry", "__quotas", "__value", "__arm"]);
    let [target, source] = spec.state_generics.idents(["__Target", "__Source"]);
    let slot = spec.state_generics.lifetime("slot");
    let width = cases.len();
    let word = serve::tag_repr(width);
    let mut variants = Vec::new();
    let mut cancel = Vec::new();
    let mut tags = TokenStream::new();
    let mut bodies = Vec::new();
    for (index, ((task, phase), param)) in cases.into_iter().zip(&params).enumerate() {
        let variant = task.phase(match phase {
            Phase::Future => "Future",
            Phase::Head => "Head",
            Phase::Body => "Body",
        });
        let case = flat::case(&flat, &variant);
        let (count, quota) = flat::quota(task.quota(), quote!(#quotas));
        let path = flat::path(&slots, index, width);
        let (ty, leaf, wrap) = match phase {
            Phase::Future => (
                quote!(#schedule::Future<#case, #param, #http::request::Id<'d>>),
                quote!(#child<#param, #http::request::Id<'d>>),
                quote!(#child { child: #value.future, metadata: #value.id }),
            ),
            Phase::Head => {
                let head = quote!(#task_ns::Head<#case, #param, #http::request::Id<'d>>);
                (head.clone(), head, quote!(#value))
            }
            Phase::Body => (
                quote!(#task_ns::Body<#case, #param>),
                quote!(#child<#param, bool>),
                quote!(#child { child: #value.stream, metadata: #value.held }),
            ),
        };
        variants.push(leaf);
        bodies.push(match phase {
            Phase::Body => quote! {
                let mut #value = #arm;
                *#value.value().metadata_mut() = false;
                #flow::Continue(())
            },
            _ => quote!(#flow::Break(())),
        });
        if quota_n != 0 {
            cancel.push(quote! {
                #arm.clear();
                #ns::sark_task::Quota::new(
                    <#case as #task_ns::Charge<#quota_t, #count>>::counters(#quotas),
                ).discard(#entry)
            });
        }
        tags.extend(quote! {
            #[derive(Clone, Copy, Default)]
            enum #case { #[default] Value }
            impl #generics #schedule::Variant<#layout> for #case {
                type Value = #ty;

                fn wrap(#value: #ty) -> #layout {
                    #flat { task: #slots::Sum::new::<#path>(#wrap) }
                }
            }
            impl #task_ns::Charge<#quota_t, #count> for #case {
                fn counters(#quotas: &mut #quota_t) -> [&mut ::core::primitive::u32; #count] {
                    #quota
                }
            }
        });
    }
    let shape = flat::shape(&slots, &variants);
    let clear = flat::select(paths, &flat, quote!(self), &arm, &bodies);
    let cancel = if cancel.is_empty() {
        quote!(#entry.discard())
    } else {
        let select = flat::select(paths, &flat, quote!(#entry.value()), &arm, &cancel);
        quote! {
            let mut #entry = #entry;
            #select
        }
    };
    let storage = quote! {
        impl<'d, #(#params),*> #ns::sark_task::Storage<'d>
            for #layout
        {
            type Quotas = #quota_t;
            fn clear_held(self: ::core::pin::Pin<&mut Self>) -> #flow<()> {
                #clear
            }
            fn cancel<#slot, #target: ::core::marker::Copy, #source: #slot>(
                #entry: #schedule::Record<#slot, 'd, Self, #target, #source>,
                #quotas: &mut Self::Quotas,
            ) -> #target {
                #cancel
            }
        }
    };
    let inferred = iter::repeat_n(quote!(_), params.len());
    Flat {
        definition: quote! {
            #[::pin_project::pin_project]
            struct #layout {
                #[pin]
                task: #slots::Sum<#shape, #word>,
            }
            #storage
            #tags
        },
        ty: quote!(#flat<#lifetime #(#args),*>),
        inferred: quote!(#flat<#lifetime #(#inferred),*>),
        name: flat,
    }
}
