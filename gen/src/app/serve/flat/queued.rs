use std::iter;

use proc_macro2::{Literal, TokenStream};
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
    let project = format_ident!("{}Projection", flat);
    let lifetime = (!exec.fibers().is_empty()).then(|| quote!('d,));
    let mut params = Vec::new();
    let mut args = Vec::new();
    let mut variants = Vec::new();
    let mut r_cases = TokenStream::new();
    let mut r_arms = TokenStream::new();
    let r_type = format_ident!("{}Resumable", flat);
    let r_entry = spec.state_generics.ident("__resume_entry");
    let mut c_cases = TokenStream::new();
    let mut cases = Vec::new();
    for task in exec.queued() {
        let route_q = task.quota();
        if let serve::Mode::Fiber { fiber, .. } = &task.route.mode {
            let future = task.phase("Future");
            let f = task.phase("F");
            let actual = &fiber.future;
            params.push(f.clone());
            args.push(quote!(#actual));
            variants.push(quote! {
                #future {
                    #[pin] future: #f,
                    id: #http::request::Id<'d>,
                },
            });
            let selected = flat::case(&flat, &future);
            cases.push((
                selected.clone(),
                quote!(#ns::dope::core::executor::task::storage::fixed::schedule::raw::Future<
                    #selected, #f, #http::request::Id<'d>,
                >),
                future,
                route_q,
            ));
            if h2 && fiber.stream {
                let head = task.phase("Head");
                let head_tag = Literal::usize_unsuffixed(cases.len());
                let output = task.phase("O");
                params.push(output.clone());
                args.push(quote!(
                    <#actual as #ns::dope::core::executor::task::Fiber<'d>>::Output
                ));
                variants.push(quote! {
                    #head { completed: #output, id: #http::request::Id<'d> },
                });
                c_cases.extend(quote!(#head = #head_tag,));
                let selected = flat::case(&flat, &head);
                cases.push((
                    selected.clone(),
                    quote!(#core::manifold::task::Head<#selected, #output, #http::request::Id<'d>>),
                    head,
                    route_q,
                ));
            }
            if !fiber.stream || task.route.entry.method == Method::Head {
                continue;
            }
        }
        let body = task.phase("Body");
        let s = task.phase("S");
        let route = task.route();
        let state = spec.state.ty();
        params.push(s.clone());
        args.push(quote!(<#route as #core::manifold::Route<#state>>::Stream<'d>));
        let selected = flat::case(&flat, &body);
        variants.push(quote! {
            #body { held: bool, #[pin] stream: #s },
        });
        if h2 {
            let body_tag = Literal::usize_unsuffixed(cases.len());
            r_cases.extend(quote!(#body = #body_tag,));
            r_arms.extend(quote! {
                #r_type::#body => {
                    let mut #r_entry = unsafe { #r_entry.project::<#selected>() };
                    #r_entry.value().clear_held();
                    #r_entry.wake();
                },
            });
        }
        cases.push((
            selected.clone(),
            quote!(#core::manifold::task::Body<#selected, #s>),
            body,
            route_q,
        ));
    }
    let Some(last) = cases.len().checked_sub(1) else {
        return Flat::empty(flat);
    };
    let repr = serve::tag_repr(last);
    let has_body = !r_cases.is_empty();
    let resumes = has_body.then(|| {
        quote! {
            #[repr(#repr)]
            enum #r_type { #r_cases }
        }
    });
    let finishes = (!c_cases.is_empty()).then(|| {
        let name = flat::completed(&flat);
        quote! {
            #[repr(#repr)]
            enum #name { #c_cases }
        }
    });
    let quota_n = plan.quotas.len();
    let quota_t = if quota_n == 0 && !h2 {
        quote!(())
    } else {
        quote!([u32; #quota_n])
    };
    let [entry, quotas, value] = spec
        .state_generics
        .idents(["__entry", "__quotas", "__value"]);
    let [target, source] = spec.state_generics.idents(["__Target", "__Source"]);
    let slot = spec.state_generics.lifetime("slot");
    let mut cancel = TokenStream::new();
    let mut tags = TokenStream::new();
    for (ordinal, (case, ty, variant, index)) in cases.into_iter().enumerate() {
        let ordinal = Literal::usize_unsuffixed(ordinal);
        let (count, quota) = flat::quota(index, quote!(#quotas));
        cancel.extend(quote! {
            #project::#variant { .. } => unsafe {
                #core::manifold::task::Quota::new(
                    <#case as #core::manifold::task::Charge<#quota_t, #count>>::counters(#quotas),
                ).discard(#entry.project::<#case>())
            },
        });
        tags.extend(quote! {
            #[derive(Clone, Copy, Default)]
            #[repr(#repr)]
            enum #case { #[default] Value = #ordinal }
            unsafe impl<#lifetime #(#params),*>
                #ns::dope::core::executor::task::storage::fixed::schedule::raw::Variant<
                    #flat<#lifetime #(#params),*>,
                > for #case
            {
                type Value = #ty;
            }
            impl #core::manifold::task::Charge<#quota_t, #count> for #case {
                fn counters(#quotas: &mut #quota_t) -> [&mut ::core::primitive::u32; #count] {
                    #quota
                }
            }
        });
    }
    let storage = quote! {
        impl<'d, #(#params),*> #core::manifold::task::Storage<'d>
            for #flat<#lifetime #(#params),*>
        {
            type Quotas = #quota_t;
            fn cancel<#slot, #target: ::core::marker::Copy, #source: #slot>(
                mut #entry: #ns::dope::core::executor::task::storage::fixed::schedule::raw::Record<#slot, 'd, Self, #target, #ns::dope::core::executor::task::storage::fixed::schedule::raw::Attached<#slot, 'd, #source>>,
                #quotas: &mut Self::Quotas,
            ) -> #target {
                let #value = #entry.value();
                match #value.project() { #cancel }
            }
        }
    };
    let resume = h2.then(|| {
        let native = &paths.h2;
        let symbols = &spec.state_generics;
        let id = symbols.ident("__ResumeID");
        let [value, phase] = symbols.idents(["__resume_value", "__resume_phase"]);
        let selected = if has_body {
            quote!(#r_type)
        } else {
            quote!(::core::convert::Infallible)
        };
        quote! {
            unsafe impl<'d, #(#params,)* #id: #ns::dope::core::driver::route::Identity + 'd>
                #native::server::task::raw::BodyResume<'d, #id>
                for #flat<#lifetime #(#params),*>
            {
                unsafe fn resume<#slot>(
                    mut #r_entry: #ns::dope::core::executor::task::storage::fixed::schedule::raw::Record<#slot, 'd, Self, #native::server::Target<'d, #id>, #ns::dope::core::executor::task::storage::fixed::schedule::raw::Attached<#slot, 'd, #native::server::Target<'d, #id>>>,
                ) {
                    let #phase = {
                        let #value = #r_entry.value();
                        ::core::ptr::NonNull::from(unsafe { #value.get_unchecked_mut() })
                            .cast::<#selected>()
                    };
                    match *unsafe { #phase.as_ref() } { #r_arms }
                }
            }
        }
    });
    let inferred = iter::repeat_n(quote!(_), params.len());
    Flat {
        definition: quote! {
            #[#ns::pin_project::pin_project(project = #project)]
            #[repr(#repr)]
            enum #flat<#lifetime #(#params),*> { #(#variants)* }
            #resumes
            #finishes
            #storage
            #resume
            #tags
        },
        ty: quote!(#flat<#lifetime #(#args),*>),
        inferred: quote!(#flat<#lifetime #(#inferred),*>),
        name: flat,
    }
}
