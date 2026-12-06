pub(super) mod queued;

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use std::iter;

use crate::{
    app::{route::Method, serve, spec::Spec},
    macros::tokens::local,
    runtime::paths::Paths,
};

pub(super) struct Flat {
    pub(super) definition: TokenStream,
    pub(super) ty: TokenStream,
    pub(super) inferred: TokenStream,
    pub(super) name: syn::Ident,
}

impl Flat {
    fn empty(name: syn::Ident) -> Self {
        Self {
            definition: TokenStream::new(),
            ty: quote!(()),
            inferred: TokenStream::new(),
            name,
        }
    }

    pub(super) fn start(
        &self,
        paths: &Paths,
        task: serve::Task<'_, '_>,
        producer: usize,
    ) -> TokenStream {
        let h1 = &paths.h1;
        let flat = &self.name;
        let future = task.phase("Future");
        let maker = syn::Index::from(producer);
        let [tasks, quotas, makers, state, timer] =
            ["tasks", "quotas", "task_producers", "state", "timer"].map(local);
        let (_, quota) = quota(task.quota(), quote!(app.#quotas));
        quote! {
            let mut app = self.project();
            let mut pool = app.#tasks.as_mut().reborrow();
            let quota = #quota;
            let (admitted, ()) = #h1::session::raw::Reserve::reserve((&mut pool, ()), &quota)?;
            let (key, _) = admitted.insert(#flat::#future {
                future: (app.#makers.#maker)((request, *app.#state, *app.#timer)),
                id,
                response,
            });
            for credit in quota { *credit -= 1; }
            #h1::session::output::Activity::park(active, key);
            Ok(())
        }
    }
}

pub(super) fn name(spec: &Spec, queued: bool) -> syn::Ident {
    format_ident!(
        "__{}{}",
        spec.name,
        if queued { "Queued" } else { "Direct" }
    )
}

pub(super) fn completed(name: &syn::Ident) -> syn::Ident {
    format_ident!("{}Completed", name)
}

pub(super) fn case(name: &syn::Ident, variant: &syn::Ident) -> syn::Ident {
    format_ident!("{}{}Case", name, variant)
}

pub(super) fn end(task: serve::Task<'_, '_>) -> syn::Ident {
    if task.quota().is_some() {
        task.phase("End")
    } else if task.is_stream() {
        format_ident!("EndAsync")
    } else if matches!(task.route.mode, serve::Mode::Stream { .. }) {
        format_ident!("EndSync")
    } else {
        format_ident!("EndFixed")
    }
}

pub(super) fn quota(index: Option<usize>, source: TokenStream) -> (usize, TokenStream) {
    match index {
        None => (0usize, quote!([])),
        Some(index) => {
            let prefix = iter::repeat_n(quote!(_), index);
            let value = local("__quota");
            (
                1usize,
                quote!({
                    let [#(#prefix,)* #value, ..] = &mut *#source;
                    [#value]
                }),
            )
        }
    }
}

pub(super) fn counts(
    paths: &Paths,
    plan: &serve::ProtocolPlan<'_>,
    exec: &serve::Execution<'_, '_>,
) -> TokenStream {
    let ns = &paths.fiber;
    let spec = plan.spec;
    let [tasks, quotas, total] = spec.state_generics.idents(["tasks", "quotas", "__total"]);
    let caps = &plan.quotas;
    if caps.is_empty() {
        return TokenStream::new();
    }
    let values: Vec<_> = (0..caps.len())
        .map(|index| spec.state_generics.ident(&format!("__quota{index:04}")))
        .collect();
    let bounded = exec.queued().count() == caps.len();
    let limit = bounded.then(|| {
        quote! {
            let #tasks = #tasks.min(#ns::o3::depot::capacity::Count::new(#total));
        }
    });
    quote! {
        let (#quotas, #total) = const {
            let #quotas = [#(
                #ns::o3::depot::capacity::Limit::<{ u32::MAX as usize }>
                    ::fixed::<{ #caps }>().count().get(),
            )*];
            let [#(#values),*] = #quotas;
            (#quotas, 0u32 #(.saturating_add(#values))*)
        };
        #limit
    }
}

pub(super) fn direct(paths: &Paths, spec: &Spec, exec: &serve::Execution<'_, '_>) -> Flat {
    let ns = &paths.fiber;
    let http = &paths.http;
    let h1 = &paths.h1;
    let core = &paths.core;
    let flat = name(spec, false);
    let project = format_ident!("{}Projection", flat);
    let lifetime = (!exec.fibers().is_empty()).then(|| quote!('d,));
    let mut params = Vec::new();
    let mut args = Vec::new();
    let mut variants = Vec::new();
    let mut ends = Vec::new();
    let mut cases = Vec::new();
    let mut impls = Vec::new();
    let mut heads = Vec::new();
    let state = spec.state.ty();
    for task in exec.queued() {
        let case = case(&flat, &task.phase("Task"));
        cases.push(quote! {
            #[derive(Clone, Copy)]
            struct #case;
        });
        if let serve::Mode::Fiber { fiber, .. } = &task.route.mode {
            let future = task.phase("Future");
            let head = task.phase("Head");
            let f = task.phase("F");
            let o = task.phase("O");
            let actual = &fiber.future;
            let output = quote!(<#actual as #ns::dope::core::executor::task::Fiber<'d>>::Output);
            params.push(quote!(#f));
            params.push(quote!(#o));
            args.push(quote!(#actual));
            args.push(output);
            variants.push(quote! {
                #future {
                    #[pin]
                    future: #f,
                    id: #http::request::Id<'d>,
                    response: #h1::wire::response::Context,
                },
                #head {
                    completed: #o,
                    id: #http::request::Id<'d>,
                    response: #h1::wire::response::Context,
                },
            });
            heads.push((case.clone(), o, head));
            if !fiber.stream || task.route.entry.method == Method::Head {
                continue;
            }
        }
        let route = task.route();
        let route = quote!(<#route as #core::manifold::Route<#state>>);
        args.push(quote!(#route::Stream<'d>));
        args.push(quote!(<#route::Stream<'d> as #http::payload::response::dispatch::Extent<#route::Kind>>::Count));
        let body = task.phase("Body");
        let s = task.phase("S");
        let count = task.phase("Count");
        let end = end(task);
        params.push(quote!(#s));
        params.push(quote!(#count));
        variants.push(quote! {
            #body {
                #[pin]
                stream: #s,
                counter: #count,
            },
        });
        impls.push((
            quote!(#core::manifold::task::Body<#case, (#s, #count), ()>),
            quote! {
                let (stream, counter) = value.stream;
                Self::#body { stream, counter }
            },
        ));
        if !ends.contains(&end) {
            let end_case = self::case(&flat, &end);
            cases.push(quote! {
                #[derive(Clone, Copy)]
                struct #end_case;
            });
            impls.push((
                quote!(#end_case),
                quote! {
                    let _ = value;
                    Self::#end {}
                },
            ));
            variants.push(quote! {
                #end {},
            });
            ends.push(end);
        }
    }
    if variants.is_empty() {
        return Flat::empty(flat);
    }
    let impls = impls.into_iter().map(|(source, body)| {
        quote! {
            impl<#lifetime #(#params),*> ::core::convert::From<#source>
                for #flat<#lifetime #(#params),*>
            {
                fn from(value: #source) -> Self {
                    #body
                }
            }
        }
    });
    let heads = heads.into_iter().map(|(case, value, head)| {
        quote! {
            // SAFETY: each constructor writes the exact supplied slot once before pinning.
            unsafe impl<#lifetime #(#params),*> #h1::session::raw::Install<
                'd, #flat<#lifetime #(#params),*>
            > for #case {
                type Reply = #value;

                fn defer<'slot>(
                    self,
                    place: #core::o3::mem::slot::raw::Vacant<'slot, #flat<#lifetime #(#params),*>>,
                    reply: #core::o3::mem::slot::Occupied<'_, Self::Reply>,
                    id: #http::request::Id<'d>,
                    response: #h1::wire::response::Context,
                ) -> #core::o3::mem::slot::Occupied<'slot, #flat<#lifetime #(#params),*>> {
                    place.insert(#flat::#head { completed: reply.into_inner(), id, response })
                }
            }
        }
    });
    Flat {
        definition: quote! {
            #(#cases)*
            #[#ns::pin_project::pin_project(project = #project)]
            enum #flat<#lifetime #(#params),*> {
                #(#variants)*
            }
            #(#impls)*
            #(#heads)*
        },
        ty: quote!(#flat<#lifetime #(#args),*>),
        inferred: TokenStream::new(),
        name: flat,
    }
}
