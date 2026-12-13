pub(super) mod queued;

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use std::{iter, mem};

use crate::{
    app::{serve, spec::Spec},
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
        let fiber = &paths.fiber;
        let future = case(&self.name, &task.phase("Future"));
        let maker = syn::Index::from(producer);
        let [tasks, quotas, makers, state, timer] =
            ["tasks", "quotas", "task_producers", "state", "timer"].map(local);
        let (_, quota) = quota(task.quota(), quote!(app.#quotas));
        quote! {
            let mut app = self.project();
            let mut pool = app.#tasks.as_mut().reborrow();
            let permit = match #h1::session::serve::Reserve::reserve(
                #fiber::task::Slot((&mut pool, ())), #quota,
            ) {
                ::core::result::Result::Ok(permit) => permit,
                ::core::result::Result::Err(reason) => return active.reject(reason),
            };
            let future = (app.#makers.#maker)((request, *app.#state, *app.#timer));
            active.install(permit, (#future, future, id, response).into())
        }
    }
}

pub(super) fn select(
    paths: &Paths,
    flat: &syn::Ident,
    value: TokenStream,
    arm: &syn::Ident,
    arms: &[TokenStream],
) -> TokenStream {
    let core = &paths.core;
    let body = dispatch(&quote!(#core::o3::base::Either), arm, arms);
    quote! {{
        let ::core::option::Option::Some(#arm) = #flat::project(#value).task.select()
        else { ::core::unreachable!("vacant") };
        #body
    }}
}

pub(super) fn dispatch(
    either: &TokenStream,
    arm: &syn::Ident,
    arms: &[TokenStream],
) -> TokenStream {
    match arms {
        [] => quote!(::core::unreachable!("task")),
        [body] => body.clone(),
        _ => {
            let (left, right) = arms.split_at(arms.len() / 2);
            let left = dispatch(either, arm, left);
            let right = dispatch(either, arm, right);
            quote! {
                match #arm.split() {
                    #either::Left(#arm) => { #left }
                    #either::Right(#arm) => { #right }
                }
            }
        }
    }
}

pub(super) fn shape(slot: &TokenStream, leaves: &[TokenStream]) -> TokenStream {
    match leaves {
        [] => unreachable!("shape"),
        [ty] => quote!(#slot::Leaf<#ty>),
        _ => {
            let (left, right) = leaves.split_at(leaves.len() / 2);
            let left = shape(slot, left);
            let right = shape(slot, right);
            quote!(#slot::Fork<#left, #right>)
        }
    }
}

pub(super) fn path(slot: &TokenStream, index: usize, len: usize) -> TokenStream {
    let mid = len / 2;
    if len == 1 {
        quote!(())
    } else if index < mid {
        let child = path(slot, index, mid);
        quote!(#slot::Left<#child>)
    } else {
        let child = path(slot, index - mid, len - mid);
        quote!(#slot::Right<#child>)
    }
}

pub(super) fn name(spec: &Spec, queued: bool) -> syn::Ident {
    format_ident!(
        "__{}{}",
        spec.name,
        if queued { "Queued" } else { "Direct" }
    )
}

pub(super) fn case(name: &syn::Ident, variant: &syn::Ident) -> syn::Ident {
    format_ident!("{}{}Case", name, variant)
}

pub(super) fn end(task: serve::Task<'_, '_>, ends: &mut (bool, bool)) -> (syn::Ident, bool) {
    if task.quota().is_some() {
        (task.phase("End"), true)
    } else if task.is_stream() {
        (format_ident!("EndAsync"), !mem::replace(&mut ends.0, true))
    } else {
        (format_ident!("EndSync"), !mem::replace(&mut ends.1, true))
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
    let h1 = &paths.h1;
    let core = &paths.core;
    let flat = name(spec, false);
    let slot = quote!(#core::o3::mem::slot);
    let child = quote!(#ns::dope_fiber::task::context::Child);
    let lifetime = (!exec.fibers().is_empty()).then(|| quote!('d,));
    let mut params = Vec::new();
    let mut args = Vec::new();
    let mut variants = Vec::new();
    let mut ends = (false, false);
    let mut cases = Vec::new();
    let mut impls = Vec::new();
    let state = spec.state.ty();
    for task in exec.queued() {
        let case = case(&flat, &task.phase("Task"));
        cases.push(quote! {
            #[derive(Clone, Copy)]
            struct #case;
        });
        if let serve::Mode::Fiber { fiber, .. } = &task.route.mode {
            let future = self::case(&flat, &task.phase("Future"));
            let f = task.phase("F");
            let o = task.phase("O");
            let actual = &fiber.future;
            let output = quote!(<#actual as #ns::dope_fiber::task::Fiber<'d>>::Output);
            let id = quote!(#core::request::Id<'d>);
            let context = quote!(#h1::wire::response::Context);
            params.push(quote!(#f));
            params.push(quote!(#o));
            args.push(quote!(#actual));
            args.push(output);
            cases.push(quote!(struct #future;));
            variants.push(quote!(#child<#f, (#id, #context)>));
            impls.push((
                quote!((#future, #f, #id, #context)),
                quote!(#child { child: value.1, metadata: (value.2, value.3) }),
            ));
            variants.push(quote!(#child<(), (#o, #id, #context)>));
            impls.push((
                quote!((#case, #o, #id, #context)),
                quote!(#child { child: (), metadata: (value.1, value.2, value.3) }),
            ));
            if !task.route.is_streaming() {
                continue;
            }
        }
        let route = task.route();
        let route = quote!(<#route as #core::manifold::Route<#state>>);
        args.push(quote!(#route::Stream<'d>));
        args.push(quote!(<#route::Stream<'d> as #core::http::payload::response::dispatch::Extent<#route::Kind>>::Count));
        let s = task.phase("S");
        let count = task.phase("Count");
        let (end, emit) = end(task, &mut ends);
        params.push(quote!(#s));
        params.push(quote!(#count));
        variants.push(quote!(#child<#s, #count>));
        impls.push((
            quote!(#core::manifold::task::Body<#case, (#s, #count)>),
            quote!(#child { child: value.stream.0, metadata: value.stream.1 }),
        ));
        if emit {
            let end_case = self::case(&flat, &end);
            cases.push(quote! {
                #[derive(Clone, Copy)]
                struct #end_case;
            });
            variants.push(quote!(#end_case));
            impls.push((quote!(#end_case), quote!(value)));
        }
    }
    if variants.is_empty() {
        return Flat::empty(flat);
    }
    let count = variants.len();
    let word = serve::tag_repr(count);
    let shape = shape(&slot, &variants);
    let impls = impls.into_iter().enumerate().map(|(idx, (source, body))| {
        let path = path(&slot, idx, count);
        quote! {
            impl<#lifetime #(#params),*> ::core::convert::From<#source>
                for #flat<#lifetime #(#params),*>
            {
                fn from(value: #source) -> Self {
                    Self { task: #slot::Sum::new::<#path>(#body) }
                }
            }
        }
    });
    Flat {
        definition: quote! {
            #(#cases)*
            #[::pin_project::pin_project]
            struct #flat<#lifetime #(#params),*> {
                #[pin]
                task: #slot::Sum<#shape, #word>,
            }
            #(#impls)*
        },
        ty: quote!(#flat<#lifetime #(#args),*>),
        inferred: TokenStream::new(),
        name: flat,
    }
}
