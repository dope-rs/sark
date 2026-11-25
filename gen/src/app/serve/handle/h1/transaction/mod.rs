use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use crate::{app::serve::handle::H1Plan, runtime::paths::Paths};

pub(super) fn destination(name: &syn::Ident) -> syn::Ident {
    format_ident!("{}Destination", name)
}

pub(super) fn build(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
    _: &H1Plan<'_, '_>,
    flat: &crate::app::serve::flat::Flat,
    name: &syn::Ident,
) -> TokenStream {
    let h1 = &paths.h1;
    let target = destination(name);
    let mut streams = Vec::new();
    for task in context.exec.tasks().iter().copied() {
        let asynchronous = match &task.route.mode {
            crate::app::serve::Mode::Stream { .. } => false,
            crate::app::serve::Mode::Fiber { fiber, .. } if fiber.stream => true,
            _ => continue,
        };
        streams.push(streaming(paths, context.plan.spec, flat, &target, task, asynchronous));
    }
    let declaration = (!streams.is_empty()).then(|| quote! {
        struct #target<A, R> {
            storage: A,
            marker: ::core::marker::PhantomData<fn() -> R>,
        }
    });
    quote! {
        use #h1::wire::output::Transaction as #name;
        #declaration
        #( #streams )*
    }
}

fn streaming(
    paths: &Paths,
    spec: &crate::app::spec::Spec,
    flat: &crate::app::serve::flat::Flat,
    target: &syn::Ident,
    task: crate::app::serve::Task<'_, '_>,
    asynchronous: bool,
) -> TokenStream {
    let h1 = &paths.h1;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let mut scope = spec.request_scope(core::iter::once(task.route.entry));
    let slot_arguments = scope.application();
    let slot = task.request();
    let slot_bounds = spec.request_bounds(paths, core::iter::once(task.route.entry));
    scope.include([syn::Lifetime::new("'d", proc_macro2::Span::call_site())]);
    let [admit, brand] = scope.lives(["__tx_admit", "__tx_brand"]);
    let [domain] = scope.idents(["__TxDomain"]);
    let [stream, id, admission] = scope.locals(["stream", "id", "admission"]);
    let lives = &scope.lifetimes;
    let parameters = &scope.parameters;
    let flat_parameters = &flat.parameters;
    let flat_type = &flat.generic;
    let phase = crate::app::serve::flat::name(spec, false);
    let body = task.phase("Body");
    let stream_type = task.phase("S");
    let (storage, ready, extra_lives, extra_parameters, insert) = if asynchronous {
        (
            quote!(::core::ptr::NonNull<#flat_type>),
            quote!(()),
            TokenStream::new(),
            TokenStream::new(),
            quote! {
                // SAFETY: the original member is exclusively loaned and its old
                // value is retired before this destination is constructed.
                unsafe {
                    ::core::ptr::write(self.storage.as_ptr(), #phase::#body { stream: #stream });
                }
                Some(())
            },
        )
    } else {
        (
            quote!(Option<#fiber::dope_fiber::task::storage::fixed::direct::Admit<
                #admit, #brand, 'd, #flat_type, #domain,
                #http::o3::depot::arena::slab::storage::Heap,
            >>),
            quote!(#fiber::dope_fiber::task::storage::fixed::Id<#brand, 'd, #domain>),
            quote!(#admit, #brand,),
            quote!(#domain,),
            quote! {
                match self.storage {
                    Some(#admission) => {
                        let #id = #admission.insert(#phase::#body { stream: #stream });
                        Some(#id)
                    }
                    None => {
                        drop(#stream);
                        None
                    }
                }
            },
        )
    };
    quote! {
        impl<
            #( #lives, )* #extra_lives
            #( #parameters, )* #flat_parameters, #extra_parameters
        > #h1::wire::output::Destination
            for #target<#storage, #slot #slot_arguments>
        where
            #slot_bounds
        {
            type Stream = #stream_type;
            type Key = #ready;

            fn insert(self, #stream: Self::Stream) -> Option<Self::Key> {
                #insert
            }
        }
    }
}
