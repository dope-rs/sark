use crate::{
    app::{
        serve::{
            handle::{
                self,
                task::h2::input::{Input, Products, Reset},
            },
            tag_repr,
        },
        spec,
    },
    runtime::paths::Paths,
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

fn lane_views(name: &syn::Ident, input: &Input<'_>, repr: &syn::Ident) -> TokenStream {
    let phase = &input.phase;
    let mut build = TokenStream::new();
    let mut guarded = TokenStream::new();
    for route in &input.routes {
        let tags = |pair: &[_; 2]| quote!(#(#pair = #phase::#pair as #repr,)*);
        if route.item.kind == spec::Kind::Fiber {
            build.extend(tags(&route.phases));
        }
        if let Some(guard) = &route.guard {
            guarded.extend(tags(&guard.phases));
        }
    }
    let mut decls = TokenStream::new();
    for (suffix, cases) in [("Build", build), ("Guarded", guarded)] {
        let name = format_ident!("{name}{suffix}");
        decls.extend(if cases.is_empty() {
            quote!(type #name=::core::convert::Infallible;)
        } else {
            quote! {
                #[derive(Clone,Copy)]
                #[repr(#repr)]
                enum #name { #cases }
            }
        });
    }
    decls
}

pub(super) fn incoming_definition(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    input: &Input<'_>,
    ty: &TokenStream,
    prods: Products,
) -> TokenStream {
    let Products { name, scope, defs } = prods;
    let h2 = &paths.h2;
    let core = &paths.core;
    let phase = &input.phase;
    let visible = context.plan.spec.vis.item([phase, &name]);
    let decl = scope.declaration();
    let call_a = scope.application();
    let preds = &scope.predicates;
    let conds = (!preds.is_empty()).then(|| quote!(where #(#preds,)*));
    let mut members = Vec::new();
    let mut phases = TokenStream::new();
    let mut drops = TokenStream::new();
    for (index, case) in input.cases().enumerate() {
        let member = format_ident!("v{index}");
        let ty = &case.ty;
        members.push(quote!(#member: ::core::mem::ManuallyDrop<#ty>,));
        phases.extend(quote!(#case,));
        drops.extend(quote! {
            #phase::#case => unsafe { ::core::mem::ManuallyDrop::drop(&mut self.#member) },
        });
    }
    let repr = tag_repr(members.len().saturating_sub(1));
    let reset = reset_definition(paths, context.plan.spec, input);
    let views = lane_views(&name, input, &repr);
    quote! {
        #[derive(Clone, Copy)]
        #[repr(#repr)]
        #visible enum #phase { #phases }
        #defs
        #[repr(C)]
        #visible union #name #decl #conds {
            tag: #phase,
            #(#members)*
        }
        impl #decl Drop for #name #call_a #conds {
            fn drop(&mut self) {
                match unsafe { self.tag } { #drops }
            }
        }
        unsafe impl #decl #h2::server::task::raw::Incoming<'d> for #ty
        where #(#preds,)* {
            #reset
            type Tag = #phase;
            type BufferedPrefix = ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>;
            type BodyState = #core::manifold::task::response::State;
            fn state(value: &Self::BodyState) -> #core::manifold::task::response::State {
                match value {
                    #core::manifold::task::response::State::Complete(value) =>
                        #core::manifold::task::response::State::Complete(*value),
                    #core::manifold::task::response::State::Streaming =>
                        #core::manifold::task::response::State::Streaming,
                }
            }
            const HEAD: Self::Tag = #phase::Head;
            const STATUS: Self::Tag = #phase::Status;
            const BODY: Self::Tag = #phase::Body;
        }
        #views
    }
}

fn reset_definition(paths: &Paths, spec: &spec::Spec, input: &Input<'_>) -> TokenStream {
    let phase = &input.phase;
    let [owner_t, fields, evidence, origin, mode_t, local, closed] = spec.state_generics.idents([
        "__Owner",
        "__Fields",
        "__Evidence",
        "__Origin",
        "__Mode",
        "__Local",
        "__Closed",
    ]);
    let core = &paths.core;
    let h2 = &paths.h2;
    let http = &paths.http;
    let [
        input_v,
        ledger_v,
        conn_v,
        owner_v,
        key_v,
        mode_v,
        code_v,
        ptr_v,
        output_v,
        wait_v,
        write_v,
        error_v,
    ] = spec.state_generics.idents([
        "__reset_input",
        "__reset_ledger",
        "__reset_connection",
        "__reset_owner",
        "__reset_key",
        "__reset_mode",
        "__reset_code",
        "__reset_pointer",
        "__reset_output",
        "__reset_pending",
        "__reset_retired",
        "__reset_error",
    ]);
    let retire = quote! {
        if #local && !#closed {
            if let Some(#write_v) = #conn_v.egress().retire(#key_v, #code_v) {
                #write_v.release(#mode_v, #owner_v, #http::owner::cause::Staging::Reset);
            }
        }
    };
    let mut arms = Vec::new();
    let tail = quote!(#owner_v, #key_v, #mode_v, #code_v);
    for case in input.cases() {
        let selected = &case.ty;
        let op = match case.reset {
            Reset::Retire => quote! {
                #retire
                #input_v.into_uninit();
                return Ok(());
            },
            Reset::Pending => quote! {
                let #ptr_v = #ptr_v.cast::<#selected>();
                let #wait_v = unsafe { #input_v.project(::core::ptr::NonNull::new_unchecked(
                    ::core::ptr::addr_of_mut!((*#ptr_v.as_ptr()).pending),
                )) };
                #h2::server::response::raw::Pending::release::<_,_,_,#local,#closed>(#wait_v, #conn_v.egress(), #tail);
                return Ok(());
            },
            Reset::Output { head, duplex } => {
                let field = match (head, duplex) {
                    (_, true) => quote!(input),
                    (true, false) => quote!(head),
                    (false, false) => quote!(output),
                };
                quote! {
                    let #ptr_v = #ptr_v.cast::<#selected>();
                    let #output_v = unsafe { #input_v.project(::core::ptr::NonNull::new_unchecked(
                        ::core::ptr::addr_of_mut!((*#ptr_v.as_ptr()).#field),
                    )) };
                    unsafe { Self::release::<_,_,_,_,#head,#duplex,#local,#closed>(#conn_v.egress(), #output_v, #tail) };
                    return Ok(());
                }
            }
            Reset::Discard => {
                quote! {
                    unsafe { #input_v.project(#ptr_v.cast::<#selected>()) };
                }
            }
            Reset::Abandon => quote! {
                let #input_v = unsafe { #input_v.project(#ptr_v.cast::<#selected>()) };
                if let Err(#error_v) = #input_v.release().try_abandon(
                    #ledger_v, &mut #mode_v.body(#core::life::exchange::Id::new(#owner_v, #key_v)),
                ) {
                    return Err(#h2::server::payload::Error::Body(#core::body::Error::Credit(#error_v)));
                }
            },
        };
        arms.push(quote!(#phase::#case => { #op },));
    }
    quote! {
        fn reset<#owner_t: Copy, #fields, #evidence, #origin, #mode_t, const #local: bool, const #closed: bool>(
            mut #input_v: #core::body::credit::raw::Loan<#core::o3::mem::slot::Occupied<'_, Self>, #origin>,
             #ledger_v: &mut #core::body::credit::raw::Ledger<'_, #origin>,
             #conn_v: &mut #h2::conn::machine::Connection<'d,#http::field::metadata::block::Plan,#fields,
                #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,#http::field::metadata::section::rules::RejectPush,#evidence>,
             #owner_v: #owner_t, #key_v: #h2::stream::Key,  #mode_v: &mut #mode_t, #code_v: #h2::frame::numbers::ErrorCode,
        ) -> Result<(), #h2::server::payload::Error>
        where #fields: #http::field::metadata::section::rules::Policy,
            #evidence: #h2::conn::event::Evidence, #origin: #core::body::credit::Origin,
            #mode_t: #core::life::Mode<#owner_t,#h2::stream::Key>,
        {
            let #ptr_v = #input_v.as_mut_ptr();
            match unsafe { ::core::ptr::addr_of!((*#ptr_v.as_ptr()).tag).read() } { #(#arms)* }
            #retire
            Ok(())
        }
    }
}
