use crate::{
    app::{
        serve::handle::{
            self,
            task::h2::{field_type, product, product_generics},
        },
        spec,
    },
    runtime::paths::Paths,
    types::Generics,
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

pub(super) fn lane_views(
    input: &syn::ItemEnum,
    context: &handle::Context<'_, '_, '_>,
) -> TokenStream {
    let phase = format_ident!("{}Phase", input.ident);
    let count = input.variants.len().saturating_sub(1);
    let repr = if u8::try_from(count).is_ok() {
        quote!(u8)
    } else if u16::try_from(count).is_ok() {
        quote!(u16)
    } else if u32::try_from(count).is_ok() {
        quote!(u32)
    } else {
        quote!(usize)
    };
    let mut build = Vec::new();
    let mut guarded = Vec::new();
    for item in &context.plan.entries {
        if item.kind == spec::Kind::Fiber {
            for suffix in ["Open", "Build"] {
                build.push(format_ident!("{}{suffix}", item.prepared));
            }
        }
        if !item.entry.guards.is_empty() {
            for suffix in ["GuardedOpen", "GuardedClosed"] {
                guarded.push(format_ident!("{}{suffix}", item.prepared));
            }
        }
    }
    let mut decls = TokenStream::new();
    for (suffix, cases) in [("Build", build), ("Guarded", guarded)] {
        let name = format_ident!("{}{suffix}", input.ident);
        decls.extend(if cases.is_empty() {
            quote!(type #name=::core::convert::Infallible;)
        } else {
            quote! {
                #[derive(Clone,Copy)]
                #[repr(#repr)]
                enum #name { #(#cases = #phase::#cases as #repr,)* }
            }
        });
    }
    decls
}

fn emit_incoming(paths: &Paths, input: &syn::ItemEnum) -> syn::Result<TokenStream> {
    let name = &input.ident;
    let visible = &input.vis;
    let phase = format_ident!("{name}Phase");
    let core = &paths.core;
    let h2 = &paths.h2;
    let all = Generics::new(input.generics.clone());
    let def = all.declaration();
    let call_a = all.application();
    let preds = &all.predicates;
    let conds = (!preds.is_empty()).then(|| quote!(where #(#preds,)*));
    let repr = if u8::try_from(input.variants.len().saturating_sub(1)).is_ok() {
        quote!(u8)
    } else if u16::try_from(input.variants.len().saturating_sub(1)).is_ok() {
        quote!(u16)
    } else if u32::try_from(input.variants.len().saturating_sub(1)).is_ok() {
        quote!(u32)
    } else {
        quote!(usize)
    };
    let mut products = Vec::new();
    let mut members = Vec::new();
    let mut phases = Vec::new();
    let mut drops = Vec::new();
    for (index, variant) in input.variants.iter().enumerate() {
        let case = &variant.ident;
        let product = format_ident!("{name}{case}");
        let member = format_ident!("v{index}");
        let selected = product_generics(input, variant);
        let sel_def = selected.declaration();
        let sel_args = selected.application();
        let sel_pred = &selected.predicates;
        let sel_cond = (!sel_pred.is_empty()).then(|| quote!(where #(#sel_pred,)*));
        let label = case.to_string();
        let body = match label.as_str() {
            "Status" => quote!(#h2::server::response::raw::Status<#phase>),
            "Head" => quote!(#h2::server::response::raw::HeadLayout<'d,#phase>),
            "Body" => {
                let state = field_type(variant, "state")?;
                quote!(#h2::server::response::raw::BodyLayout<'d,#phase,#state>)
            }
            "End" | "Task" => quote!(#phase),
            "DuplexHead" | "Duplex" => {
                let value = field_type(variant, "input")?;
                quote!(#h2::server::response::active::raw::DuplexState<#phase,#value>)
            }
            _ if label.ends_with("Fixed") => {
                let output = field_type(variant, "output")?;
                quote!(#core::manifold::task::Fixed<'d,#phase,#output>)
            }
            _ if variant.fields.iter().any(|field| {
                field
                    .ident
                    .as_ref()
                    .is_some_and(|id| id == "nonempty_content_length")
            }) =>
            {
                let head = field_type(variant, "head")?;
                let body = field_type(variant, "body")?;
                quote!(#h2::server::response::opening::raw::Duplex<'d,#phase,#head,#body>)
            }
            _ => {
                let head = field_type(variant, "head")?;
                let body = field_type(variant, "body")?;
                let prefix = field_type(variant, "prefix")?;
                quote!(#core::decode::raw::Buffered<#phase,#head,#body,#prefix>)
            }
        };
        products.push(quote!(type #product #sel_def #sel_cond = #body;));
        members.push(quote!(#member: ::core::mem::ManuallyDrop<#product #sel_args>,));
        phases.push(quote!(#case,));
        drops.push(quote! {
            #phase::#case => unsafe { ::core::mem::ManuallyDrop::drop(&mut self.#member) },
        });
    }
    Ok(quote! {
        #[derive(Clone, Copy)]
        #[repr(#repr)]
        #visible enum #phase { #(#phases)* }
        #(#products)*
        #[repr(C)]
        #visible union #name #def #conds {
            tag: #phase,
            #(#members)*
        }
        impl #def Drop for #name #call_a #conds {
            fn drop(&mut self) {
                match unsafe { self.tag } { #(#drops)* }
            }
        }
    })
}

pub(super) fn incoming_definition(
    paths: &Paths,
    spec: &spec::Spec,
    input: &syn::ItemEnum,
    ty: &TokenStream,
    task: bool,
) -> syn::Result<TokenStream> {
    let h2 = &paths.h2;
    let core = &paths.core;
    let (state_b, argument, state) = if task {
        (
            quote!(#core::manifold::task::response::State),
            quote!(value),
            quote! {
                match value {
                    #core::manifold::task::response::State::Complete(value) =>
                        #core::manifold::task::response::State::Complete(*value),
                    #core::manifold::task::response::State::Streaming =>
                        #core::manifold::task::response::State::Streaming,
                }
            },
        )
    } else {
        (
            quote!(()),
            quote!(_),
            quote!(#core::manifold::task::response::State::Complete(#core::life::Outcome::Completed)),
        )
    };
    let def = emit_incoming(paths, input)?;
    let reset = reset_definition(paths, spec, input)?;
    let phase_t = format_ident!("{}Phase", input.ident);
    let generics = Generics::new(input.generics.clone());
    let decl = generics.declaration();
    let preds = &generics.predicates;
    Ok(quote! {
        #def
        unsafe impl #decl #h2::server::task::raw::Incoming<'d> for #ty
        where #(#preds,)* {
            #reset
            type HeadTag = #phase_t;
            type BodyTag = #phase_t;
            type BodyState = #state_b;
            fn state(#argument: &Self::BodyState) -> #core::manifold::task::response::State { #state }
            const HEAD: Self::HeadTag = #phase_t::Head;
            const STATUS: Self::HeadTag = #phase_t::Status;
            const BODY: Self::BodyTag = #phase_t::Body;
        }
    })
}

fn reset_definition(
    paths: &Paths,
    spec: &spec::Spec,
    input: &syn::ItemEnum,
) -> syn::Result<TokenStream> {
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
    let name = &input.ident;
    let phase = format_ident!("{}Phase", name);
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
    ] = spec.state_generics.locals([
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
            if let Some(#write_v) = #conn_v.streams().retire(#key_v, #code_v) {
                #write_v.release(#mode_v, #owner_v, #http::owner::cause::Staging::Reset);
            }
        }
    };
    let mut arms = Vec::new();
    for variant in &input.variants {
        let case = &variant.ident;
        let label = case.to_string();
        let selected = product(input, variant);
        let tail = quote!(#owner_v, #key_v, #mode_v, #code_v);
        let op = match label.as_str() {
            "Status" | "End" | "Task" => quote! {
                #retire
                #input_v.into_uninit();
                return Ok(());
            },
            "Body" => quote! {
                let #ptr_v = #ptr_v.cast::<#selected>();
                let #wait_v = unsafe { #input_v.project(::core::ptr::NonNull::new_unchecked(
                    ::core::ptr::addr_of_mut!((*#ptr_v.as_ptr()).pending),
                )) };
                #h2::server::response::raw::Pending::release::<_,_,_,_,_,#local,#closed>(#wait_v, #conn_v, #tail);
                return Ok(());
            },
            "Head" | "DuplexHead" | "Duplex" => {
                let head = label != "Duplex";
                let duplex = label != "Head";
                let field = format_ident!("{}", if duplex { "input" } else { "head" });
                quote! {
                    let #ptr_v = #ptr_v.cast::<#selected>();
                    let #output_v = unsafe { #input_v.project(::core::ptr::NonNull::new_unchecked(
                        ::core::ptr::addr_of_mut!((*#ptr_v.as_ptr()).#field),
                    )) };
                    unsafe { #conn_v.streams().release::<_,_,_,_,#head,#duplex,#local,#closed>(#output_v, #tail) };
                    return Ok(());
                }
            }
            _ if label.ends_with("Fixed") => quote! {
                let #ptr_v = #ptr_v.cast::<#selected>();
                let #output_v = unsafe { #input_v.project(::core::ptr::NonNull::new_unchecked(
                    ::core::ptr::addr_of_mut!((*#ptr_v.as_ptr()).output),
                )) };
                unsafe { #conn_v.streams().release::<_,_,_,_,false,false,#local,#closed>(#output_v, #tail) };
                return Ok(());
            },
            _ if label.ends_with("Ready")
                || variant.fields.iter().any(|field| {
                    field
                        .ident
                        .as_ref()
                        .is_some_and(|name| name == "nonempty_content_length")
                }) =>
            {
                quote! {
                    unsafe { #input_v.project(#ptr_v.cast::<#selected>()) };
                }
            }
            _ => quote! {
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
    Ok(quote! {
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
    })
}
