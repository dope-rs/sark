use crate::{
    app::{
        serve::handle::{
            self,
            task::h2::{Input, input::Variant},
        },
        spec,
    },
    runtime::paths::Paths,
};
use proc_macro2::TokenStream;
use quote::quote;

pub(super) fn incoming_definition(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    input: &Input<'_>,
    ty: &TokenStream,
    (decl, preds): (&TokenStream, &TokenStream),
    mut variants: TokenStream,
    phases: Vec<(Variant, Option<Variant>)>,
) -> TokenStream {
    let h2 = &paths.h2;
    let core = &paths.core;
    let phase = &input.phase;
    let spec = context.plan.spec;
    let visible = spec.vis.item([]);
    let [value, state, origin] = spec
        .state_generics
        .idents(["__value", "__state", "__Origin"]);
    let charged = &input.charged;
    let bound = quote!(<#decl #origin: #core::body::credit::Origin>);
    let decl = if charged.is_empty() {
        quote!(<#decl>)
    } else {
        bound.clone()
    };
    let status = quote!(#core::http::payload::response::status::Code);
    let head = quote!(#h2::server::response::Head<'d>);
    let pending = quote!(#h2::server::response::Pending<'d>);
    let body = quote!(#core::manifold::task::response::State);
    let mut markers = TokenStream::new();
    for (enabled, end, name) in [
        (context.plan.tasks.bodies, true, quote!(End)),
        (context.plan.tasks.streams, false, quote!(Task)),
    ] {
        if enabled {
            variants.extend(quote!(#name,));
            markers.extend(quote! {
                impl #decl #h2::server::task::run::Marker<#end> for #ty #preds {
                    const VALUE: Self = Self::#name;
                }
            });
        }
    }
    for (case, (Variant(open, active), end)) in phases.into_iter().enumerate() {
        markers.extend(quote! {
            impl #decl #h2::server::response::opening::Opening<#case,#active> for #ty #preds {
                fn from_open(#value: #active) -> Self { Self::#open(#value) }
                fn open_mut(&mut self) -> &mut #active {
                    let Self::#open(#value) = self else { ::core::unreachable!("phase") };
                    #value
                }
                fn into_open(self) -> #active {
                    let Self::#open(#value) = self else { ::core::unreachable!("phase") };
                    #value
                }
            }
        });
        if let Some(Variant(done, end)) = end {
            markers.extend(quote! {
                impl #decl #h2::server::task::Phase<#case,#end> for #ty #preds {
                    fn from_end(#value: #end) -> Self { Self::#done(#value) }
                }
            });
        }
    }
    let fixed = input.routes.iter().filter_map(|route| {
        let (name, reply, case) = route.fixed.as_ref()?;
        let output = quote!(#core::manifold::task::Head<#case, #reply, #core::request::Id<'d>>);
        Some(quote! {
            impl #decl ::core::convert::From<#output> for #ty #preds {
                fn from(#value: #output) -> Self {
                    Self::#name(#value.id, #value.completed)
                }
            }
        })
    });
    let held = input.duplex.as_ref().map(|data| {
        let active = quote!(#h2::server::response::active);
        let owner = quote!(#active::DuplexState<#data>);
        variants.extend(quote!(Duplex(#owner),));
        quote! {
            impl #decl #active::Held<#data> for #ty #preds {
                fn held_mut(&mut self) -> &mut #owner {
                    match self {
                        Self::Duplex(#value) => #value,
                        _ => ::core::unreachable!("duplex"),
                    }
                }
                fn into_held(self) -> #owner {
                    match self {
                        Self::Duplex(#value) => #value,
                        _ => ::core::unreachable!("duplex"),
                    }
                }
                fn begin(#value: #owner) -> Self {
                    Self::Duplex(#value)
                }
            }
        }
    });
    let reset = reset_definition(paths, spec, input);
    quote! {
        #visible enum #phase #decl #preds {
            #variants
            Status(#status),
            Head(#head),
            Body(#pending, #body),
        }
        #markers
        #(#fixed)*
        #held
        impl #bound #h2::server::task::run::Reset<'d,#origin> for #ty #preds {
            fn release(self) -> #core::body::credit::Release<#origin> {
                match self {
                    #(Self::#charged(#value) => #value.release(),)*
                    _ => ::core::unreachable!("credit"),
                }
            }
            #reset
        }
        impl #decl #h2::server::task::run::Incoming<'d> for #ty #preds {
            type BodyState = #body;
            fn status(#value: #status) -> Self {
                Self::Status(#value)
            }
            fn head(#value: #head) -> Self {
                Self::Head(#value)
            }
            fn head_mut(&mut self) -> &mut #head {
                match self {
                    Self::Head(#value) => #value,
                    _ => ::core::unreachable!("head"),
                }
            }
            fn body(#value: #pending, #state: #body) -> Self {
                Self::Body(#value, #state)
            }
            fn body_mut(&mut self) -> (&mut #pending, &Self::BodyState) {
                match self {
                    Self::Body(#value, #state) => (#value, #state),
                    _ => ::core::unreachable!("body"),
                }
            }
            fn state(#value: &Self::BodyState) -> #body {
                match #value {
                    #body::Complete(#state) => #body::Complete(*#state),
                    #body::Streaming => #body::Streaming,
                }
            }
        }
    }
}

fn reset_definition(paths: &Paths, spec: &spec::Spec, input: &Input<'_>) -> TokenStream {
    let names = &spec.state_generics;
    let [owner_t, fields, evidence, origin, mode_t, local, closed] = names.idents([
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
    let key_ty = paths.h2_key();
    let [row, ledger, conn, owner, key, mode, code] = names.idents([
        "__reset_input",
        "__reset_ledger",
        "__reset_connection",
        "__reset_owner",
        "__reset_key",
        "__reset_mode",
        "__reset_code",
    ]);
    let [claim, value, head, pending] = names.idents([
        "__reset_claim",
        "__reset_output",
        "__reset_head",
        "__reset_pending",
    ]);
    let tail = quote!(#owner, #key, #mode, #code);
    let release =
        quote!(<Self as #h2::server::task::run::Incoming<'d>>::release::<_,_,_,#local,#closed>);
    let charged = &input.charged;
    let fixed = input.routes.iter().filter_map(|route| {
        let (variant, ..) = route.fixed.as_ref()?;
        Some(quote! {
            Self::#variant(_, #value) => {
                #release(#conn.egress(), (#value, None), #tail, false);
                return Ok(());
            }
        })
    });
    let duplex = input.duplex.is_some().then(|| {
        quote! {
            Self::Duplex(#value) => {
                let (#value, #claim, #head) = #value.into_parts();
                #release(#conn.egress(), (#value, Some(#claim)), #tail, #head);
                return Ok(());
            }
        }
    });
    quote! {
        fn reset<#owner_t: Copy, #fields, #evidence, #mode_t, const #local: bool, const #closed: bool>(
            #row: Self,
            #ledger: &mut #core::body::credit::Ledger<'_, #origin>,
            #conn: &mut #h2::conn::machine::Connection<'d,#core::http::field::metadata::block::Plan,#fields,
                #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,#core::http::field::metadata::section::rules::RejectPush,#evidence>,
            #owner: #owner_t, #key: #key_ty, #mode: &mut #mode_t, #code: #h2::frame::numbers::ErrorCode,
        ) -> Result<(), #core::body::credit::Error>
        where #fields: #core::http::field::metadata::section::rules::Policy,
            #evidence: #h2::conn::event::Evidence,
            #mode_t: #core::life::Mode<#owner_t,#key_ty>,
        {
            match #row {
                Self::Head(#value) => {
                    #release(#conn.egress(), (#value, None), #tail, true);
                    return Ok(());
                }
                Self::Body(#pending, _) => {
                    #pending.settle::<_,_,#local,#closed>(#conn.egress(), #tail);
                    return Ok(());
                }
                #(#fixed)*
                #duplex
                #(Self::#charged(#value) => #value.release().try_abandon(
                    #ledger, &mut #mode.body(#core::life::exchange::Id::new(#owner, #key)),
                )?,)*
                _ => ::core::mem::drop(#row),
            }
            #release(#conn.egress(), ((), None), #tail, false);
            Ok(())
        }
    }
}
