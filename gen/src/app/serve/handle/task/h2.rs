use proc_macro2::{Ident, TokenStream};
use quote::{format_ident, quote};

use crate::{
    app::{
        route::Method,
        serve::{
            self, flat,
            handle::{self, head, task::body},
        },
        spec,
    },
    macros::tokens::local,
    runtime::paths::{Path, Paths},
    types::Generics,
};

pub(super) fn task(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    parser: &head::Head,
    h2: &Path,
    queued: &TokenStream,
    ctor: &TokenStream,
) -> syn::Result<(TokenStream, TokenStream)> {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let [
        identity,
        origin,
        fields,
        mode_t,
        report_t,
        count,
        lane,
        prefix,
    ] = names.idents([
        "__ID", "__Origin", "__Fields", "__Mode", "__Report", "__DATA", "__LANE", "__PREFIX",
    ]);
    let [input, ledger, conn, data, boundary, registry, index, limits] = names.locals([
        "__input",
        "__ledger",
        "__connection",
        "__data",
        "__boundary",
        "__registry",
        "__index",
        "__limits",
    ]);
    let [head, requests, key] = names.locals(["__head", "__book", "__key"]);
    let turn = names.local("__turn");
    let data_b = task_events(paths, context, h2)?;
    let build_b = task_poll(paths, context)?;
    let guard_b = task_guard(paths, context, h2)?;
    let output_b = task_response(paths, context, h2, queued, ctor)?;
    let control = names.local("__guard_control");
    let selected = names.local("__guard_turn");
    let reset = quote! {
        #h2::server::task::raw::Worker::released(
            self.as_mut(),#conn,#registry,#index,#turn.owner,#key,#control,#turn.mode,
        );
    };
    let guard_b = if context
        .plan
        .entries
        .iter()
        .any(|item| !item.entry.guards.is_empty())
    {
        quote! {
            let #key=#input.key();
            let (#control,#selected)={#guard_b};
            if let ::core::ops::ControlFlow::Break(#control)=#control { #reset }
            #selected
        }
    } else {
        guard_b
    };
    let starts=[false,true].into_iter().map(|prefixed| -> syn::Result<TokenStream> {
        let (name,param,policy)=if prefixed {
            (quote!(begin_prefix),quote!(const #prefix:usize,),
                quote!(#http::field::metadata::section::rules::RetainRaw<#prefix>))
        } else {
            (quote!(begin),TokenStream::new(),quote!(Self::Plan))
        };
        let body=task_begin(paths,context,parser,h2,!prefixed)?;
        Ok(quote! {
        fn #name<#mode_t,#report_t,#param>(
            mut self: ::core::pin::Pin<&mut Self>,
            #head:#http::field::metadata::section::state::RetainedHead<
                <#policy as #http::field::metadata::section::Policy>::Block,
                #http::field::metadata::section::state::Selected<#policy>,
            >,
            #requests:&mut #h2::server::task::raw::Requests<Self::Incoming,9>,
            #conn:&mut #h2::conn::machine::Connection<
                'd,#h2::ServerRole,#policy,#core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
            >,
            #key:#h2::stream::Key,
            #boundary:#core::manifold::stream::Boundary,
            #registry:&mut Self::Registry,
            #index:&mut Self::Index,
            #limits:&#h2::server::Config,
            #turn:&mut #h2::server::task::raw::Turn<'_, '_, 'd,
                #fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,#mode_t,#report_t>,
        )->Result<::core::ops::ControlFlow<#h2::frame::numbers::ErrorCode>,#h2::conn::Error>
        where
            #mode_t: #core::life::Mode<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>, #h2::stream::Key, Observer: #h2::server::task::timers::Transitions>,
            #report_t:#h2::server::app::Response<#core::life::exchange::Id<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,#h2::stream::Key>>,
        { #body }
        })
    }).collect::<syn::Result<Vec<_>>>()?;
    Ok((
        quote!(#(#starts)*),
        quote! {
            fn data<#origin:#core::body::credit::Origin,#fields,#mode_t,#report_t,const #count:usize>(
                mut self: ::core::pin::Pin<&mut Self>,
                mut #input:#core::body::credit::raw::Loan<
                    #core::o3::mem::slot::Occupied<'_,#core::manifold::schedule::Entry<
                        '_,#h2::stream::Key,Self::Incoming,9,
                    >>,#origin,
                >,
                #ledger:&mut #core::body::credit::raw::Ledger<'_,#origin>,
                #conn:&mut #h2::conn::machine::Connection<
                    'd,#h2::ServerRole,#fields,#core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                >,
                #data:[#h2::conn::event::raw::DataPayload<'d>;#count],
                #boundary:#core::manifold::stream::Boundary,
                #registry:&mut Self::Registry,
                #index:&mut Self::Index,
                #limits:&#h2::server::Config,
                #turn:&mut #h2::server::task::raw::Turn<'_, '_, 'd,
                    #fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,#mode_t,#report_t>,
            )->#core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
            where
                #fields:#http::field::metadata::section::rules::Policy,
                #mode_t: #core::life::Mode<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>, #h2::stream::Key, Observer: #h2::server::task::timers::Transitions>,
                #report_t:#h2::server::app::Response<#core::life::exchange::Id<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,#h2::stream::Key>>,
            { #data_b }

            unsafe fn select<#origin:#core::body::credit::Origin,#fields,#mode_t,#report_t,const #lane:usize>(
                mut self: ::core::pin::Pin<&mut Self>,
                mut #input:#core::body::credit::raw::Loan<
                    #core::o3::mem::slot::Occupied<'_,#core::manifold::schedule::Entry<
                        '_,#h2::stream::Key,Self::Incoming,9,
                    >>,#origin,
                >,
                #ledger:&mut #core::body::credit::raw::Ledger<'_,#origin>,
                #conn:&mut #h2::conn::machine::Connection<
                    'd,#h2::ServerRole,#fields,#core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                >,
                #registry:&mut Self::Registry,
                #index:&mut Self::Index,
                #limits:&#h2::server::Config,
                #turn:&mut #h2::server::task::raw::Turn<'_, '_, 'd,
                    #fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,#mode_t,#report_t>,
            )->#core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
            where
                #fields:#http::field::metadata::section::rules::Policy,
                #mode_t: #core::life::Mode<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>, #h2::stream::Key, Observer: #h2::server::task::timers::Transitions>,
                #report_t:#h2::server::app::Response<#core::life::exchange::Id<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,#h2::stream::Key>>,
            {
                if #lane==7 { #build_b }
                else if #lane==8 { #guard_b }
                else { #output_b }
            }
        },
    ))
}

fn find_case<'a>(input: &'a syn::ItemEnum, name: &Ident) -> syn::Result<&'a syn::Variant> {
    input
        .variants
        .iter()
        .find(|variant| variant.ident == *name)
        .ok_or_else(|| syn::Error::new_spanned(name, "missing request case"))
}

fn field_type<'a>(variant: &'a syn::Variant, name: &str) -> syn::Result<&'a syn::Type> {
    variant
        .fields
        .iter()
        .find(|field| field.ident.as_ref().is_some_and(|ident| ident == name))
        .map(|field| &field.ty)
        .ok_or_else(|| syn::Error::new_spanned(variant, "missing request field"))
}

fn product(input: &syn::ItemEnum, variant: &syn::Variant) -> TokenStream {
    let name = format_ident!("{}{}", input.ident, variant.ident);
    let selected = product_generics(input, variant);
    let call_a = selected.application();
    quote!(#name #call_a)
}

fn product_generics(input: &syn::ItemEnum, variant: &syn::Variant) -> Generics {
    let mut generics = Generics::new(input.generics.clone());
    if matches!(
        variant.ident.to_string().as_str(),
        "Status" | "Head" | "Body" | "End" | "Task"
    ) {
        generics.predicates.clear();
    }
    generics.used_by(variant.fields.iter().map(|field| &field.ty), [], false)
}

fn selected_parts(spec: &spec::Spec, input: &Ident, layout: &TokenStream) -> TokenStream {
    let [metadata, value, row] =
        spec.state_generics
            .locals(["__selected_metadata", "__selected_value", "__selected_row"]);
    quote! {
        let #metadata = #input.as_mut_ptr();
        let #value = unsafe { (*#metadata.as_ptr()).as_mut_ptr() }.cast::<#layout>();
        let #value = unsafe { #input.project(#value) };
        let #row = unsafe { #metadata.as_ptr().read() };
    }
}

fn selected_row(spec: &spec::Spec, input: &Ident) -> TokenStream {
    let [metadata, row] = spec
        .state_generics
        .locals(["__selected_metadata", "__selected_row"]);
    quote! {
        let mut #metadata = ::core::mem::ManuallyDrop::new(#input.into_uninit());
        let #row = unsafe { #metadata.as_mut_ptr().as_mut().assume_init_read() };
    }
}

fn lane_views(input: &syn::ItemEnum, context: &handle::Context<'_, '_, '_>) -> TokenStream {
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
                quote!(#h2::server::response::raw::DuplexState<#phase,#value>)
            }
            _ if label.ends_with("Fixed") => {
                let output = field_type(variant, "output")?;
                quote!(#core::manifold::task::Fixed<'d,#phase,#output>)
            }
            _ if variant.fields.iter().any(|field| {
                field
                    .ident
                    .as_ref()
                    .is_some_and(|id| id == "content_length")
            }) =>
            {
                let head = field_type(variant, "head")?;
                let body = field_type(variant, "body")?;
                quote!(#h2::server::response::raw::Duplex<'d,#phase,#head,#body>)
            }
            _ => {
                let head = field_type(variant, "head")?;
                let body = field_type(variant, "body")?;
                let prefix = field_type(variant, "prefix")?;
                quote!(#core::decode::incoming::raw::Buffered<#phase,#head,#body,#prefix>)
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

fn request_cases(
    paths: &Paths,
    name: &Ident,
    schema: &syn::Type,
    kind: spec::Kind,
    guarded: bool,
    resp_pre: Option<&syn::Type>,
    out_fix: Option<&syn::Type>,
) -> syn::Result<Vec<syn::Variant>> {
    use crate::app::spec::Kind;
    let core = &paths.core;
    let http = &paths.http;
    let h2 = &paths.h2;
    let inline = quote!(::core::convert::Infallible);
    let project = quote!(
        <<#schema as #core::route::Schema>::Head as
            #core::request::Projection<#schema>>::Data<
                #http::field::metadata::section::storage::Bytes>
    );
    let parsed = quote!(#core::request::raw::Parsed<
        #core::request::Head<#http::field::metadata::section::storage::Bytes,
            <#schema as #core::route::Schema>::Frame>, #schema>
    );
    let codec = body::codec(paths, &quote!(#schema), &inline, &inline, kind, false);
    let buffer = if kind == Kind::Fiber {
        quote!(<#codec as #core::body::flow::raw::Codec<'d>>::Buffer)
    } else {
        codec.clone()
    };
    let prefix = match resp_pre {
        Some(ty) => quote!(prefix: ::core::mem::MaybeUninit<#ty>,),
        None => quote!(prefix: (),),
    };
    let dup_pre = quote!(response: ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>,);
    let mut variants = Vec::new();
    if guarded {
        for (suffix, phase) in [
            ("GuardedOpen", quote!(#core::body::admit::Open)),
            ("GuardedClosed", quote!(#core::body::admit::Buffered)),
        ] {
            let variant = format_ident!("{name}{suffix}");
            let body = if kind == Kind::Duplex {
                quote!(#h2::conn::event::Buf<'d>)
            } else {
                quote!(#core::body::flow::raw::Receiver<'d, #buffer, #inline, #inline, #phase,
                    <#buffer as #core::body::flow::raw::Buffer<'d>>::Credit>)
            };
            let length = (kind == Kind::Duplex).then(|| quote!(content_length: Option<usize>,));
            let prefix = if kind == Kind::Duplex {
                &dup_pre
            } else {
                &prefix
            };
            variants.push(syn::parse2(quote! {
                #variant { #prefix head: #parsed, #length body: #body }
            })?);
        }
    }
    match kind {
        Kind::Sync | Kind::Stream => {
            for (suffix, phase, account) in [
                (
                    "Open",
                    quote!(#core::body::admit::Open),
                    quote!(<#buffer as #core::body::flow::raw::Buffer<'d>>::Credit),
                ),
                (
                    "Ready",
                    quote!(#core::body::admit::Buffered),
                    quote!(<#buffer as #core::body::flow::raw::Buffer<'d>>::Parts),
                ),
            ] {
                let variant = format_ident!("{name}{suffix}");
                variants.push(syn::parse2(quote! {
                    #variant {
                        #prefix
                        head: #project,
                        body: #core::body::flow::raw::Receiver<'d, #buffer, #inline, #inline, #phase, #account>,
                    }
                })?);
            }
        }
        Kind::Fiber => {
            for (suffix, phase) in [
                ("Open", quote!(#core::body::admit::Open)),
                ("Build", quote!(#core::body::admit::Finished)),
            ] {
                let variant = format_ident!("{name}{suffix}");
                variants.push(syn::parse2(quote! {
                    #variant {
                        prefix: #http::request::Id<'d>,
                        head: <#schema as #core::route::Own<'d, #inline, #inline>>::Fields,
                        body: #core::body::flow::raw::Receiver<'d, #codec, #inline, #inline, #phase,
                            <#buffer as #core::body::flow::raw::Buffer<'d>>::Credit>,
                    }
                })?);
            }
            if let Some(output) = out_fix {
                let variant = format_ident!("{name}Fixed");
                variants.push(syn::parse2(quote! {
                    #variant { id: #http::request::Id<'d>, output: #output }
                })?);
            }
        }
        Kind::Duplex => {
            for suffix in ["Open", "Closed"] {
                let variant = format_ident!("{name}{suffix}");
                variants.push(syn::parse2(quote! {
                    #variant {
                        #dup_pre
                        head: #project,
                        content_length: Option<usize>,
                        body: #h2::conn::event::Buf<'d>,
                    }
                })?);
            }
        }
    }
    Ok(variants)
}

fn incoming_definition(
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
                drop(#input_v.into_uninit());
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
                        .is_some_and(|name| name == "content_length")
                }) =>
            {
                quote! {
                    let #input_v = unsafe { #input_v.project(#ptr_v.cast::<#selected>()) };
                    drop(#input_v);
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
             #conn_v: &mut #h2::conn::machine::Connection<'d,#h2::ServerRole,#fields,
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

fn task_input(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
) -> syn::Result<(syn::ItemEnum, TokenStream)> {
    let spec = context.plan.spec;
    let core = &paths.core;
    let http = &paths.http;
    let h2 = &paths.h2;
    let fiber = &paths.fiber;
    let state = spec.state.ty();
    let entries = &context.plan.entries;
    let scope = spec.driver_scope(entries.iter().map(|item| item.entry));
    let lives = &scope.lifetimes;
    let params = &scope.parameters;
    let args = &scope.arguments;
    let outputs = context
        .exec
        .fibers()
        .iter()
        .filter_map(|(task, _)| task.route.entry.inline.as_ref())
        .map(|inline| &inline.output)
        .collect::<Vec<_>>();
    let bounds = spec.scope_bounds(paths, &scope, entries.iter().map(|item| item.entry));
    let source_b = entries.iter().filter(|item| item.kind == spec::Kind::Fiber).map(|item| {
        if let Some(inline) = &item.entry.inline {
            let request = &inline.request;
            quote!(#request: #core::route::Own<'d, ::core::convert::Infallible, ::core::convert::Infallible>,)
        } else {
            let route = &item.entry.route;
            quote!(#route: #fiber::manifold::runtime::TaskRoute<
                'd, #state, ::core::convert::Infallible, ::core::convert::Infallible>,)
        }
    }).collect::<Vec<_>>();
    let sig = if entries.is_empty() {
        quote!('d,)
    } else {
        quote!(#(#lives,)* #(#params,)* #(#outputs,)*)
    };
    let call_a = if entries.is_empty() {
        quote!('d,)
    } else {
        quote!(#(#lives,)* #(#args,)* #(#outputs,)*)
    };
    let name = format_ident!("{}H2Incoming", spec.name);
    let vis = &spec.vis;
    let mut input: syn::ItemEnum = syn::parse2(quote! {
        #vis enum #name<#sig>
        where #bounds #(#source_b)* {}
    })?;
    for item in entries {
        let schema: syn::Type = syn::parse2(item.entry.schema(
            paths,
            state,
            &spec.state_generics.lifetime("env"),
        ))?;
        let prefix = syn::parse2(quote!(#h2::server::response::Head<'d>))?;
        let out_fix = match &item.mode {
            serve::Mode::Fiber {
                fiber: producer, ..
            } if !producer.stream => {
                let value = match &item.entry.inline {
                    Some(inline) => {
                        let output = &inline.output;
                        quote!(#output)
                    }
                    None => {
                        let route = &item.entry.route;
                        quote!(<#route as #fiber::manifold::runtime::TaskRoute<
                            'd, #state, ::core::convert::Infallible, ::core::convert::Infallible,
                        >>::Output)
                    }
                };
                Some(syn::parse2(value)?)
            }
            _ => None,
        };
        input.variants.extend(request_cases(
            paths,
            &item.prepared,
            &schema,
            item.kind,
            !item.entry.guards.is_empty(),
            Some(&prefix),
            out_fix.as_ref(),
        )?);
    }
    input.variants.push(syn::parse2(
        quote!(Status { code: #http::payload::response::status::Code }),
    )?);
    input.variants.push(syn::parse2(
        quote!(Head { head: #h2::server::response::Head<'d> }),
    )?);
    input.variants.push(syn::parse2(quote!(Body {
        pending: #h2::server::response::raw::Pending<'d>,
        state: #core::manifold::task::response::State,
    }))?);
    let streams = context
        .exec
        .fibers()
        .iter()
        .any(|(task, producer)| producer.stream && task.route.entry.method != Method::Head)
        || entries
            .iter()
            .any(|item| item.kind == spec::Kind::Stream && item.entry.method != Method::Head);
    if streams {
        input.variants.push(syn::parse2(quote!(End))?);
    }
    if context
        .exec
        .fibers()
        .iter()
        .any(|(_, producer)| producer.stream)
    {
        input.variants.push(syn::parse2(quote!(Task))?);
    }
    if entries
        .iter()
        .any(|item| item.kind == spec::Kind::Duplex && !item.entry.mode.is_upgrade())
    {
        let duplex = context.plan.duplex.ty(paths, true);
        input
            .generics
            .make_where_clause()
            .predicates
            .push(syn::parse2(quote!(#duplex: #core::duplex::Session<'d>))?);
        for name in [format_ident!("DuplexHead"), format_ident!("Duplex")] {
            input.variants.push(syn::parse2(quote!(#name {
                input: #core::duplex::input::State<'d, #duplex, #h2::conn::event::Buf<'d>>,
            }))?);
        }
    }
    let ty = quote!(#name<#call_a>);
    Ok((input, ty))
}

pub(in crate::app::serve::handle) fn incoming(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
) -> syn::Result<(TokenStream, TokenStream)> {
    let (input, ty) = task_input(paths, context)?;
    let def = incoming_definition(paths, context.plan.spec, &input, &ty, true)?;
    let views = lane_views(&input, context);
    Ok((quote!(#def #views), ty))
}

fn response_storage<'spec>(
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'spec, serve::Mode<'spec>>,
    h2: &Path,
    key: &syn::Ident,
    registry: &syn::Ident,
    index: &syn::Ident,
    app: &syn::Ident,
    storage: &syn::Ident,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let turn = names.local("__turn");
    let this = names.local("__response_source");
    let [f_state, f_tasks, f_quotas] = ["state", "tasks", "quotas"].map(local);
    if let serve::Mode::Stream { task } = &item.mode {
        let task = serve::Task::new(item, task);
        if item.entry.method == Method::Head {
            return quote! {
                let #app = *self.as_ref().project_ref().#f_state;
                let #storage = ();
            };
        }
        let case = flat::case(&flat::name(spec, true), &task.phase("Body"));
        let (_, quota) = flat::quota(context.exec.queued_quota(task), quote!(#this.#f_quotas));
        quote! {
            let mut #this = self.as_mut().project();
            let #app = *#this.#f_state;
            let #storage = #h2::server::task::raw::Streams {
                scope: #this.#f_tasks.as_mut().scope(), table: #registry, index: #index,
                quota: #quota,
                connection: #turn.owner, key: #key, parent: #turn.wake.into(), tag: #case::Value,
            };
        }
    } else {
        quote! {
            let #app = *self.as_ref().project_ref().#f_state;
            let #storage = ();
        }
    }
}

fn task_begin(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    parser: &head::Head,
    h2: &Path,
    planned: bool,
) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let turn = names.local("__turn");
    let state = spec.state.ty();
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let [head, length, boundary, book, conn, key, code, this] = names.locals([
        "__head",
        "__content_length",
        "__boundary",
        "__book",
        "__connection",
        "__key",
        "__head_status",
        "this",
    ]);
    let [tasks, index, limits, requests, account, app_v, storage] = names.locals([
        "__registry",
        "__index",
        "__limits",
        "__requests",
        "__account",
        "__app",
        "__storage",
    ]);
    let f_state = local("state");
    let identity = names.ident("__ID");
    let mut leaves = Vec::new();
    for item in &context.plan.entries {
        let route = &item.entry.route;
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let guard = handle::guard_type(&item.entry.guards);
        let method = item.entry.method.http_token(paths);
        let g_open = format_ident!("{}GuardedOpen", item.prepared);
        let g_finish = format_ident!("{}GuardedClosed", item.prepared);
        let guarded = quote!([#phase::#g_open, #phase::#g_finish]);
        let execute = match &item.mode {
            serve::Mode::Sync | serve::Mode::Stream { .. } => {
                let open = format_ident!("{}Open", item.prepared);
                let ready = format_ident!("{}Ready", item.prepared);
                let src_slot =
                    response_storage(context, item, h2, &key, &tasks, &index, &app_v, &storage);
                let (call, guard_t, guard_a) = match guard {
                    Some(guard) => (quote!(guarded), quote!(#guard,), quote!(&#method,)),
                    None => (quote!(start), TokenStream::new(), TokenStream::new()),
                };
                let guard_k = (!item.entry.guards.is_empty()).then(|| quote!(#guarded,));
                quote! {
                    #src_slot
                    let (#requests, #account) = unsafe { #book.parts_mut() };
                    unsafe { <Self::Incoming as #h2::server::task::raw::Incoming<'d>>::#call::<#phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>, #schema, _, #route, #guard_t #state, _, _, _, _, _, _, 9, true>(
                        #requests, #account, #key, #head, #guard_a #length,
                        <#route>::MAX_BODY, #boundary,
                        [#phase::#open,#phase::#ready], #guard_k
                        #turn.work, #limits, #conn, #turn.owner, #app_v, #storage,
                        #turn.mode, #turn.report,
                    ) }
                }
            }
            serve::Mode::Fiber {
                task,
                fiber: producer,
            } => {
                let task = serve::Task::new(item, task);
                let case = flat::case(&flat::name(spec, true), &task.phase("Future"));
                let total = context
                    .exec
                    .queued()
                    .filter(|task| task.capacity().is_some())
                    .count();
                let index_v = context.exec.queued_quota(task).map_or(0, |index| index);
                let maker = syn::Index::from(producer.slot);
                let [f_ids, f_tasks, f_quotas, f_makers, f_timer] =
                    ["ids", "tasks", "quotas", "task_producers", "timer"].map(local);
                let quota = usize::from(producer.quota.is_some());
                let quotas = if context.exec.queued().any(|task| task.capacity().is_some()) {
                    quote!(#this.#f_quotas)
                } else {
                    quote!(&mut [])
                };
                let open = format_ident!("{}Open", item.prepared);
                let finished = format_ident!("{}Build", item.prepared);
                let status = format_ident!("Status");
                let (call, guard_t, guard_a, guard_k) = match guard {
                    Some(guard) => (
                        quote!(guarded),
                        quote!(#guard,),
                        quote!(&#method,),
                        quote!(#guarded,),
                    ),
                    None => (
                        quote!(start),
                        TokenStream::new(),
                        TokenStream::new(),
                        TokenStream::new(),
                    ),
                };
                quote! {
                    let #this = self.as_mut().project();
                    let (#requests, #account) = unsafe { #book.parts_mut() };
                    unsafe { #turn.#call::<Self::Incoming, #schema, _, #guard_t #phase, _, #case, _, #state, _, _, #total, #index_v, #quota>(
                        #requests, #account, #key, #head, #guard_a #length,
                        <#route>::MAX_BODY, #boundary, #this.#f_ids,
                        [#phase::#open, #phase::#finished, #phase::#status], #guard_k
                        #conn, #tasks, #index, #this.#f_tasks,
                        #quotas, #case::Value, &#this.#f_makers.#maker, #this.#f_state, #this.#f_timer, #limits,
                    ) }
                }
            }
            serve::Mode::Duplex { .. } => {
                let open = format_ident!("{}Open", item.prepared);
                let finished = format_ident!("{}Closed", item.prepared);
                match guard {
                    Some(guard) => quote! {
                        let #this = *self.as_ref().project_ref().#f_state;
                        let (#requests, #account) = unsafe { #book.parts_mut() };
                        unsafe { <Self::Incoming as #h2::server::task::raw::Incoming<'d>>::guard_duplex::<#schema, #guard, #state, #phase, _, _, _, _>(
                            #requests, #account, #key, #head, &#method, #length, #boundary,
                            [#phase::#open, #phase::#finished], #guarded, #this, #conn,
                            #turn.owner, #limits, #turn.mode, #turn.report,
                        ) }
                    },
                    None => quote! {
                        let (#requests, _) = unsafe { #book.parts_mut() };
                        unsafe { #h2::server::response::raw::Duplex::<'d,#phase,_,#h2::conn::event::Buf<'d>>::start::<Self::Incoming,_,_,_>(
                            #requests, #key, #head, #length, #boundary,
                            [#phase::#open, #phase::#finished], #conn, #turn.owner, #limits, #turn.mode,
                        ) }
                    },
                }
            }
        };
        leaves.push(execute);
    }
    let reject = quote! {
        #book.reject_head::<#identity,Self,_,_,_>(
            self,#conn,#tasks,#index,#turn.owner,#key,#boundary,
            #code,#phase::Status,#limits,#turn.mode,
        );
        ::core::result::Result::Ok(::core::ops::ControlFlow::Continue(()))
    };
    Ok(parser.parse(
        paths,
        spec,
        &context.plan.entries,
        planned,
        Some((&leaves, &reject)),
    ))
}

fn task_poll(paths: &Paths, context: &handle::Context<'_, '_, '_>) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let turn = names.local("__turn");
    let core = &paths.core;
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let build_t = format_ident!("{}H2IncomingBuild", spec.name);
    let (def, _) = task_input(paths, context)?;
    let [input, build, ledger, this] = names.locals(["__input", "__build", "__ledger", "this"]);
    let [row, value] = names.locals(["__selected_row", "__selected_value"]);
    let [conn, registry, index] = names.locals(["__connection", "__registry", "__index"]);
    let [f_tasks, f_quotas, f_makers, f_state, f_timer] =
        ["tasks", "quotas", "task_producers", "state", "timer"].map(local);
    let total = context
        .exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        let serve::Mode::Fiber {
            task,
            fiber: producer,
        } = &item.mode
        else {
            continue;
        };
        let task = serve::Task::new(item, task);
        let case = flat::case(&flat::name(spec, true), &task.phase("Future"));
        let quota_i = context.exec.queued_quota(task).map_or(0, |index| index);
        let quota_n = usize::from(producer.quota.is_some());
        let maker = syn::Index::from(producer.slot);
        let schema = item
            .entry
            .schema(paths, spec.state.ty(), &names.lifetime("env"));
        let codec = quote!(<#schema as #core::route::Own<'d,::core::convert::Infallible,::core::convert::Infallible>>::Codec);
        let open = format_ident!("{}Open", item.prepared);
        let finished = format_ident!("{}Build", item.prepared);
        let open_l = product(&def, find_case(&def, &open)?);
        let done_l = product(&def, find_case(&def, &finished)?);
        let open_i = selected_parts(spec, &input, &quote!(#open_l));
        let done_i = selected_parts(spec, &input, &quote!(#done_l));
        let quotas = if total == 0 {
            quote!(&mut [])
        } else {
            quote!(#this.#f_quotas)
        };
        arms.extend(quote!{
            #build_t::#open=>{
                #open_i
                let #this=self.as_mut().project();
                unsafe{#turn.open::<Self::Incoming, _, #schema, #codec, #phase, _, _, true>(
                    #row,#value,#ledger,#core::body::DEFAULT_BUILD_STEP_BUDGET,#conn,#registry,#index,#this.#f_tasks,#quotas)};
                #core::manifold::schedule::ControlTurn::idle()
            }
            #build_t::#finished=>{
                #done_i
                let #this=self.as_mut().project();
                unsafe{#turn.finished::<Self::Incoming, #schema, #codec, #phase, _, _, #case, _, _, _, _, #total, #quota_i, #quota_n, true>(
                    #row,#value,#ledger,#core::body::DEFAULT_BUILD_STEP_BUDGET,#conn,#registry,#index,
                    #this.#f_tasks,#quotas,#case::Value,&#this.#f_makers.#maker,#this.#f_state,#this.#f_timer)}
            }
        });
    }
    Ok(quote! {
        let #build = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        ).cast::<#build_t>();
        match unsafe { #build.as_ptr().read() } { #arms }
    })
}

fn task_events(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let turn = names.local("__turn");
    let core = &paths.core;
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let duplex = context.plan.duplex.ty(paths, true);
    let (def, _) = task_input(paths, context)?;
    let [input, pointer, ledger, data, boundary] =
        names.locals(["__input", "__pointer", "__ledger", "__data", "__boundary"]);
    let [conn, registry, index, limits] =
        names.locals(["__connection", "__registry", "__index", "__limits"]);
    let [row, value] = names.locals(["__selected_row", "__selected_value"]);
    let [this] = names.locals(["this"]);
    let [f_tasks, f_quotas, f_makers, f_state, f_timer] =
        ["tasks", "quotas", "task_producers", "state", "timer"].map(local);
    let count = names.ident("__DATA");
    let total = context
        .exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
    let take = selected_row(spec, &input);
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        let schema = item
            .entry
            .schema(paths, spec.state.ty(), &names.lifetime("env"));
        let open = format_ident!("{}Open", item.prepared);
        if let serve::Mode::Fiber {
            task,
            fiber: producer,
        } = &item.mode
        {
            let task = serve::Task::new(item, task);
            let case = flat::case(&flat::name(spec, true), &task.phase("Future"));
            let quota_i = context.exec.queued_quota(task).map_or(0, |index| index);
            let quota = usize::from(producer.quota.is_some());
            let maker = syn::Index::from(producer.slot);
            let codec = quote!(<#schema as #core::route::Own<'d,::core::convert::Infallible,::core::convert::Infallible>>::Codec);
            let finished = format_ident!("{}Build", item.prepared);
            let quotas = if total == 0 {
                quote!(&mut [])
            } else {
                quote!(#this.#f_quotas)
            };
            for (variant, done) in [(&open, false), (&finished, true)] {
                let layout = product(&def, find_case(&def, variant)?);
                let selected = if done {
                    selected_parts(spec, &input, &quote!(#layout))
                } else {
                    selected_parts(spec, &input, &quote!(Self::Incoming))
                };
                let call = if done {
                    quote! {
                        #turn.closed::<Self::Incoming, _, #schema, #codec, #phase, _, _, true, #count>(
                            #row,#value,#data,#boundary,#ledger,#conn,#registry,#index,#this.#f_tasks,#quotas);
                        #core::manifold::schedule::ControlTurn::idle()
                    }
                } else {
                    quote! {
                        #turn.consume::<Self::Incoming, #schema, #codec, #phase, _, _, #case, _, _, _, _, #total, #quota_i, #quota, true, #count>(
                            #row,#value.into_uninit(),#phase::#finished,#data,#boundary,#ledger,#core::body::DEFAULT_BUILD_STEP_BUDGET,#conn,
                            #registry,#index,#this.#f_tasks,#quotas,#case::Value,&#this.#f_makers.#maker,
                            #this.#f_state,#this.#f_timer,#limits)
                    }
                };
                arms.extend(quote!(#phase::#variant=>{#selected let #this=self.as_mut().project();unsafe{#call}}));
            }
        } else {
            let finished = format_ident!(
                "{}{}",
                item.prepared,
                if item.kind == spec::Kind::Duplex {
                    "Closed"
                } else {
                    "Ready"
                }
            );
            if item.kind == spec::Kind::Duplex {
                for (variant, done) in [(&open, false), (&finished, true)] {
                    let h = field_type(find_case(&def, variant)?, "head")?;
                    arms.extend(quote!(#phase::#variant=>{#take unsafe{
                        #h2::server::response::raw::Duplex::<'d,#phase,#h,#h2::conn::event::Buf<'d>>::receive::<Self::Incoming,_,_,_,#count,#done>(
                            #row,#phase::#finished,#data,#boundary,#conn,#turn.owner,#turn.mode);
                    } #core::manifold::schedule::ControlTurn::idle()}));
                }
            } else {
                let h = field_type(find_case(&def, &open)?, "head")?;
                let codec = quote!(<#schema as #core::route::Schema>::Body);
                arms.extend(quote!{
                    #phase::#open=>{unsafe{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::receive::<_, _, _, _, _, #codec, #h, #phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>, 9, true, #count, 1>(
                        #conn,#turn.owner,#limits,#input,#phase::#finished,[#phase::#finished],#data,#boundary,#ledger,#turn.mode)};
                        #core::manifold::schedule::ControlTurn::idle()}
                    #phase::#finished=>{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::output::<_, _, _, 9, #count, false>(#input,#data,#boundary,#turn.owner,#turn.mode);
                        #core::manifold::schedule::ControlTurn::idle()}
                });
            }
        }
        if !item.entry.guards.is_empty() {
            let open = format_ident!("{}GuardedOpen", item.prepared);
            let finished = format_ident!("{}GuardedClosed", item.prepared);
            let codec = body::codec(
                paths,
                &schema,
                &quote!(::core::convert::Infallible),
                &quote!(::core::convert::Infallible),
                item.kind,
                true,
            );
            for (variant, done) in [(&open, false), (&finished, true)] {
                let selected = find_case(&def, variant)?;
                let product = product(&def, selected);
                let h = field_type(selected, "head")?;
                let call = if item.kind == spec::Kind::Duplex {
                    quote! {#take unsafe{
                        #h2::server::response::raw::Duplex::<'d,#phase,#h,#h2::conn::event::Buf<'d>>::receive::<Self::Incoming,_,_,_,#count,#done>(
                            #row,#phase::#finished,#data,#boundary,#conn,#turn.owner,#turn.mode);
                    }}
                } else if done {
                    quote! {unsafe{
                        <Self::Incoming as #h2::server::task::raw::Incoming<'d>>::finished::<#product, _, _, _, _, _, 9, true, #count>(#input,#data,#boundary,#ledger,#conn,#turn.owner,#turn.mode);
                    }}
                } else {
                    quote! {unsafe{
                        <Self::Incoming as #h2::server::task::raw::Incoming<'d>>::receive::<_, _, _, _, _, #codec, #h, #phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>, 9, true, #count, 0>(
                            #conn,#turn.owner,#limits,#input,#phase::#finished,[],#data,#boundary,#ledger,#turn.mode);
                    }}
                };
                arms.extend(quote!(#phase::#variant=>{#call #core::manifold::schedule::ControlTurn::idle()}));
            }
        }
    }
    let outputs = def
        .variants
        .iter()
        .filter(|variant| {
            matches!(
                variant.ident.to_string().as_str(),
                "Status" | "Head" | "Body" | "Task" | "End"
            ) || variant.ident.to_string().ends_with("Fixed")
        })
        .map(|variant| {
            let variant = &variant.ident;
            quote!(#phase::#variant)
        });
    arms.extend(quote! { #(#outputs)|* => {
        <Self::Incoming as #h2::server::task::raw::Incoming<'d>>::output::<_, _, _, 9, #count, true>(#input,#data,#boundary,#turn.owner,#turn.mode);
        #core::manifold::schedule::ControlTurn::idle()
    }});
    if context
        .plan
        .entries
        .iter()
        .any(|item| item.kind == spec::Kind::Duplex && !item.entry.mode.is_upgrade())
    {
        for (variant, head) in [
            (format_ident!("DuplexHead"), true),
            (format_ident!("Duplex"), false),
        ] {
            arms.extend(quote!{#phase::#variant=>{#take unsafe{
                #h2::server::response::raw::DuplexState::<#phase,#core::duplex::input::State<'d,#duplex,#h2::conn::event::Buf<'d>>>::receive::<Self::Incoming,_,_,_,#count,#head>(#row,#data,#boundary,#conn,#turn.owner,#turn.mode);
            } #core::manifold::schedule::ControlTurn::idle()}});
        }
    }
    Ok(quote! {
        const { assert!(#count <= 1); }
        let #pointer = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        );
        match unsafe { #pointer.cast::<#phase>().as_ptr().read() } { #arms }
    })
}

fn task_guard(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let turn = names.local("__turn");
    let core = &paths.core;
    let state = spec.state.ty();
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let guard_ty = format_ident!("{}H2IncomingGuarded", spec.name);
    let [input, guarded, ledger, this] = names.locals(["__input", "__guarded", "__ledger", "this"]);
    let [conn, registry, index, limits] =
        names.locals(["__connection", "__registry", "__index", "__limits"]);
    let [f_state, f_ids, f_tasks, f_quotas, f_makers, f_timer] =
        ["state", "ids", "tasks", "quotas", "task_producers", "timer"].map(local);
    let total = context
        .exec
        .queued()
        .filter(|task| task.capacity().is_some())
        .count();
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        let Some(guard) = handle::guard_type(&item.entry.guards) else {
            continue;
        };
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let method = item.entry.method.http_token(paths);
        let codec = body::codec(
            paths,
            &schema,
            &quote!(::core::convert::Infallible),
            &quote!(::core::convert::Infallible),
            item.kind,
            true,
        );
        for done in [false, true] {
            let variant = format_ident!(
                "{}{}",
                item.prepared,
                if done { "GuardedClosed" } else { "GuardedOpen" }
            );
            let terminal = match &item.mode {
                serve::Mode::Fiber {
                    task,
                    fiber: producer,
                } => {
                    let receive =
                        format_ident!("{}{}", item.prepared, if done { "Build" } else { "Open" });
                    let owner_c = quote!(<#schema as #core::route::Own<'d,::core::convert::Infallible,::core::convert::Infallible>>::Codec);
                    if done {
                        let task = serve::Task::new(item, task);
                        let case = flat::case(&flat::name(spec, true), &task.phase("Future"));
                        let quota_i = context.exec.queued_quota(task).map_or(0, |index| index);
                        let quota = usize::from(producer.quota.is_some());
                        let maker = syn::Index::from(producer.slot);
                        let quotas = if total == 0 {
                            quote!(&mut [])
                        } else {
                            quote!(#this.#f_quotas)
                        };
                        quote! {
                            let #this=self.as_mut().project();
                            unsafe{#turn.guard_end::<Self::Incoming, #schema, #owner_c, #guard, #phase, _, _, #case, _, #state, _, _, #total, #quota_i, #quota>(
                                #input,&#method,#this.#f_ids,#phase::#receive,#phase::Status,#ledger,#core::body::DEFAULT_BUILD_STEP_BUDGET,
                                #conn,#registry,#index,#this.#f_tasks,#quotas,#case::Value,
                                &#this.#f_makers.#maker,#this.#f_state,#this.#f_timer,#limits)}
                        }
                    } else {
                        quote! {
                            let #this=self.as_ref().project_ref();
                            (unsafe{#turn.guard_open::<Self::Incoming, #schema, #owner_c, #guard, #state, #phase, _, _>(
                                #input,&#method,#this.#f_state,&#this.#f_ids,#phase::#receive,#phase::Status,#ledger,
                                #conn,#limits)},#core::manifold::schedule::ControlTurn::idle())
                        }
                    }
                }
                serve::Mode::Sync | serve::Mode::Stream { .. } => {
                    let next =
                        format_ident!("{}{}", item.prepared, if done { "Ready" } else { "Open" });
                    let call = if done {
                        quote! {unsafe{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::guard_end::<#schema, #codec, #guard, #state, #phase, _, _, _, _, _>(
                        #input,&#method,#phase::#next,#this,#ledger,#conn,#turn.owner,#limits,#turn.mode,#turn.report)}}
                    } else {
                        quote! {(unsafe{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::guard_open::<#schema, #codec, #guard, #state, #phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>, _, _, _, _, _, _, 9, true, false>(
                        #input,&#method,#phase::#next,#this,#ledger,#conn,#turn.owner,#limits,#turn.mode,#turn.report)},
                        #core::manifold::schedule::ControlTurn::idle())}
                    };
                    quote! {let #this=*self.as_ref().project_ref().#f_state;#call}
                }
                serve::Mode::Duplex { .. } => {
                    let next =
                        format_ident!("{}{}", item.prepared, if done { "Closed" } else { "Open" });
                    quote! {let #this=*self.as_ref().project_ref().#f_state;
                    (unsafe{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::check_duplex::<#schema, #guard, #state, #phase, _, _, _, _, _>(
                        #input,&#method,#this,#phase::#next,#ledger,#conn,#turn.owner,#limits,#turn.mode,#turn.report)},
                        #core::manifold::schedule::ControlTurn::idle())}
                }
            };
            arms.extend(quote!(#guard_ty::#variant=>{#terminal}));
        }
    }
    Ok(quote! {
        let #guarded = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        ).cast::<#guard_ty>();
        match unsafe { #guarded.as_ptr().read() } { #arms }
    })
}

fn task_response(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
    queued: &TokenStream,
    ctor: &TokenStream,
) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let turn = names.local("__turn");
    let core = &paths.core;
    let http = &paths.http;
    let state = spec.state.ty();
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let duplex = context.plan.duplex.ty(paths, true);
    let (def, _) = task_input(paths, context)?;
    let [input, pointer, this, storage] =
        names.locals(["__input", "__pointer", "this", "__storage"]);
    let [conn, registry, index, key] =
        names.locals(["__connection", "__registry", "__index", "__key"]);
    let row = names.local("__selected_row");
    let [f_state, f_tasks, f_quotas] = ["state", "tasks", "quotas"].map(local);
    let quotas = if context.exec.queued().any(|task| task.capacity().is_some()) {
        quote!(#this.#f_quotas)
    } else {
        quote!(&mut [])
    };
    let (out_p, out_e) = if context.exec.queued().next().is_some() {
        (
            quote!(let #this=self.as_mut().project();),
            quote!(::core::ops::ControlFlow::Continue((#this.#f_tasks, #quotas, #registry, #index))),
        )
    } else {
        (
            TokenStream::new(),
            quote!(::core::ops::ControlFlow::<_,::core::convert::Infallible>::Break(#core::life::Outcome::Completed)),
        )
    };
    let take = selected_row(spec, &input);
    let idle = quote!(#take #core::manifold::schedule::ControlTurn::idle().apply(#row));
    let mut arms = TokenStream::new();
    for item in &context.plan.entries {
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let route = &item.entry.route;
        if !item.entry.guards.is_empty() {
            let open = format_ident!("{}GuardedOpen", item.prepared);
            let closed = format_ident!("{}GuardedClosed", item.prepared);
            arms.extend(quote!(#phase::#open|#phase::#closed=>{#idle}));
        }
        let open = format_ident!("{}Open", item.prepared);
        match &item.mode {
            serve::Mode::Sync | serve::Mode::Stream { .. } => {
                let ready = format_ident!("{}Ready", item.prepared);
                let codec = quote!(<#schema as #core::route::Schema>::Body);
                let source =
                    response_storage(context, item, h2, &key, &registry, &index, &this, &storage);
                arms.extend(quote!{
                    #phase::#open=>{#idle}
                    #phase::#ready=>{#source unsafe{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::respond::<#phase, ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>, #schema, #codec, #route, #state, _, _, _, _, _, _, _, 9, true>(
                        #input,#conn,#turn.owner,#this,#storage,#turn.mode,#turn.report)}}
                });
            }
            serve::Mode::Fiber {
                fiber: producer, ..
            } => {
                let build = format_ident!("{}Build", item.prepared);
                arms.extend(quote!(#phase::#open|#phase::#build=>{#idle}));
                if !producer.stream {
                    let fixed = format_ident!("{}Fixed", item.prepared);
                    let output = field_type(find_case(&def, &fixed)?, "output")?;
                    arms.extend(quote!(#phase::#fixed=>{#take unsafe{
                        #turn.write_fixed::<Self::Incoming, _, #route, #output, #phase, true>(#row,#conn)
                    }}));
                }
            }
            serve::Mode::Duplex { family } => {
                let family = family.index();
                let closed = format_ident!("{}Closed", item.prepared);
                let head = field_type(find_case(&def, &open)?, "head")?;
                for (variant, finished) in [(&open, false), (&closed, true)] {
                    let call = if item.entry.mode.is_upgrade() {
                        quote! {
                            #h2::server::response::raw::Duplex::<'d,#phase,#head,#h2::conn::event::Buf<'d>>::reject::<Self::Incoming,_,_,_,_>(
                                #row,#http::payload::response::status::Code::INTERNAL_SERVER_ERROR,#phase::Status,#conn,#turn.owner,#turn.mode,#turn.report)
                        }
                    } else {
                        quote! {
                            <Self::Incoming as #h2::server::task::raw::Incoming<'d>>::duplex_ready::<#ctor, #duplex, #phase, #schema, #route, #state, _, _, _, _, #family, #finished>(
                                #row,#phase::Status,#phase::DuplexHead,#phase::Duplex,#this,#conn,#turn.owner,#turn.mode,#turn.report)
                        }
                    };
                    arms.extend(quote!(#phase::#variant=>{#take let #this=*self.as_ref().project_ref().#f_state;unsafe{#call}}));
                }
            }
        }
    }
    let code = names.local("__status");
    arms.extend(quote!{
        #phase::Status=>{#take let mut #row=#row;let #code=unsafe{(*#row.as_mut_ptr().cast::<#h2::server::response::raw::Status<#phase>>().as_ptr()).code};
            unsafe{#h2::server::response::raw::Status::<#phase>::respond::<Self::Incoming,_,_,_,_,_,9,true>(#row,#code,#conn,#turn.owner,#turn.mode,#turn.report)}}
        #phase::Head=>{#take #out_p unsafe{#h2::server::task::raw::Output::<Self::Incoming, 9, true, true, true>::selected(#row).write::<_, _, _, _, _, _, true>(#conn, #turn.owner, #out_e, #turn.mode, #turn.report)}}
        #phase::Body=>{#take #out_p unsafe{#h2::server::task::raw::Output::<Self::Incoming, 9, true, false, true>::selected(#row).write::<_, _, _, _, _, _, true>(#conn, #turn.owner, #out_e, #turn.mode, #turn.report)}}
    });
    if def.variants.iter().any(|v| v.ident == "Task") {
        arms.extend(
            quote!(#phase::Task=>{#take let #this=self.as_mut().project();unsafe{
                #turn.write::<Self, _, #queued>(
                    #row,#conn,#registry,#index,#this.#f_tasks,#quotas)
            }}),
        );
    }
    if def.variants.iter().any(|v| v.ident == "End") {
        arms.extend(quote!(#phase::End=>{#take unsafe{<Self::Incoming as #h2::server::task::raw::Incoming<'d>>::end::<_, _, _, _>(#row,#conn,#turn.owner,#turn.mode,#turn.report)}}));
    }
    if def.variants.iter().any(|v| v.ident == "Duplex") {
        arms.extend(quote!{
            #phase::DuplexHead=>{#take unsafe{#h2::server::response::raw::DuplexState::<#phase,#core::duplex::input::State<'d,#duplex,#h2::conn::event::Buf<'d>>>::head::<Self::Incoming,_,_,_,_>(#row,#phase::Duplex,#conn,#turn.owner,#turn.mode,#turn.report)}}
            #phase::Duplex=>{#take unsafe{#h2::server::response::raw::DuplexState::<#phase,#core::duplex::input::State<'d,#duplex,#h2::conn::event::Buf<'d>>>::send::<Self::Incoming,_,_,_,_>(#row,#conn,#turn.owner,#turn.mode,#turn.report)}}
        });
    }
    let dispatch = quote!(match unsafe{#pointer.cast::<#phase>().as_ptr().read()}{#arms});
    Ok(quote! {
        let #key = #input.key();
        let #pointer = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        );
        #dispatch
    })
}

pub(super) fn application(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
) -> TokenStream {
    let core = &paths.core;
    let fiber = &paths.fiber;
    let name = &context.name;
    let [f_core, f_stamp] = ["core", "stamp"].map(local);
    let variants = [false, true].into_iter().filter(|mixed| !mixed || matches!(paths.grpc, Path::Found(_))).map(|mixed| {
        let (extra, service, state, failure, build, fields, egress, bound, layout, make, release, close, quiet, deadline, drive) = if mixed {
            let grpc = &paths.grpc;
            let bank = quote!(&'__bank #grpc::server::Bank<__G>);
            let spec = quote!(<#bank as #h2::server::app::Spec<'d, __ID>>);
            (
                quote!('__bank, __G, __Route, __Items, __Meta,),
                bank,
                quote!(#spec::State),
                quote!(#spec::Failure),
                quote!(#spec::Build),
                quote!(#spec::Fields),
                quote!(#spec::Egress),
                quote! {
                    __G: #grpc::server::call::raw::Application<'d,
                        Call = #grpc::server::call::raw::State<'d, __Route, __Items, #grpc::Code, __Meta>>,
                    __Items: ::core::iter::Iterator,
                    for<'__value> &'__value <__Items as ::core::iter::Iterator>::Item:
                        #core::o3::buffer::raw::Initializer,
                    __Meta: ::core::default::Default + ::core::convert::From<#grpc::metadata::Decoded>,
                },
                quote!(#spec::layout(&self.#f_stamp.1, &())),
                quote!(#spec::state(&self.#f_stamp.1, capacity, &()).map_err(#h2::server::task::Build::Service)?),
                quote! {
                    if matches!(*egress, #core::manifold::schedule::Egress::Released) {
                        unsafe { state.0.parts_mut() }.0.wake_egress();
                        state.2.released();
                        *egress = #core::manifold::schedule::Egress::Unchanged;
                    }
                },
                quote!(state.2.close(native);),
                quote!(matches!(state.2.activity(), #core::manifold::schedule::Quiescence::Quiet)),
                quote!(state.2.deadline()),
                quote! {
                    service_state.drive_http::<_, _, _, _, RETRY>(
                        router, book, registry, index, native, execution, limits,
                        &mut turn, driver, egress,
                    )
                },
            )
        } else {
            (
                TokenStream::new(), quote!(()), quote!(()), quote!(::core::convert::Infallible),
                quote!(::core::convert::Infallible), quote!(__Core::Plan), quote!(__Core::Egress), TokenStream::new(),
                quote!(#h2::server::app::Layout::new(0, 0)), quote!(()),
                TokenStream::new(), TokenStream::new(), quote!(true), quote!(None),
                quote! {
                    if matches!(egress, #core::manifold::schedule::Egress::Released) {
                        unsafe { book.parts_mut() }.0.wake_egress();
                    }
                    let mut progress = #core::manifold::server::drain::Progress::default();
                    if matches!(
                        execution.admit::<_, _, _, false>(
                            router.as_mut(), book, registry, index, native, limits,
                            &mut turn, driver, false, &mut progress,
                        ),
                        #h2::server::task::raw::Outcome::Ingress,
                    ) {
                        progress.merge(book.ingress(
                            native, router.as_mut(), registry, index, limits, &mut turn,
                        )?);
                        execution.after::<_, _, _, false, RETRY>(
                            router, book, registry, index, native, limits, &mut turn, driver,
                            &mut progress,
                        );
                    }
                    Ok(progress)
                },
            )
        };
        let slot = if mixed { quote!(service_state) } else { quote!(_) };
        quote! {
            impl<'d, #extra __ID, __Core> #h2::server::app::Spec<'d, __ID>
                for #name<__Core, #core::life::mode::Disabled, (__Core::Registry, #service)>
            where
                __ID: #fiber::dope::core::driver::route::Identity + 'd,
                __Core: #h2::server::task::raw::Worker<'d, __ID>,
                #bound
            {
                type Failure = #failure;
                type Fields = #fields;
                type Evidence = #h2::conn::event::Retirement;
                type Egress = #egress;
                type State = (
                    #h2::server::task::raw::Requests<__Core::Incoming, 9>,
                    __Core::Index, #state,
                );
                type Work = __Core::Work;
                type Config = #h2::server::Config;
                type Build = #h2::server::task::Build<#build>;
                const TIMING: bool = #mixed;
                const FAULT: bool = #mixed;

                fn layout(&self, _: &Self::Config) -> #h2::server::app::Layout { #layout }

                fn state(&self, capacity: #h2::server::app::Capacity, _: &Self::Config)
                    -> Result<Self::State, Self::Build>
                {
                    let book = #h2::server::task::raw::Requests::try_new(capacity.streams())
                        .map_err(#h2::server::task::Build::Book)?;
                    let index = __Core::index(capacity.streams())
                        .map_err(#h2::server::task::Build::Tasks)?;
                    Ok((book, index, #make))
                }

                fn accept<__Mode>(
                    self: ::core::pin::Pin<&Self>,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    mode: &mut __Mode,
                ) -> #fiber::dope::manifold::app::receive::Outcome
                where __Mode: #core::life::Mode<
                    #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>, #h2::stream::Key,
                > {
                    if let Err(cause) = self.project_ref().#f_core.register(
                        #fiber::dope::core::driver::schedule::ready::task::owner::Owner::from(owner),
                    ) {
                        mode.diagnostic(&cause);
                        return #fiber::dope::manifold::app::receive::Outcome::Failed(
                            #fiber::dope::manifold::app::receive::Failure::Contract,
                        );
                    }
                    mode.observe(#core::life::Event::SessionOpened(owner));
                    #fiber::dope::manifold::app::receive::Outcome::Continue
                }

                fn expire<__Mode, __Timers>(
                    self: ::core::pin::Pin<&mut Self>, state: &mut Self::State,
                    native: &mut #h2::conn::machine::Connection<
                        'd, #h2::ServerRole, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    mode: &mut #h2::server::state::Projection<'_, 'd, __Mode, __Timers>,
                    egress: &mut #core::manifold::schedule::Egress,
                ) -> #h2::server::task::response::Deadline
                where
                    __Mode: #core::life::Mode<
                        #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>, #h2::stream::Key,
                    >,
                    __Timers: #h2::server::task::timers::Policy<'d>,
                {
                    #release
                    let this = self.project();
                    state.0.expire(this.#f_core, &mut this.#f_stamp.0, owner, &mut state.1, native, mode)
                }

                fn drive<'__work, __Mode, __Report, const RETRY: bool>(
                    self: ::core::pin::Pin<&mut Self>, state: &mut Self::State,
                    native: &mut #h2::conn::machine::Connection<
                        'd, #h2::ServerRole, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    execution: &mut Self::Work, limits: &Self::Config,
                    work: #fiber::dope::core::driver::schedule::app::Work<'__work, 'd>,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    wake: #fiber::dope::core::driver::schedule::ready::Target<'d>,
                    driver: &mut #fiber::dope::core::driver::Local<'d>,
                    mode: &mut __Mode, report: &mut __Report,
                    egress: #core::manifold::schedule::Egress,
                ) -> Result<#core::manifold::server::drain::Progress, #h2::server::app::Error<Self::Failure>>
                where
                    __Mode: #core::life::Mode<
                        #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                        #h2::stream::Key, Observer: #h2::server::task::timers::Transitions,
                    >,
                    __Report: #h2::server::app::Diagnostic<Self::Failure,
                        #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>>,
                {
                    use #h2::server::task::raw::Schedule as _;
                    let this = self.project();
                    let (registry, _) = this.#f_stamp;
                    let (book, index, #slot) = state;
                    let mut router = this.#f_core;
                    let mut turn = #h2::server::task::raw::Turn { owner, work, wake, mode, report };
                    let _reserve = work.share::<2>();
                    #drive
                }

                fn has_work(
                    self: ::core::pin::Pin<&Self>, state: &Self::State,
                    native: &mut #h2::conn::machine::Connection<
                        'd, #h2::ServerRole, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    limits: &Self::Config,
                ) -> bool {
                    <__Core::Work as #h2::server::task::raw::Schedule<'d, __ID, __Core>>::is_ready(
                        &state.0, native, limits.max_outbound_bytes,
                    )
                }

                fn activity(state: &Self::State) -> #core::manifold::schedule::Quiescence {
                    if state.0.parts().0.is_empty() && __Core::task_count(&state.1) == 0 && #quiet {
                        #core::manifold::schedule::Quiescence::Quiet
                    } else {
                        #core::manifold::schedule::Quiescence::Busy
                    }
                }

                fn deadline(&self, state: &Self::State)
                    -> Option<#fiber::dope::core::driver::schedule::clock::Deadline<'d>>
                { #deadline }

                fn closing<__Mode>(
                    self: ::core::pin::Pin<&mut Self>, state: &mut Self::State,
                    native: &mut #h2::conn::machine::Connection<
                        'd, #h2::ServerRole, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    mode: &mut __Mode,
                )
                where __Mode: #core::life::Mode<
                    #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>, #h2::stream::Key,
                > {
                    #close
                    mode.observe(#core::life::Event::SessionClosing(owner));
                    let this = self.project();
                    __Core::close_tasks(
                        this.#f_core, &mut this.#f_stamp.0, &mut state.1, &mut state.0, owner, mode,
                    );
                    state.0.close(native, owner, mode);
                }

                fn retired<__Mode>(
                    self: ::core::pin::Pin<&Self>, state: &Self::State,
                    native: &#h2::conn::machine::Connection<
                        'd, #h2::ServerRole, Self::Fields,
                        #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                    >,
                    owner: #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>,
                    mode: &mut __Mode,
                )
                where __Mode: #core::life::Mode<
                    #fiber::dope::manifold::network::listener::conn::Id<'d, __ID>, #h2::stream::Key,
                > {
                    state.0.retired::<__ID, __Core, _, _>(&state.1, native, owner, mode);
                }
            }
        }
    });
    quote!(#(#variants)*)
}
