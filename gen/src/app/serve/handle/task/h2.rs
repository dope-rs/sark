use proc_macro2::{Ident, TokenStream};
use quote::{format_ident, quote};

use crate::{
    app::{
        serve::{self, handle},
        spec,
    },
    runtime::paths::{Path, Paths},
    types::Generics,
};

use super::body;

pub(super) fn task(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    parser: &handle::head::Head,
    h2: &Path,
    parameters: &TokenStream,
    request: &TokenStream,
    bounds: &TokenStream,
) -> syn::Result<TokenStream> {
    let names = &context.plan.spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let [
        identity,
        origin,
        fields,
        mode_type,
        report_type,
        count,
        lane,
        prefix,
    ] = names.idents([
        "__ID", "__Origin", "__Fields", "__Mode", "__Report", "__DATA", "__LANE", "__PREFIX",
    ]);
    let [
        input,
        ledger,
        connection,
        data,
        boundary,
        owner,
        parent,
        registry,
        index,
        limits,
        mode,
        report,
    ] = names.locals([
        "__input",
        "__ledger",
        "__connection",
        "__data",
        "__boundary",
        "__owner",
        "__parent",
        "__registry",
        "__index",
        "__limits",
        "__mode",
        "__report",
    ]);
    let [head, requests, key, work] = names.locals(["__head", "__book", "__key", "__work"]);
    let body_data = task_events(paths, context, h2)?;
    let body_build = task_poll(paths, context, h2)?;
    let body_guard = task_guard(paths, context, h2)?;
    let body_output = task_response(paths, context, h2)?;
    let control = names.local("__guard_control");
    let turn = names.local("__guard_turn");
    let reset = quote! {
        #h2::server::task::Requests::<'d,Self,9>::reset_released::<#identity,_,_>(
            self.as_mut(),#connection,#registry,#index,#owner,#key,#control,#mode,
        );
    };
    let body_guard = if context
        .plan
        .entries
        .iter()
        .any(|item| !item.entry.guards.is_empty())
    {
        quote! {
            let #key=#input.get().key();
            let (#control,#turn)={#body_guard};
            if let ::core::ops::ControlFlow::Break(#control)=#control { #reset }
            #turn
        }
    } else {
        body_guard
    };
    let starts=[false,true].into_iter().map(|prefixed| -> syn::Result<TokenStream> {
        let (name,parameter,policy)=if prefixed {
            (quote!(begin_prefixed),quote!(const #prefix:usize,),
                quote!(#http::field::metadata::section::rules::RetainRaw<#prefix>))
        } else {
            (quote!(begin),TokenStream::new(),quote!(Self::Plan))
        };
        let body=task_begin(paths,context,parser,h2,!prefixed)?;
        Ok(quote! {
            fn #name<#mode_type,#report_type,#parameter>(
                mut self: ::core::pin::Pin<&mut Self>,
                #head:#http::field::metadata::section::state::RetainedHead<
                    <#policy as #http::field::metadata::section::Policy>::Block,
                    #http::field::metadata::section::state::Selected<#policy>,
                >,
                #requests:&mut #h2::server::task::Requests<'d,Self,9>,
                #connection:&mut #h2::conn::machine::Connection<
                    'd,#h2::ServerRole,#policy,#core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                >,
                #key:#h2::stream::Key,
                #boundary:#core::manifold::stream::Boundary,
                #owner:#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,
                #parent:#fiber::dope::core::driver::schedule::ready::Target<'d>,
                #registry:&mut #h2::server::task::TaskTable,
                #index:&mut #h2::server::task::TaskIndex<Self::Task>,
                #work:#fiber::dope::core::driver::schedule::app::Work<'_,'d>,
                #limits:#h2::server::Config,#mode:&mut #mode_type,#report:&mut #report_type,
            )->Result<::core::ops::ControlFlow<#h2::frame::numbers::ErrorCode>,#h2::conn::Error>
            where
                #mode_type:#h2::server::task::Transitions<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>>,
                #report_type:#h2::server::app::Response<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>>,
            { #body }
        })
    }).collect::<syn::Result<Vec<_>>>()?;
    Ok(quote! {
        impl #parameters #h2::server::task::TaskCases<'d,#identity> for #request
        where #bounds {
            #(#starts)*
            fn data<#origin:#core::body::credit::Origin,#fields,#mode_type,#report_type,const #count:usize>(
                mut self: ::core::pin::Pin<&mut Self>,
                mut #input:#core::body::credit::raw::Loan<
                    #core::o3::mem::slot::Occupied<'_,#core::manifold::schedule::Entry<
                        '_,#h2::stream::Key,Self::Incoming,9,
                    >>,#origin,
                >,
                #ledger:&mut #core::body::credit::raw::Ledger<'_,#origin>,
                #connection:&mut #h2::conn::machine::Connection<
                    'd,#h2::ServerRole,#fields,#core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                >,
                #data:[#h2::conn::event::DataPayload<'d>;#count],
                #boundary:#core::manifold::stream::Boundary,
                #owner:#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,
                #parent:#fiber::dope::core::driver::schedule::ready::Target<'d>,
                #registry:&mut #h2::server::task::TaskTable,
                #index:&mut #h2::server::task::TaskIndex<Self::Task>,
                #limits:#h2::server::Config,#mode:&mut #mode_type,#report:&mut #report_type,
            )->#core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
            where
                #fields:#http::field::metadata::section::rules::Policy,
                #mode_type:#h2::server::task::Transitions<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>>,
                #report_type:#h2::server::app::Response<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>>,
            { #body_data }

            unsafe fn select<#origin:#core::body::credit::Origin,#fields,#mode_type,#report_type,const #lane:usize>(
                mut self: ::core::pin::Pin<&mut Self>,
                mut #input:#core::body::credit::raw::Loan<
                    #core::o3::mem::slot::Occupied<'_,#core::manifold::schedule::Entry<
                        '_,#h2::stream::Key,Self::Incoming,9,
                    >>,#origin,
                >,
                #ledger:&mut #core::body::credit::raw::Ledger<'_,#origin>,
                #connection:&mut #h2::conn::machine::Connection<
                    'd,#h2::ServerRole,#fields,#core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                >,
                #owner:#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>,
                #parent:#fiber::dope::core::driver::schedule::ready::Target<'d>,
                #registry:&mut #h2::server::task::TaskTable,
                #index:&mut #h2::server::task::TaskIndex<Self::Task>,
                #limits:#h2::server::Config,#mode:&mut #mode_type,#report:&mut #report_type,
            )->#core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
            where
                #fields:#http::field::metadata::section::rules::Policy,
                #mode_type:#h2::server::task::Transitions<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>>,
                #report_type:#h2::server::app::Response<#fiber::dope::manifold::network::listener::conn::Id<'d,#identity>>,
            {
                if #lane==7 { #body_build }
                else if #lane==8 { #body_guard }
                else { #body_output }
            }
        }
    })
}

pub(in crate::app::serve::handle) fn sync(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, ()>],
    parser: &handle::head::Head,
    h2: &Path,
    state: &TokenStream,
) -> syn::Result<TokenStream> {
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let [origin, evidence, owner_type, report_type, count] =
        names.idents(["__Origin", "__Evidence", "__Owner", "__Report", "__DATA"]);
    let [
        head,
        requests,
        connection,
        key,
        boundary,
        owner,
        work,
        limits,
        report,
        input,
        ledger,
        data,
    ] = names.locals([
        "__head",
        "__book",
        "__connection",
        "__key",
        "__boundary",
        "__owner",
        "__work",
        "__limits",
        "__report",
        "__input",
        "__ledger",
        "__data",
    ]);
    let begin = sync_begin(paths, spec, entries, parser, h2, state)?;
    let data_body = sync_events(paths, spec, entries, h2)?;
    let output = sync_respond(paths, spec, entries, h2, state)?;
    Ok(quote! {
        fn begin<#evidence,#owner_type:Copy,#report_type>(
            &self,
            #head:#http::field::metadata::section::state::RetainedHead<
                <Self::Plan as #http::field::metadata::section::Policy>::Block,
                #http::field::metadata::section::state::Selected<Self::Plan>,
            >,
            #requests:&mut #h2::server::task::Requests<'d,Self,7>,
            #connection:&mut #h2::conn::machine::Connection<
                'd,#h2::ServerRole,Self::Plan,
                #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                #http::field::metadata::section::rules::RejectPush,#evidence,
            >,
            #key:#h2::stream::Key,#boundary:#core::manifold::stream::Boundary,
            #owner:#owner_type,#work:#fiber::dope::core::driver::schedule::app::Work<'_,'d>,
            #limits:#h2::server::Config,#report:&mut #report_type,
        )->Result<::core::ops::ControlFlow<#h2::frame::numbers::ErrorCode>,#h2::conn::Error>
        where #evidence:#h2::conn::event::Evidence,
            #report_type:#h2::server::app::Diagnostic<::core::convert::Infallible,#owner_type>,
        { #begin }

        fn data<#origin:#core::body::credit::Origin,#evidence,const #count:usize>(
            &self,
            mut #input:#core::body::credit::raw::Loan<
                #core::o3::mem::slot::Occupied<'_,#core::manifold::schedule::Entry<
                    '_,#h2::stream::Key,Self::Incoming,7,
                >>,#origin,
            >,
            #ledger:&mut #core::body::credit::raw::Ledger<'_,#origin>,
            #connection:&mut #h2::conn::machine::Connection<
                'd,#h2::ServerRole,Self::Plan,
                #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                #http::field::metadata::section::rules::RejectPush,#evidence,
            >,
            #data:[#h2::conn::event::DataPayload<'d>;#count],
            #boundary:#core::manifold::stream::Boundary,#limits:#h2::server::Config,
        )->#core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
        where #evidence:#h2::conn::event::Evidence,
        { #data_body }

        unsafe fn select<#origin:#core::body::credit::Origin,#evidence,#owner_type:Copy,#report_type>(
            &self,
            mut #input:#core::body::credit::raw::Loan<
                #core::o3::mem::slot::Occupied<'_,#core::manifold::schedule::Entry<
                    '_,#h2::stream::Key,Self::Incoming,7,
                >>,#origin,
            >,
            #ledger:&mut #core::body::credit::raw::Ledger<'_,#origin>,
            #connection:&mut #h2::conn::machine::Connection<
                'd,#h2::ServerRole,Self::Plan,
                #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,
                #http::field::metadata::section::rules::RejectPush,#evidence,
            >,
            #owner:#owner_type,#limits:#h2::server::Config,#report:&mut #report_type,
        )->#core::manifold::schedule::ControlTurn<#h2::conn::DataBlock>
        where #evidence:#h2::conn::event::Evidence,
            #report_type:#h2::server::app::Diagnostic<::core::convert::Infallible,#owner_type>,
        { #output }
    })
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
    let arguments = selected.application();
    quote!(#name #arguments)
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
    let mut declarations = TokenStream::new();
    for (suffix, cases) in [("Build", build), ("Guarded", guarded)] {
        let name = format_ident!("{}{suffix}", input.ident);
        declarations.extend(if cases.is_empty() {
            quote!(type #name=::core::convert::Infallible;)
        } else {
            quote! {
                #[derive(Clone,Copy)]
                #[repr(#repr)]
                enum #name { #(#cases = #phase::#cases as #repr,)* }
            }
        });
    }
    declarations
}

fn emit_incoming(paths: &Paths, input: &syn::ItemEnum) -> syn::Result<TokenStream> {
    let name = &input.ident;
    let visibility = &input.vis;
    let phase = format_ident!("{name}Phase");
    let core = &paths.core;
    let h2 = &paths.h2;
    let all = Generics::new(input.generics.clone());
    let definition = all.declaration();
    let arguments = all.application();
    let predicates = &all.predicates;
    let conditions = (!predicates.is_empty()).then(|| quote!(where #(#predicates,)*));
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
        let selected_definition = selected.declaration();
        let selected_arguments = selected.application();
        let selected_predicates = &selected.predicates;
        let selected_conditions =
            (!selected_predicates.is_empty()).then(|| quote!(where #(#selected_predicates,)*));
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
        products.push(quote!(type #product #selected_definition #selected_conditions = #body;));
        members.push(quote!(#member: ::core::mem::ManuallyDrop<#product #selected_arguments>,));
        phases.push(quote!(#case,));
        drops.push(quote! {
            #phase::#case => unsafe { ::core::mem::ManuallyDrop::drop(&mut self.#member) },
        });
    }
    Ok(quote! {
        #[derive(Clone, Copy)]
        #[repr(#repr)]
        #visibility enum #phase { #(#phases)* }
        #(#products)*
        #[repr(C)]
        #visibility union #name #definition #conditions {
            tag: #phase,
            #(#members)*
        }
        impl #definition Drop for #name #arguments #conditions {
            fn drop(&mut self) {
                match unsafe { self.tag } { #(#drops)* }
            }
        }
    })
}

fn request_cases(
    paths: &crate::runtime::paths::Paths,
    name: &Ident,
    schema: &syn::Type,
    kind: crate::app::spec::Kind,
    guarded: bool,
    response_prefix: Option<&syn::Type>,
    fixed_output: Option<&syn::Type>,
) -> syn::Result<Vec<syn::Variant>> {
    use crate::app::spec::Kind;
    let core = &paths.core;
    let http = &paths.http;
    let h2 = &paths.h2;
    let inline = quote!(::core::convert::Infallible);
    let projected = quote!(
        <<#schema as #core::route::Schema>::Head as
            #core::request::raw::Projection<#schema>>::Data<
                #http::field::metadata::section::storage::Bytes>
    );
    let parsed = quote!(#core::request::raw::Parsed<
        #core::request::Head<#http::field::metadata::section::storage::Bytes,
            <#schema as #core::route::Schema>::Frame>, #schema>
    );
    let codec = body::codec(paths, &quote!(#schema), &inline, &inline, kind, false);
    let buffer = if kind == Kind::Fiber {
        quote!(<#codec as #core::body::Codec<'d>>::Buffer)
    } else {
        codec.clone()
    };
    let prefix = match response_prefix {
        Some(ty) => quote!(prefix: ::core::mem::MaybeUninit<#ty>,),
        None => quote!(prefix: (),),
    };
    let duplex_prefix =
        quote!(response: ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>,);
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
                quote!(#core::body::Body<'d, #buffer, #inline, #inline, #phase,
                    <#buffer as #core::body::Buffer<'d>>::Credit>)
            };
            let length = (kind == Kind::Duplex).then(|| quote!(content_length: Option<usize>,));
            let prefix = if kind == Kind::Duplex {
                &duplex_prefix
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
                    quote!(<#buffer as #core::body::Buffer<'d>>::Credit),
                ),
                (
                    "Ready",
                    quote!(#core::body::admit::Buffered),
                    quote!(<#buffer as #core::body::Buffer<'d>>::Parts),
                ),
            ] {
                let variant = format_ident!("{name}{suffix}");
                variants.push(syn::parse2(quote! {
                    #variant {
                        #prefix
                        head: #projected,
                        body: #core::body::Body<'d, #buffer, #inline, #inline, #phase, #account>,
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
                        body: #core::body::Body<'d, #codec, #inline, #inline, #phase,
                            <#buffer as #core::body::Buffer<'d>>::Credit>,
                    }
                })?);
            }
            if let Some(output) = fixed_output {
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
                        #duplex_prefix
                        head: #projected,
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
    let (body_state, argument, state) = if task {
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
    let definition = emit_incoming(paths, input)?;
    let reset = reset_definition(paths, spec, input)?;
    let phase_type = format_ident!("{}Phase", input.ident);
    let generics = Generics::new(input.generics.clone());
    let declaration = generics.declaration();
    let predicates = &generics.predicates;
    Ok(quote! {
        #definition
        #reset
        unsafe impl #declaration #h2::server::task::OutputLayout<'d> for #ty
        where #(#predicates,)* {
            type HeadTag = #phase_type;
            type BodyTag = #phase_type;
            type BodyState = #body_state;
            fn state(#argument: &Self::BodyState) -> #core::manifold::task::response::State { #state }
            const HEAD: Self::HeadTag = #phase_type::Head;
            const BODY: Self::BodyTag = #phase_type::Body;
        }
    })
}

fn reset_definition(
    paths: &Paths,
    spec: &spec::Spec,
    input: &syn::ItemEnum,
) -> syn::Result<TokenStream> {
    let [
        owner_type,
        fields,
        evidence,
        origin,
        mode_type,
        local,
        closed,
    ] = spec.state_generics.idents([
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
    let all = Generics::new(input.generics.clone());
    let declaration = all.declaration();
    let arguments = all.application();
    let predicates = &all.predicates;
    let [
        input_value,
        ledger_value,
        connection_value,
        owner_value,
        key_value,
        mode_value,
        code_value,
        pointer_value,
        output_value,
        pending_value,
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
    ]);
    let mut arms = Vec::new();
    for variant in &input.variants {
        let case = &variant.ident;
        let label = case.to_string();
        let selected = product(input, variant);
        let tail = quote!(#connection_value, #owner_value, #key_value, #mode_value, #code_value);
        let operation = match label.as_str() {
            "Status" | "End" | "Task" => quote! {
                unsafe { #h2::server::response::raw::empty::<_,_,_,_,_,_,#local,#closed>(#input_value, #tail) };
                Ok(())
            },
            "Body" => quote! {
                let #pointer_value = #pointer_value.cast::<#selected>();
                let #pending_value = unsafe { #input_value.project(::core::ptr::NonNull::new_unchecked(
                    ::core::ptr::addr_of_mut!((*#pointer_value.as_ptr()).pending),
                )) };
                #h2::server::response::raw::pending::<_,_,_,_,_,#local,#closed>(#pending_value, #tail);
                Ok(())
            },
            "Head" | "DuplexHead" | "Duplex" => {
                let head = label != "Duplex";
                let duplex = label != "Head";
                let field = format_ident!("{}", if duplex { "input" } else { "head" });
                quote! {
                    let #pointer_value = #pointer_value.cast::<#selected>();
                    let #output_value = unsafe { #input_value.project(::core::ptr::NonNull::new_unchecked(
                        ::core::ptr::addr_of_mut!((*#pointer_value.as_ptr()).#field),
                    )) };
                    unsafe { #h2::server::response::raw::output::<_,_,_,_,_,_,#head,#duplex,#local,#closed>(#output_value, #tail) };
                    Ok(())
                }
            }
            _ if label.ends_with("Fixed") => quote! {
                let #pointer_value = #pointer_value.cast::<#selected>();
                let #output_value = unsafe { #input_value.project(::core::ptr::NonNull::new_unchecked(
                    ::core::ptr::addr_of_mut!((*#pointer_value.as_ptr()).output),
                )) };
                unsafe { #h2::server::response::raw::output::<_,_,_,_,_,_,false,false,#local,#closed>(#output_value, #tail) };
                Ok(())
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
                    let #input_value = unsafe { #input_value.project(#pointer_value.cast::<#selected>()) };
                    #h2::server::response::raw::ready::<_,_,_,_,_,_,#local,#closed>(#input_value, #tail);
                    Ok(())
                }
            }
            _ => quote! {
                let #input_value = unsafe { #input_value.project(#pointer_value.cast::<#selected>()) };
                #h2::server::response::raw::credited::<_,_,_,_,_,_,#local,#closed>(#input_value,#ledger_value,#tail)
            },
        };
        arms.push(quote!(#phase::#case => { #operation },));
    }
    Ok(quote! {
        impl #declaration #h2::server::task::Inputs<'d> for #name #arguments
        where #(#predicates,)* {
            fn reset<#owner_type: Copy, #fields, #evidence, #origin, #mode_type, const #local: bool, const #closed: bool>(
                mut #input_value: #core::body::credit::raw::Loan<#core::o3::mem::slot::Occupied<'_, Self>, #origin>,
                 #ledger_value: &mut #core::body::credit::raw::Ledger<'_, #origin>,
                 #connection_value: &mut #h2::conn::machine::Connection<'d,#h2::ServerRole,#fields,
                    #core::o3::buffer::storage::Shared<#core::o3::buffer::resident::State<'d>>,#http::field::metadata::section::rules::RejectPush,#evidence>,
                 #owner_value: #owner_type, #key_value: #h2::stream::Key,  #mode_value: &mut #mode_type, #code_value: #h2::frame::numbers::ErrorCode,
            ) -> Result<(), #h2::server::task::PayloadError>
            where #fields: #http::field::metadata::section::rules::Policy,
                #evidence: #h2::conn::event::Evidence, #origin: #core::body::credit::Origin,
                #mode_type: #core::life::Mode<#owner_type,#h2::stream::Key>,
            {
                let #pointer_value = #input_value.as_mut_ptr();
                match unsafe { ::core::ptr::addr_of!((*#pointer_value.as_ptr()).tag).read() } { #(#arms)* }
            }
        }
    })
}

fn task_input(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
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
    let bounds = spec.scoped_request_bounds(paths, &scope, entries.iter().map(|item| item.entry));
    let source_bounds = entries.iter().filter(|item| item.kind == spec::Kind::Fiber).map(|item| {
        if let Some(inline) = &item.entry.inline {
            let request = &inline.request;
            quote!(#request: #core::route::Own<'d, ::core::convert::Infallible, ::core::convert::Infallible>,)
        } else {
            let route = &item.entry.route;
            quote!(#route: #fiber::manifold::runtime::TaskRoute<
                'd, #state, ::core::convert::Infallible, ::core::convert::Infallible>,)
        }
    }).collect::<Vec<_>>();
    let parameters = if entries.is_empty() {
        quote!('d,)
    } else {
        quote!(#(#lives,)* #(#params,)* #(#outputs,)*)
    };
    let arguments = if entries.is_empty() {
        quote!('d,)
    } else {
        quote!(#(#lives,)* #(#args,)* #(#outputs,)*)
    };
    let name = format_ident!("{}H2Incoming", spec.name);
    let vis = &spec.vis;
    let mut input: syn::ItemEnum = syn::parse2(quote! {
        #vis enum #name<#parameters>
        where #bounds #(#source_bounds)* {}
    })?;
    for item in entries {
        let schema: syn::Type = syn::parse2(item.entry.schema(
            paths,
            state,
            &spec.state_generics.lifetime("env"),
        ))?;
        let prefix = syn::parse2(quote!(#h2::server::response::Head<'d>))?;
        let fixed_output = match &item.mode {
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
            fixed_output.as_ref(),
        )?);
    }
    input.variants.push(syn::parse2(
        quote!(Status { code: #http::payload::response::status::Code }),
    )?);
    input.variants.push(syn::parse2(
        quote!(Head { head: #h2::server::response::Head<'d> }),
    )?);
    input.variants.push(syn::parse2(quote!(Body {
        pending: #h2::server::response::Pending<'d>,
        state: #core::manifold::task::response::State,
    }))?);
    let streaming = context.exec.fibers().iter().any(|(task, producer)| {
        producer.stream && task.route.entry.method != crate::app::route::Method::Head
    }) || entries.iter().any(|item| {
        item.kind == spec::Kind::Stream && item.entry.method != crate::app::route::Method::Head
    });
    if streaming {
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
        .any(|item| item.kind == spec::Kind::Duplex && !item.entry.upgrade)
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
    let ty = quote!(#name<#arguments>);
    Ok((input, ty))
}

pub(in crate::app::serve::handle) fn incoming(
    paths: &Paths,
    context: &crate::app::serve::handle::Context<'_, '_, '_>,
) -> syn::Result<(TokenStream, TokenStream)> {
    let (input, ty) = task_input(paths, context)?;
    let definition = incoming_definition(paths, context.plan.spec, &input, &ty, true)?;
    let views = lane_views(&input, context);
    Ok((quote!(#definition #views), ty))
}

fn sync_input(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, ()>],
) -> syn::Result<(syn::ItemEnum, TokenStream)> {
    let h2 = &paths.h2;
    let http = &paths.http;
    let scope = spec.driver_scope(entries.iter().map(|item| item.entry));
    let lives = &scope.lifetimes;
    let params = &scope.parameters;
    let args = &scope.arguments;
    let parameters = if entries.is_empty() {
        quote!('d,)
    } else {
        quote!(#(#lives,)* #(#params,)*)
    };
    let arguments = if entries.is_empty() {
        quote!('d,)
    } else {
        quote!(#(#lives,)* #(#args,)*)
    };
    let bounds = spec.scoped_request_bounds(paths, &scope, entries.iter().map(|item| item.entry));
    let name = format_ident!("{}H2SyncIncoming", spec.name);
    let vis = &spec.vis;
    let mut input: syn::ItemEnum =
        syn::parse2(quote!(#vis enum #name<#parameters> where #bounds {}))?;
    for item in entries {
        let schema = syn::parse2(item.entry.schema(
            paths,
            spec.state.ty(),
            &spec.state_generics.lifetime("env"),
        ))?;
        input.variants.extend(request_cases(
            paths,
            &item.prepared,
            &schema,
            spec::Kind::Sync,
            !item.entry.guards.is_empty(),
            None,
            None,
        )?);
    }
    input.variants.push(syn::parse2(
        quote!(Status { code: #http::payload::response::status::Code }),
    )?);
    input.variants.push(syn::parse2(
        quote!(Head { head: #h2::server::response::Head<'d> }),
    )?);
    input.variants.push(syn::parse2(
        quote!(Body { pending: #h2::server::response::Pending<'d>, state: () }),
    )?);
    let ty = quote!(#name<#arguments>);
    Ok((input, ty))
}

pub(in crate::app::serve::handle) fn sync_incoming(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, ()>],
) -> syn::Result<(TokenStream, TokenStream)> {
    let (input, ty) = sync_input(paths, spec, entries)?;
    Ok((incoming_definition(paths, spec, &input, &ty, false)?, ty))
}

fn response_storage<'spec>(
    context: &handle::Context<'_, '_, '_>,
    item: &serve::RouteSpec<'spec, serve::Mode<'spec>>,
    h2: &Path,
    owner: &syn::Ident,
    parent: &syn::Ident,
    key: &syn::Ident,
    registry: &syn::Ident,
    index: &syn::Ident,
    app: &syn::Ident,
    storage: &syn::Ident,
) -> TokenStream {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let this = names.local("__response_source");
    let [f_core, f_state, f_tasks, f_quotas] =
        ["core", "state", "tasks", "quotas"].map(crate::macros::tokens::local);
    if let serve::Mode::Stream { task } = &item.mode {
        let task = serve::Task::new(item, task);
        let slot = task.slot();
        if item.entry.method == crate::app::route::Method::Head {
            let destination = crate::app::serve::flat::destination(spec);
            return quote! {
                let #app = *self.as_ref().project_ref().#f_core.project_ref().#f_state;
                let #storage = #destination::<(), #slot> { storage: () };
            };
        }
        let case = crate::app::serve::flat::case(
            &crate::app::serve::flat::name(spec, true),
            &task.phase("Body"),
        );
        let (_, quota) = crate::app::serve::flat::quota(
            context.exec.queued_quota(task),
            quote!(#this.#f_quotas),
        );
        quote! {
            let mut #this = self.as_mut().project().#f_core.project();
            let #app = *#this.#f_state;
            let #storage = #h2::server::task::Streams {
                scope: #this.#f_tasks.as_mut().scope(), table: #registry, index: #index,
                quota: #quota,
                connection: #owner, key: #key, parent: #parent.into(), tag: #case::Value,
            };
        }
    } else {
        quote! {
            let #app = *self.as_ref().project_ref().#f_core.project_ref().#f_state;
            let #storage = ();
        }
    }
}

fn task_begin(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    parser: &handle::head::Head,
    h2: &Path,
    planned: bool,
) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let state = spec.state.ty();
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let [
        head,
        length,
        boundary,
        book,
        connection,
        key,
        code,
        report,
        this,
    ] = names.locals([
        "__head",
        "__content_length",
        "__boundary",
        "__book",
        "__connection",
        "__key",
        "__head_status",
        "__report",
        "this",
    ]);
    let [
        tasks,
        index,
        mode_value,
        limits,
        owner,
        parent,
        work,
        requests,
        account,
        app_value,
        storage,
    ] = names.locals([
        "__registry",
        "__index",
        "__mode",
        "__limits",
        "__owner",
        "__parent",
        "__work",
        "__requests",
        "__account",
        "__app",
        "__storage",
    ]);
    let [f_core, f_state] = ["core", "state"].map(crate::macros::tokens::local);
    let identity = names.ident("__ID");
    let mut leaves = Vec::new();
    for item in &context.plan.entries {
        let route = &item.entry.route;
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let guard = handle::guard_type(&item.entry.guards);
        let method = item.entry.method.http_token(paths);
        let guard_open = format_ident!("{}GuardedOpen", item.prepared);
        let guard_finished = format_ident!("{}GuardedClosed", item.prepared);
        let guarded = quote!([#phase::#guard_open, #phase::#guard_finished]);
        let execute = match &item.mode {
            serve::Mode::Sync | serve::Mode::Stream { .. } => {
                let open = format_ident!("{}Open", item.prepared);
                let ready = format_ident!("{}Ready", item.prepared);
                let storage_source = response_storage(
                    context, item, h2, &owner, &parent, &key, &tasks, &index, &app_value, &storage,
                );
                let (call, guard_type, guard_args) = match guard {
                    Some(guard) => (quote!(begin_guarded), quote!(#guard,), quote!(&#method,)),
                    None => (
                        quote!(begin_buffered),
                        TokenStream::new(),
                        TokenStream::new(),
                    ),
                };
                let guard_tags = (!item.entry.guards.is_empty()).then(|| quote!(#guarded,));
                quote! {
                    #storage_source
                    let (#requests, #account) = unsafe { #book.parts() };
                    unsafe { #h2::server::task::#call::<Self::Incoming, #phase,
                        ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>,
                        #schema, _, #route, #guard_type #state, _, _, _, _, _, _, 9, true>(
                        #requests, #account, #key, #head, #guard_args #length,
                        <#route>::MAX_BODY, #boundary,
                        [#phase::#open,#phase::#ready], #guard_tags
                        #work, #limits, #connection, #owner, #app_value, #storage,
                        #mode_value, #report,
                    ) }
                }
            }
            serve::Mode::Fiber {
                task,
                fiber: producer,
            } => {
                let task = serve::Task::new(item, task);
                let case = crate::app::serve::flat::case(
                    &crate::app::serve::flat::name(spec, true),
                    &task.phase("Future"),
                );
                let total = context
                    .exec
                    .queued()
                    .filter(|task| task.capacity().is_some())
                    .count();
                let index_value = context.exec.queued_quota(task).map_or(0, |index| index);
                let maker = syn::Index::from(producer.slot);
                let [f_ids, f_tasks, f_quotas, f_makers, f_timer] =
                    ["ids", "tasks", "quotas", "task_producers", "timer"]
                        .map(crate::macros::tokens::local);
                let quota = usize::from(producer.quota.is_some());
                let quotas = if context.exec.queued().any(|task| task.capacity().is_some()) {
                    quote!(#this.#f_quotas)
                } else {
                    quote!(&mut [])
                };
                let open = format_ident!("{}Open", item.prepared);
                let finished = format_ident!("{}Build", item.prepared);
                let status = format_ident!("Status");
                let guard_report_type = guard.as_ref().map(|_| quote!(_,));
                let guard_report = guard.as_ref().map(|_| quote!(#report,));
                let (call, guard_type, guard_args, guard_tags) = match guard {
                    Some(guard) => (
                        quote!(begin_guarded_task),
                        quote!(#guard,),
                        quote!(&#method,),
                        quote!(#guarded,),
                    ),
                    None => (
                        quote!(begin_task),
                        TokenStream::new(),
                        TokenStream::new(),
                        TokenStream::new(),
                    ),
                };
                quote! {
                    let #this = self.as_mut().project().#f_core.project();
                    let (#requests, #account) = unsafe { #book.parts() };
                    unsafe { #h2::server::task::#call::<#identity, Self::Incoming, #schema, _,
                        #guard_type #phase, _, #case, _, #state, _, _, _, #guard_report_type #total, #index_value, #quota>(
                        #requests, #account, #key, #head, #guard_args #length,
                        <#route>::MAX_BODY, #boundary, #this.#f_ids,
                        [#phase::#open, #phase::#finished, #phase::#status], #guard_tags
                        #connection, #owner, #parent, #tasks, #index, #this.#f_tasks,
                        #quotas, #case::Value, &#this.#f_makers.#maker, #this.#f_state, #this.#f_timer,
                        #mode_value, #guard_report #limits,
                    ) }
                }
            }
            serve::Mode::Duplex { .. } => {
                let open = format_ident!("{}Open", item.prepared);
                let finished = format_ident!("{}Closed", item.prepared);
                match guard {
                    Some(guard) => quote! {
                        let #this = *self.as_ref().project_ref().#f_core.project_ref().#f_state;
                        let (#requests, #account) = unsafe { #book.parts() };
                        unsafe { #h2::server::task::begin_guarded_duplex::<Self::Incoming,
                            #schema, #guard, #state, #phase, _, _, _, _>(
                            #requests, #account, #key, #head, &#method, #length, #boundary,
                            [#phase::#open, #phase::#finished], #guarded, #this, #connection,
                            #owner, #limits, #mode_value, #report,
                        ) }
                    },
                    None => quote! {
                        let (#requests, _) = unsafe { #book.parts() };
                        unsafe { #h2::server::task::begin_duplex::<Self::Incoming, _, #phase, _, _, _>(
                            #requests, #key, #head, #length, #boundary,
                            [#phase::#open, #phase::#finished], #connection, #owner, #limits, #mode_value,
                        ) }
                    },
                }
            }
        };
        leaves.push(execute);
    }
    let reject = quote! {
        #book.reject_head::<#identity,_,_,_>(
            self,#connection,#tasks,#index,#owner,#key,#boundary,
            #code,#phase::Status,#limits,#mode_value,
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

fn task_poll(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let build_type = format_ident!("{}H2IncomingBuild", spec.name);
    let (definition, _) = task_input(paths, context)?;
    let id_type = names.ident("__ID");
    let [input, build, ledger, mode, this] =
        names.locals(["__input", "__build", "__ledger", "__mode", "this"]);
    let f_core = crate::macros::tokens::local("core");
    let [row, value] = names.locals(["__selected_row", "__selected_value"]);
    let [connection, owner, parent, registry, index] = names.locals([
        "__connection",
        "__owner",
        "__parent",
        "__registry",
        "__index",
    ]);
    let [f_tasks, f_quotas, f_makers, f_state, f_timer] =
        ["tasks", "quotas", "task_producers", "state", "timer"].map(crate::macros::tokens::local);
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
        let case = crate::app::serve::flat::case(
            &crate::app::serve::flat::name(spec, true),
            &task.phase("Future"),
        );
        let quota_index = context.exec.queued_quota(task).map_or(0, |index| index);
        let quota_count = usize::from(producer.quota.is_some());
        let maker = syn::Index::from(producer.slot);
        let schema = item
            .entry
            .schema(paths, spec.state.ty(), &names.lifetime("env"));
        let codec = quote!(<#schema as #core::route::Own<'d,::core::convert::Infallible,::core::convert::Infallible>>::Codec);
        let open = format_ident!("{}Open", item.prepared);
        let finished = format_ident!("{}Build", item.prepared);
        let open_layout = product(&definition, find_case(&definition, &open)?);
        let finished_layout = product(&definition, find_case(&definition, &finished)?);
        let open_input = selected_parts(spec, &input, &quote!(#open_layout));
        let finished_input = selected_parts(spec, &input, &quote!(#finished_layout));
        let quotas = if total == 0 {
            quote!(&mut [])
        } else {
            quote!(#this.#f_quotas)
        };
        arms.extend(quote!{
            #build_type::#open=>{
                #open_input
                let #this=self.as_mut().project().#f_core.project();
                unsafe{#h2::server::task::task_open::<#id_type,Self::Incoming,_,#schema,#codec,#phase,_,_,_,true>(
                    #row,#value,#ledger,#core::body::DEFAULT_BUILD_STEP_BUDGET,#connection,#owner,#registry,#index,#this.#f_tasks,#quotas,#mode
                )};
                #core::manifold::schedule::ControlTurn::idle()
            }
            #build_type::#finished=>{
                #finished_input
                let #this=self.as_mut().project().#f_core.project();
                unsafe{#h2::server::task::task_finished::<#id_type,Self::Incoming,#schema,#codec,#phase,
                    _,_,#case,_,_,_,_,_,#total,#quota_index,#quota_count,true>(
                    #row,#value,#ledger,#core::body::DEFAULT_BUILD_STEP_BUDGET,#connection,#owner,#parent,#registry,#index,
                    #this.#f_tasks,#quotas,#case::Value,&#this.#f_makers.#maker,#this.#f_state,#this.#f_timer,#mode
                )}
            }
        });
    }
    Ok(quote! {
        let #build = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        ).cast::<#build_type>();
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
    let core = &paths.core;
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let duplex = context.plan.duplex.ty(paths, true);
    let (definition, _) = task_input(paths, context)?;
    let [input, pointer, ledger, mode, data, boundary] = names.locals([
        "__input",
        "__pointer",
        "__ledger",
        "__mode",
        "__data",
        "__boundary",
    ]);
    let [connection, owner, parent, registry, index, limits] = names.locals([
        "__connection",
        "__owner",
        "__parent",
        "__registry",
        "__index",
        "__limits",
    ]);
    let [row, value] = names.locals(["__selected_row", "__selected_value"]);
    let [this] = names.locals(["this"]);
    let f_core = crate::macros::tokens::local("core");
    let [f_tasks, f_quotas, f_makers, f_state, f_timer] =
        ["tasks", "quotas", "task_producers", "state", "timer"].map(crate::macros::tokens::local);
    let count = names.ident("__DATA");
    let id = names.ident("__ID");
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
            let case = crate::app::serve::flat::case(
                &crate::app::serve::flat::name(spec, true),
                &task.phase("Future"),
            );
            let quota_index = context.exec.queued_quota(task).map_or(0, |index| index);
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
                let layout = product(&definition, find_case(&definition, variant)?);
                let selected = selected_parts(spec, &input, &quote!(#layout));
                let call = if done {
                    quote! {
                        #h2::server::task::receive_task_finished::<#id,Self::Incoming,_,#schema,#codec,#phase,_,_,_,true,#count>(
                            #row,#value,#data,#boundary,#ledger,#connection,#owner,#registry,#index,#this.#f_tasks,#quotas,#mode);
                        #core::manifold::schedule::ControlTurn::idle()
                    }
                } else {
                    quote! {
                        #h2::server::task::task_receive::<#id,Self::Incoming,#schema,#codec,#phase,
                            _,_,#case,_,_,_,_,_,#total,#quota_index,#quota,true,#count>(
                            #row,#value,#phase::#finished,#data,#boundary,#ledger,#core::body::DEFAULT_BUILD_STEP_BUDGET,#connection,#owner,#parent,
                            #registry,#index,#this.#f_tasks,#quotas,#case::Value,&#this.#f_makers.#maker,
                            #this.#f_state,#this.#f_timer,#mode,#limits)
                    }
                };
                arms.extend(quote!(#phase::#variant=>{#selected let #this=self.as_mut().project().#f_core.project();unsafe{#call}}));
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
                    let h = field_type(find_case(&definition, variant)?, "head")?;
                    arms.extend(quote!(#phase::#variant=>{#take unsafe{
                        #h2::server::task::receive_pending_duplex::<_,#phase,#h,_,_,_,#count,#done>(
                            #row,#phase::#finished,#data,#boundary,#connection,#owner,#mode);
                    } #core::manifold::schedule::ControlTurn::idle()}));
                }
            } else {
                let h = field_type(find_case(&definition, &open)?, "head")?;
                let codec = quote!(<#schema as #core::route::Schema>::Body);
                arms.extend(quote!{
                    #phase::#open=>{unsafe{#h2::server::task::receive::<_,_,_,_,_,_,#codec,#h,#phase,
                        ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>,9,true,#count,1>(
                        #connection,#owner,#limits,#input,#phase::#finished,[#phase::#finished],#data,#boundary,#ledger,#mode)};
                        #core::manifold::schedule::ControlTurn::idle()}
                    #phase::#finished=>{#h2::server::task::receive_output::<_,_,_,_,9,#count,false>(#input,#data,#boundary,#owner,#mode);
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
                let selected = find_case(&definition, variant)?;
                let product = product(&definition, selected);
                let h = field_type(selected, "head")?;
                let call = if item.kind == spec::Kind::Duplex {
                    quote! {#take unsafe{
                        #h2::server::task::receive_pending_duplex::<_,#phase,#h,_,_,_,#count,#done>(
                            #row,#phase::#finished,#data,#boundary,#connection,#owner,#mode);
                    }}
                } else if done {
                    quote! {unsafe{
                        #h2::server::task::receive_finished::<_,#product,_,_,_,_,_,9,true,#count>(#input,#data,#boundary,#ledger,#connection,#owner,#mode);
                    }}
                } else {
                    quote! {unsafe{
                        #h2::server::task::receive::<_,_,_,_,_,_,#codec,#h,#phase,::core::mem::MaybeUninit<#h2::server::response::Head<'d>>,9,true,#count,0>(
                            #connection,#owner,#limits,#input,#phase::#finished,[],#data,#boundary,#ledger,#mode);
                    }}
                };
                arms.extend(quote!(#phase::#variant=>{#call #core::manifold::schedule::ControlTurn::idle()}));
            }
        }
    }
    let outputs = definition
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
        #h2::server::task::receive_output::<_,_,_,_,9,#count,true>(#input,#data,#boundary,#owner,#mode);
        #core::manifold::schedule::ControlTurn::idle()
    }});
    if context
        .plan
        .entries
        .iter()
        .any(|item| item.kind == spec::Kind::Duplex && !item.entry.upgrade)
    {
        for (variant, head) in [
            (format_ident!("DuplexHead"), true),
            (format_ident!("Duplex"), false),
        ] {
            arms.extend(quote!{#phase::#variant=>{#take unsafe{
                #h2::server::task::receive_duplex::<_,#duplex,#phase,_,_,_,#count,#head>(#row,#data,#boundary,#connection,#owner,#mode);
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
    let core = &paths.core;
    let state = spec.state.ty();
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let guarded_type = format_ident!("{}H2IncomingGuarded", spec.name);
    let id_type = names.ident("__ID");
    let [input, guarded, ledger, mode, report, this] = names.locals([
        "__input",
        "__guarded",
        "__ledger",
        "__mode",
        "__report",
        "this",
    ]);
    let f_core = crate::macros::tokens::local("core");
    let [connection, owner, parent, registry, index, limits] = names.locals([
        "__connection",
        "__owner",
        "__parent",
        "__registry",
        "__index",
        "__limits",
    ]);
    let [f_state, f_ids, f_tasks, f_quotas, f_makers, f_timer] =
        ["state", "ids", "tasks", "quotas", "task_producers", "timer"]
            .map(crate::macros::tokens::local);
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
                    let receiving =
                        format_ident!("{}{}", item.prepared, if done { "Build" } else { "Open" });
                    let own_codec = quote!(<#schema as #core::route::Own<'d,::core::convert::Infallible,::core::convert::Infallible>>::Codec);
                    if done {
                        let task = serve::Task::new(item, task);
                        let case = crate::app::serve::flat::case(
                            &crate::app::serve::flat::name(spec, true),
                            &task.phase("Future"),
                        );
                        let quota_index = context.exec.queued_quota(task).map_or(0, |index| index);
                        let quota = usize::from(producer.quota.is_some());
                        let maker = syn::Index::from(producer.slot);
                        let quotas = if total == 0 {
                            quote!(&mut [])
                        } else {
                            quote!(#this.#f_quotas)
                        };
                        quote! {
                            let #this=self.as_mut().project().#f_core.project();
                            unsafe{#h2::server::task::guard_task_finished::<#id_type,Self::Incoming,#schema,#own_codec,#guard,#phase,
                                _,_,#case,_,#state,_,_,_,_,#total,#quota_index,#quota>(
                                #input,&#method,#this.#f_ids,#phase::#receiving,#phase::Status,#ledger,#core::body::DEFAULT_BUILD_STEP_BUDGET,
                                #connection,#owner,#parent,#registry,#index,#this.#f_tasks,#quotas,#case::Value,
                                &#this.#f_makers.#maker,#this.#f_state,#this.#f_timer,#mode,#report,#limits)}
                        }
                    } else {
                        quote! {
                            let #this=self.as_ref().project_ref().#f_core.project_ref();
                            (unsafe{#h2::server::task::guard_task_open::<Self::Incoming,#schema,#own_codec,#guard,#state,#phase,_,_,_,_,_>(
                                #input,&#method,#this.#f_state,&#this.#f_ids,#phase::#receiving,#phase::Status,#ledger,
                                #connection,#owner,#limits,#mode,#report)},#core::manifold::schedule::ControlTurn::idle())
                        }
                    }
                }
                serve::Mode::Sync | serve::Mode::Stream { .. } => {
                    let next =
                        format_ident!("{}{}", item.prepared, if done { "Ready" } else { "Open" });
                    let call = if done {
                        quote! {unsafe{#h2::server::task::guard_buffered_finished::<Self::Incoming,#schema,#codec,#guard,#state,#phase,_,_,_,_,_>(
                        #input,&#method,#phase::#next,#this,#ledger,#connection,#owner,#limits,#mode,#report)}}
                    } else {
                        quote! {(unsafe{#h2::server::task::guard_buffered_open::<Self::Incoming,#schema,#codec,#guard,#state,#phase,
                        ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>,_,_,_,_,_,_,9,true,false>(
                        #input,&#method,#phase::#next,#this,#ledger,#connection,#owner,#limits,#mode,#report)},
                        #core::manifold::schedule::ControlTurn::idle())}
                    };
                    quote! {let #this=*self.as_ref().project_ref().#f_core.project_ref().#f_state;#call}
                }
                serve::Mode::Duplex { .. } => {
                    let next =
                        format_ident!("{}{}", item.prepared, if done { "Closed" } else { "Open" });
                    quote! {let #this=*self.as_ref().project_ref().#f_core.project_ref().#f_state;
                    (unsafe{#h2::server::task::guard_duplex::<Self::Incoming,#schema,#guard,#state,#phase,_,_,_,_,_>(
                        #input,&#method,#this,#phase::#next,#ledger,#connection,#owner,#limits,#mode,#report)},
                        #core::manifold::schedule::ControlTurn::idle())}
                }
            };
            arms.extend(quote!(#guarded_type::#variant=>{#terminal}));
        }
    }
    Ok(quote! {
        let #guarded = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        ).cast::<#guarded_type>();
        match unsafe { #guarded.as_ptr().read() } { #arms }
    })
}

fn task_response(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
    h2: &Path,
) -> syn::Result<TokenStream> {
    let spec = context.plan.spec;
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let state = spec.state.ty();
    let phase = format_ident!("{}H2IncomingPhase", spec.name);
    let duplex = context.plan.duplex.ty(paths, true);
    let (definition, _) = task_input(paths, context)?;
    let id_type = names.ident("__ID");
    let [input, pointer, mode, report, this, storage] = names.locals([
        "__input",
        "__pointer",
        "__mode",
        "__report",
        "this",
        "__storage",
    ]);
    let [connection, owner, parent, registry, index, key] = names.locals([
        "__connection",
        "__owner",
        "__parent",
        "__registry",
        "__index",
        "__key",
    ]);
    let row = names.local("__selected_row");
    let [f_core, f_state, f_tasks, f_quotas] =
        ["core", "state", "tasks", "quotas"].map(crate::macros::tokens::local);
    let quotas = if context.exec.queued().any(|task| task.capacity().is_some()) {
        quote!(#this.#f_quotas)
    } else {
        quote!(&mut [])
    };
    let (output_parts, output_end) = if context.exec.queued().next().is_some() {
        (
            quote!(let #this=self.as_mut().project().#f_core.project();),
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
                let source = response_storage(
                    context, item, h2, &owner, &parent, &key, &registry, &index, &this, &storage,
                );
                arms.extend(quote!{
                    #phase::#open=>{#idle}
                    #phase::#ready=>{#source unsafe{#h2::server::task::ready::<Self::Incoming,#phase,
                        ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>,#schema,#codec,#route,#state,_,_,_,_,_,_,_,9,true>(
                        #input,#connection,#owner,#this,#storage,#mode,#report)}}
                });
            }
            serve::Mode::Fiber {
                fiber: producer, ..
            } => {
                let build = format_ident!("{}Build", item.prepared);
                arms.extend(quote!(#phase::#open|#phase::#build=>{#idle}));
                if !producer.stream {
                    let fixed = format_ident!("{}Fixed", item.prepared);
                    let value = field_type(find_case(&definition, &fixed)?, "output")?;
                    arms.extend(quote!(#phase::#fixed=>{#take unsafe{
                        #h2::server::task::write_fixed::<Self::Incoming,#phase,#route,#value,_,_,_,_,true>(#row,#connection,#owner,#mode,#report)
                    }}));
                }
            }
            serve::Mode::Duplex { family } => {
                let family = family.index();
                let closed = format_ident!("{}Closed", item.prepared);
                let head = field_type(find_case(&definition, &open)?, "head")?;
                for (variant, finished) in [(&open, false), (&closed, true)] {
                    let call = if item.entry.upgrade {
                        quote! {
                            #h2::server::task::reject_duplex::<Self::Incoming,#phase,#head,_,_,_,_>(
                                #row,#http::payload::response::status::Code::INTERNAL_SERVER_ERROR,#phase::Status,#connection,#owner,#mode,#report)
                        }
                    } else {
                        quote! {
                            #h2::server::task::respond_duplex::<Self::Incoming,Self,#duplex,#phase,#schema,#route,#state,_,_,_,_,#family,#finished>(
                                #row,#phase::Status,#phase::DuplexHead,#phase::Duplex,#this,#connection,#owner,#mode,#report)
                        }
                    };
                    arms.extend(quote!(#phase::#variant=>{#take let #this=*self.as_ref().project_ref().#f_core.project_ref().#f_state;unsafe{#call}}));
                }
            }
        }
    }
    let code = names.local("__status");
    arms.extend(quote!{
        #phase::Status=>{#take let mut #row=#row;let #code=unsafe{(*#row.as_mut_ptr().cast::<#h2::server::response::raw::Status<#phase>>().as_ptr()).code};
            unsafe{#h2::server::task::write_status::<Self::Incoming,_,_,_,_,_,9,true>(#row,#code,#connection,#owner,#mode,#report)}}
        #phase::Head=>{#take #output_parts unsafe{#h2::server::task::write_head::<Self::Incoming,_,_,_,_,_,_,9,true>(
            #h2::server::task::Output::selected(#row),#connection,#owner,#output_end,#mode,#report)}}
        #phase::Body=>{#take #output_parts unsafe{#h2::server::task::write_body::<Self::Incoming,_,_,_,_,_,_,9,true>(
            #h2::server::task::Output::selected(#row),#connection,#owner,#output_end,#mode,#report)}}
    });
    if definition.variants.iter().any(|v| v.ident == "Task") {
        arms.extend(
            quote!(#phase::Task=>{#take let #this=self.as_mut().project().#f_core.project();unsafe{
                #h2::server::task::write_task::<#id_type,Self,_,_,_,_>(
                    #row,#connection,#owner,#registry,#index,#this.#f_tasks,#quotas,#mode,#report)
            }}),
        );
    }
    if definition.variants.iter().any(|v| v.ident == "End") {
        arms.extend(quote!(#phase::End=>{#take unsafe{#h2::server::task::write_end::<_,_,_,_,_>(#row,#connection,#owner,#mode,#report)}}));
    }
    if definition.variants.iter().any(|v| v.ident == "Duplex") {
        arms.extend(quote!{
            #phase::DuplexHead=>{#take unsafe{#h2::server::task::write_duplex_head::<Self::Incoming,#duplex,#phase,_,_,_,_>(#row,#phase::Duplex,#connection,#owner,#mode,#report)}}
            #phase::Duplex=>{#take unsafe{#h2::server::task::write_duplex::<Self::Incoming,#duplex,#phase,_,_,_,_>(#row,#connection,#owner,#mode,#report)}}
        });
    }
    let dispatch = quote!(match unsafe{#pointer.cast::<#phase>().as_ptr().read()}{#arms});
    Ok(quote! {
        let #key = #input.get().key();
        let #pointer = ::core::ptr::NonNull::from(
            unsafe { #input.as_mut_ptr().as_mut().get_mut() },
        );
        #dispatch
    })
}

fn sync_begin(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, ()>],
    parser: &handle::head::Head,
    h2: &Path,
    state_expr: &TokenStream,
) -> syn::Result<TokenStream> {
    let names = &spec.state_generics;
    let core = &paths.core;
    let state = spec.state.ty();
    let phase = format_ident!("{}H2SyncIncomingPhase", spec.name);
    let [
        head,
        length,
        book,
        connection,
        limits,
        key,
        boundary,
        owner,
        report,
        code,
        work,
        requests,
        account,
    ] = names.locals([
        "__head",
        "__content_length",
        "__book",
        "__connection",
        "__limits",
        "__key",
        "__boundary",
        "__owner",
        "__report",
        "__head_status",
        "__work",
        "__requests",
        "__account",
    ]);
    let leaves:Vec<_>=entries.iter().map(|item| {
        let schema=item.entry.schema(paths,state,&names.lifetime("env"));
        let route=&item.entry.route;
        let open=format_ident!("{}Open",item.prepared);
        let ready=format_ident!("{}Ready",item.prepared);
        let terminal=if let Some(guard)=handle::guard_type(&item.entry.guards) {
            let method=item.entry.method.http_token(paths);
            let guard_open=format_ident!("{}GuardedOpen",item.prepared);
            let guard_finished=format_ident!("{}GuardedClosed",item.prepared);
            quote! {#h2::server::task::begin_guarded::<_,#phase,(),#schema,_,#route,#guard,#state,
                _,_,_,_,_,(),7,false>(
                #requests,#account,#key,#head,&#method,#length,<#route>::MAX_BODY,#boundary,
                [#phase::#open,#phase::#ready],[#phase::#guard_open,#phase::#guard_finished],
                #work,#limits,#connection,#owner,#state_expr,(),&mut #core::life::mode::Disabled,#report,
            )}
        } else {
            quote! {#h2::server::task::begin_buffered::<_,#phase,(),#schema,_,#route,#state,
                _,_,_,_,_,(),7,false>(
                #requests,#account,#key,#head,#length,<#route>::MAX_BODY,#boundary,
                [#phase::#open,#phase::#ready],#work,#limits,#connection,#owner,
                #state_expr,(),&mut #core::life::mode::Disabled,#report,
            )}
        };
        quote! {{let (#requests,#account)=unsafe{#book.parts()};unsafe{#terminal}}}
    }).collect();
    let reject = quote! {{unsafe{#book.status_sync(#connection,#key,#code,#phase::Status,#limits)};Ok(::core::ops::ControlFlow::Continue(()))}};
    let select = parser.parse(paths, spec, entries, true, Some((&leaves, &reject)));
    Ok(select)
}

fn sync_events(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, ()>],
    h2: &Path,
) -> syn::Result<TokenStream> {
    let names = &spec.state_generics;
    let core = &paths.core;
    let tag = format_ident!("{}H2SyncIncomingPhase", spec.name);
    let (definition, _) = sync_input(paths, spec, entries)?;
    let count = names.ident("__DATA");
    let [input, value, ledger, connection, limits, data, boundary] = names.locals([
        "__input",
        "__value",
        "__ledger",
        "__connection",
        "__limits",
        "__data",
        "__boundary",
    ]);
    let mut arms = TokenStream::new();
    for item in entries {
        let schema = item
            .entry
            .schema(paths, spec.state.ty(), &names.lifetime("env"));
        let codec = quote!(<#schema as #core::route::Schema>::Body);
        let ready = format_ident!("{}Ready", item.prepared);
        for guarded in [false, true] {
            if guarded && item.entry.guards.is_empty() {
                continue;
            }
            let open = format_ident!(
                "{}{}",
                item.prepared,
                if guarded { "GuardedOpen" } else { "Open" }
            );
            let finished = if guarded {
                format_ident!("{}GuardedClosed", item.prepared)
            } else {
                ready.clone()
            };
            let head = field_type(find_case(&definition, &open)?, "head")?;
            let (count_ready, tags) = if guarded {
                (0usize, quote!([]))
            } else {
                (1usize, quote!([#tag::#ready]))
            };
            arms.extend(quote!(#tag::#open=>unsafe{
                #h2::server::task::receive::<_,_,_,_,_,_,#codec,#head,#tag,(),7,false,#count,#count_ready>(
                    #connection,(),#limits,#input,#tag::#finished,#tags,#data,#boundary,#ledger,&mut #core::life::mode::Disabled)
            }));
            if guarded {
                let product = product(&definition, find_case(&definition, &finished)?);
                arms.extend(quote!(#tag::#finished=>unsafe{
                    #h2::server::task::receive_finished::<_,#product,_,_,_,_,_,7,false,#count>(
                        #input,#data,#boundary,#ledger,#connection,(),&mut #core::life::mode::Disabled)
                }));
            }
        }
        let product = product(&definition, find_case(&definition, &ready)?);
        arms.extend(quote!(#tag::#ready=>unsafe{#h2::server::task::receive_ready::<_,#product,_,_,_,#count>(#input,#data,#connection)}));
    }
    arms.extend(quote!(#tag::Status|#tag::Head|#tag::Body=>{
        #h2::server::task::receive_output::<_,_,_,_,7,#count,false>(#input,#data,#boundary,(),&mut #core::life::mode::Disabled);
    }));
    Ok(quote! {
        let #value=unsafe{(*#input.as_mut_ptr().as_ptr()).as_mut_ptr()}.cast::<#tag>();
        match unsafe{#value.as_ptr().read()}{#arms}
        #core::manifold::schedule::ControlTurn::idle()
    })
}

fn sync_respond(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, ()>],
    h2: &Path,
    state_expr: &TokenStream,
) -> syn::Result<TokenStream> {
    let names = &spec.state_generics;
    let core = &paths.core;
    let state = spec.state.ty();
    let phase = format_ident!("{}H2SyncIncomingPhase", spec.name);
    let [
        input,
        value,
        ledger,
        connection,
        limits,
        owner,
        report,
        control,
        key,
    ] = names.locals([
        "__input",
        "__value",
        "__ledger",
        "__connection",
        "__limits",
        "__owner",
        "__report",
        "__control",
        "__key",
    ]);
    let row = names.local("__selected_row");
    let code = names.local("__status");
    let take = selected_row(spec, &input);
    let mut arms = TokenStream::new();
    for item in entries {
        let schema = item.entry.schema(paths, state, &names.lifetime("env"));
        let codec = quote!(<#schema as #core::route::Schema>::Body);
        let route = &item.entry.route;
        let open = format_ident!("{}Open", item.prepared);
        let ready = format_ident!("{}Ready", item.prepared);
        arms.extend(quote!{
            #phase::#open=>{#take #core::manifold::schedule::ControlTurn::idle().apply(#row)}
            #phase::#ready=>unsafe{#h2::server::task::ready::<Self::Incoming,#phase,(),#schema,#codec,#route,#state,_,_,_,_,_,_,_,7,false>(
                #input,#connection,#owner,#state_expr,(),&mut #core::life::mode::Disabled,#report)}
        });
        if let Some(guard) = handle::guard_type(&item.entry.guards) {
            let method = item.entry.method.http_token(paths);
            let guarded_open = format_ident!("{}GuardedOpen", item.prepared);
            let guarded_closed = format_ident!("{}GuardedClosed", item.prepared);
            arms.extend(quote!{
                #phase::#guarded_open=>{
                    let #key=#input.get().key();
                    let #control=unsafe{#h2::server::task::guard_buffered_open::<Self::Incoming,#schema,#codec,#guard,#state,#phase,(),_,_,_,_,_,_,7,false,true>(
                        #input,&#method,#phase::#open,#state_expr,#ledger,#connection,#owner,#limits,&mut #core::life::mode::Disabled,#report)};
                    if let ::core::ops::ControlFlow::Break(#control)=#control{#connection.streams().cancel(#key,#control);}
                    #core::manifold::schedule::ControlTurn::idle()
                }
                #phase::#guarded_closed=>unsafe{#h2::server::task::guarded_ready::<Self::Incoming,#phase,#schema,#codec,#guard,#route,#state,_,_,_,_,_>(
                    #input,&#method,#phase::#ready,#ledger,#connection,#limits,#state_expr,#owner,#report)}
            });
        }
    }
    arms.extend(quote!{
        #phase::Status=>{#take let mut #row=#row;let #code=unsafe{(*#row.as_mut_ptr().cast::<#h2::server::response::raw::Status<#phase>>().as_ptr()).code};
            unsafe{#h2::server::task::write_status::<Self::Incoming,_,_,_,_,_,7,false>(#row,#code,#connection,#owner,&mut #core::life::mode::Disabled,#report)}}
        #phase::Head=>{#take unsafe{#h2::server::task::write_head::<Self::Incoming,_,_,_,_,_,_,7,false>(
            #h2::server::task::Output::selected(#row),#connection,#owner,
            ::core::ops::ControlFlow::<_,::core::convert::Infallible>::Break(#core::life::Outcome::Completed),&mut #core::life::mode::Disabled,#report)}}
        #phase::Body=>{#take unsafe{#h2::server::task::write_body::<Self::Incoming,_,_,_,_,_,_,7,false>(
            #h2::server::task::Output::selected(#row),#connection,#owner,
            ::core::ops::ControlFlow::<_,::core::convert::Infallible>::Break(#core::life::Outcome::Completed),&mut #core::life::mode::Disabled,#report)}}
    });
    Ok(quote! {
        let #value=unsafe{(*#input.as_mut_ptr().as_ptr()).as_mut_ptr()}.cast::<#phase>();
        match unsafe{#value.as_ptr().read()}{#arms}
    })
}
