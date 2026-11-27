use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{
        serve::{self, handle},
        spec,
    },
    runtime::paths::Paths,
};

pub(in crate::app::serve::handle) struct Body {
    pub(in crate::app::serve::handle) definition: TokenStream,
    pub(super) h2: TokenStream,
    pub(super) h3: TokenStream,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Protocol {
    H2,
    H2Sync,
    H3,
}

impl Protocol {
    pub(super) fn name(self, spec: &spec::Spec) -> syn::Ident {
        format_ident!(
            "{}{}Incoming",
            spec.name,
            match self {
                Self::H2 => "H2",
                Self::H2Sync => "H2Sync",
                Self::H3 => "H3",
            }
        )
    }

    pub(super) fn raw(self, spec: &spec::Spec) -> syn::Ident {
        spec.state_generics.ident(match self {
            Self::H2 => "__h2_incoming_raw",
            Self::H2Sync => "__h2_sync_incoming_raw",
            Self::H3 => "__h3_incoming_raw",
        })
    }
}

pub(super) fn codec(
    paths: &Paths,
    schema: &TokenStream,
    kind: spec::Kind,
    guarded: bool,
) -> TokenStream {
    let core = &paths.core;
    if kind == spec::Kind::Fiber {
        let own = quote!(<#schema as #core::route::Own>::Codec<'d>);
        if guarded {
            quote!(<#own as #core::body::Codec<'d>>::Buffer)
        } else {
            own
        }
    } else {
        quote!(<<#schema as #core::route::Schema>::Body as #core::body::Policy>::Codec<'d>)
    }
}

pub(super) fn buffered_type(paths: &Paths, codec: &TokenStream, finished: bool) -> TokenStream {
    let core = &paths.core;
    if finished {
        quote!(#core::body::Body<'d, #codec, <#codec as #core::body::Codec<'d>>::Credit>)
    } else {
        quote!(#core::body::Receiving<'d, #codec>)
    }
}

pub(in crate::app::serve::handle) fn build(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
) -> Body {
    let (h2_definition, h2) = paths
        .h2()
        .map(|_| {
            define(
                paths,
                context.plan.spec,
                &context.plan.entries,
                Protocol::H2,
            )
        })
        .unwrap_or_default();
    let (h3_definition, h3) = paths
        .h3()
        .map(|_| {
            define(
                paths,
                context.plan.spec,
                &context.plan.entries,
                Protocol::H3,
            )
        })
        .unwrap_or_default();
    Body {
        definition: quote!(#h2_definition #h3_definition),
        h2,
        h3,
    }
}

pub(in crate::app::serve::handle) fn sync(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, ()>],
) -> (TokenStream, TokenStream) {
    define(paths, spec, entries, Protocol::H2Sync)
}

fn define<M>(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, M>],
    protocol: Protocol,
) -> (TokenStream, TokenStream) {
    let ns_core = &paths.core;
    let ns_http = &paths.http;
    let stored = entries.iter().filter(|item| {
        protocol != Protocol::H3 || matches!(item.kind, spec::Kind::Sync | spec::Kind::Fiber)
    });
    let scope = spec.driver_scope(stored.clone().map(|item| item.entry));
    let lives = &scope.lifetimes;
    let params = &scope.parameters;
    let args = &scope.arguments;
    let bounds = spec.request_bounds(paths, stored.map(|item| item.entry));
    let env = spec.state_generics.lifetime("env");
    let state = spec.state.ty();
    let raw = protocol.raw(spec);
    let ident = protocol.name(spec);
    let vis = &spec.vis;
    let h2 = protocol != Protocol::H3;
    let queued = protocol == Protocol::H2;
    let native = &paths.h2;
    let guard_link = queued.then(|| quote!(link: #native::server::task::AdmissionLink,));
    let task_link = queued.then(|| quote!(link: #native::server::task::BuildLink,));
    let mut variants = Vec::new();
    let mut tags = Vec::new();
    let mut admission_tags = Vec::new();
    let mut build_tags = Vec::new();
    let mut admission_mut = Vec::new();
    let mut build_mut = Vec::new();
    let mut release = Vec::new();
    let mut count = 0usize;
    let mut admission_count = 0usize;
    let mut build_count = 0usize;

    for item in entries {
        let entry = item.entry;
        let variant = &item.prepared;
        let schema = entry.schema(paths, state, &env);
        let policy = quote!(<#schema as #ns_core::route::Schema>::Body);
        let policy_codec = quote!(<#policy as #ns_core::body::Policy>::Codec<'d>);
        let head = quote!(
            <<#schema as #ns_core::route::Schema>::Head
                as #ns_core::request::raw::Projection<#schema>>::Data<
                    #ns_http::field::metadata::section::storage::Bytes
                >
        );
        let fields = |head: &TokenStream, body: TokenStream| {
            if protocol == Protocol::H2Sync {
                quote!(body: #body, head: #head,)
            } else {
                quote!(head: #head, body: #body,)
            }
        };
        let receiving = |head: &TokenStream, codec: &TokenStream, finished: bool| {
            fields(head, buffered_type(paths, codec, finished))
        };
        if h2 && !entry.guards.is_empty() {
            let open = format_ident!("{variant}GuardedOpen");
            let finished = format_ident!("{variant}GuardedFinished");
            let raw_head = quote!(
                #ns_core::request::raw::Parsed<
                    #ns_core::request::Head<
                        #ns_http::field::metadata::section::storage::Bytes,
                        <#schema as #ns_core::route::Schema>::Frame,
                    >,
                    #schema,
                >
            );
            let open_tag = proc_macro2::Literal::usize_unsuffixed(count);
            let finished_tag = proc_macro2::Literal::usize_unsuffixed(count + 1);
            tags.push((open.clone(), open_tag.clone()));
            tags.push((finished.clone(), finished_tag.clone()));
            count += 2;
            admission_count += 2;
            admission_tags.push(quote!(#open = #open_tag, #finished = #finished_tag,));
            if item.kind == spec::Kind::Duplex {
                let chain = quote!(#ns_core::o3::buffer::segments::Source<'d>);
                variants.push(quote! {
                    #open {
                        #guard_link
                        head: #raw_head,
                        content_length: ::core::option::Option<usize>,
                        body: #chain,
                    } = #open_tag,
                    #finished {
                        #guard_link
                        head: #raw_head,
                        content_length: ::core::option::Option<usize>,
                        body: #chain,
                    } = #finished_tag,
                });
                release.push(quote! {
                    Self::#open { .. } | Self::#finished { .. } => {
                        ::core::mem::drop(input);
                        None
                    }
                });
            } else {
                let codec = codec(paths, &schema, item.kind, true);
                let open_fields = receiving(&raw_head, &codec, false);
                let finished_fields = receiving(&raw_head, &codec, true);
                variants.push(quote! {
                    #open {
                        #guard_link
                        #open_fields
                    } = #open_tag,
                    #finished {
                        #guard_link
                        #finished_fields
                    } = #finished_tag,
                });
                for (phase, owner) in [
                    (&open, quote!(#ns_core::body::Receiving)),
                    (&finished, quote!(#ns_core::body::Body)),
                ] {
                    release.push(quote! {
                        Self::#phase { head, body, .. } => {
                            let body = ::core::ptr::NonNull::from(body);
                            Some(unsafe {
                                ::core::ptr::drop_in_place(head);
                                #owner::release(input.project(body))
                            })
                        }
                    });
                }
            }
            if queued {
                admission_mut.push(quote! {
                    Self::#open { link, .. } | Self::#finished { link, .. } => Some(link),
                });
            }
        }
        match item.kind {
            spec::Kind::Sync => {
                let open = format_ident!("{variant}BufferedOpen");
                let finished = format_ident!("{variant}BufferedFinished");
                let ready = format_ident!("{variant}BufferedReady");
                let open_tag = proc_macro2::Literal::usize_unsuffixed(count);
                let finished_tag = proc_macro2::Literal::usize_unsuffixed(count + 1);
                let ready_tag = proc_macro2::Literal::usize_unsuffixed(count + 2);
                tags.push((open.clone(), open_tag.clone()));
                tags.push((finished.clone(), finished_tag.clone()));
                if h2 {
                    tags.push((ready.clone(), ready_tag.clone()));
                }
                count += if h2 { 3 } else { 2 };
                let open_fields = receiving(&head, &policy_codec, false);
                let finished_fields = receiving(&head, &policy_codec, true);
                let ready_fields = fields(&head, quote!(#ns_core::body::Body<'d, #policy_codec>));
                let ready_definition = h2.then(|| {
                    quote! {
                        #ready {
                            #ready_fields
                        } = #ready_tag,
                    }
                });
                variants.push(quote! {
                    #open {
                        #open_fields
                    } = #open_tag,
                    #finished {
                        #finished_fields
                    } = #finished_tag,
                    #ready_definition
                });
                for (phase, owner) in [
                    (&open, quote!(#ns_core::body::Receiving)),
                    (&finished, quote!(#ns_core::body::Body)),
                ] {
                    release.push(quote! {
                        Self::#phase { head, body } => {
                            let body = ::core::ptr::NonNull::from(body);
                            Some(unsafe {
                                ::core::ptr::drop_in_place(head);
                                #owner::release(input.project(body))
                            })
                        }
                    });
                }
                if h2 {
                    release.push(quote! {
                        Self::#ready { .. } => {
                            ::core::mem::drop(input);
                            None
                        }
                    });
                }
            }
            spec::Kind::Fiber => {
                let own = quote!(<#schema as #ns_core::route::Own>);
                let open = format_ident!("{variant}ReceivingOpen");
                let finished = format_ident!("{variant}ReceivingFinished");
                let open_tag = proc_macro2::Literal::usize_unsuffixed(count);
                let finished_tag = proc_macro2::Literal::usize_unsuffixed(count + 1);
                tags.push((open.clone(), open_tag.clone()));
                tags.push((finished.clone(), finished_tag.clone()));
                count += 2;
                build_count += 2;
                build_tags.push(quote!(#open = #open_tag, #finished = #finished_tag,));
                variants.push(quote! {
                    #open {
                        #task_link
                        id: #ns_http::request::Id<'d>,
                        fields: #own::Fields<'d>,
                        body: #ns_core::body::Receiving<
                            'd, #own::Codec<'d>, #ns_core::body::admit::Open
                        >,
                    } = #open_tag,
                    #finished {
                        #task_link
                        id: #ns_http::request::Id<'d>,
                        fields: #own::Fields<'d>,
                        body: #ns_core::body::Receiving<
                            'd, #own::Codec<'d>, #ns_core::body::admit::Finished
                        >,
                    } = #finished_tag,
                });
                if queued {
                    build_mut.push(quote! {
                        Self::#open { link, .. }
                        | Self::#finished { link, .. } => Some(link),
                    });
                }
                for phase in [&open, &finished] {
                    release.push(quote! {
                        Self::#phase { fields, body, .. } => {
                            let body = ::core::ptr::NonNull::from(body);
                            Some(unsafe {
                                ::core::ptr::drop_in_place(fields);
                                #ns_core::body::Receiving::release(input.project(body))
                            })
                        }
                    });
                }
            }
            spec::Kind::Duplex => {
                if !h2 {
                    continue;
                }
                let open = format_ident!("{variant}DuplexOpen");
                let finished = format_ident!("{variant}DuplexFinished");
                let open_tag = proc_macro2::Literal::usize_unsuffixed(count);
                let finished_tag = proc_macro2::Literal::usize_unsuffixed(count + 1);
                tags.push((open.clone(), open_tag.clone()));
                tags.push((finished.clone(), finished_tag.clone()));
                count += 2;
                let chain = quote!(#ns_core::o3::buffer::segments::Source<'d>);
                variants.push(quote! {
                    #open {
                        head: #head,
                        content_length: ::core::option::Option<usize>,
                        body: #chain,
                    } = #open_tag,
                    #finished {
                        head: #head,
                        content_length: ::core::option::Option<usize>,
                        body: #chain,
                    } = #finished_tag,
                });
                release.push(quote! {
                    Self::#open { .. } | Self::#finished { .. } => {
                        ::core::mem::drop(input);
                        None
                    }
                });
            }
            spec::Kind::Stream => {}
        }
    }

    if count == 0 {
        return (TokenStream::new(), quote!(::core::convert::Infallible));
    }
    let repr = if u8::try_from(count - 1).is_ok() {
        quote!(u8)
    } else if u16::try_from(count - 1).is_ok() {
        quote!(u16)
    } else if u32::try_from(count - 1).is_ok() {
        quote!(u32)
    } else {
        quote!(usize)
    };
    let ty = quote!(#ident<#(#lives,)* #(#args,)*>);
    let tags = tags.into_iter().map(|(name, value)| {
        let name = tag(&name);
        quote!(pub(super) const #name: #repr = #value;)
    });
    let not_admission = (admission_count != count).then(|| quote!(_ => None));
    let not_build = (build_count != count).then(|| quote!(_ => None));
    let membership = queued.then(|| quote! {
        unsafe impl<#(#lives,)* #(#params,)*> #native::server::task::Inputs for #ty
        where #bounds {
            fn admission_mut(&mut self) -> Option<&mut #native::server::task::AdmissionLink> {
                match self { #(#admission_mut)* #not_admission }
            }
            fn build_mut(&mut self) -> Option<&mut #native::server::task::BuildLink> {
                match self { #(#build_mut)* #not_build }
            }
            fn admission(
                input: #ns_core::o3::depot::raw::Proof<
                    &Self, #ns_core::o3::depot::index::Initialized<#native::server::task::Admission>,
                >,
            ) -> &#native::server::task::AdmissionLink {
                unsafe { #raw::link(input.into_inner()) }
            }
            fn build(
                input: #ns_core::o3::depot::raw::Proof<
                    &Self, #ns_core::o3::depot::index::Initialized<#native::server::task::Building>,
                >,
            ) -> &#native::server::task::BuildLink {
                unsafe { #raw::link(input.into_inner()) }
            }
        }
    });
    let prefix = queued.then(|| {
        quote! {
            #[repr(C)]
            struct Prefix<L> { tag: #repr, link: L }
            pub(super) unsafe fn link<I, L>(input: &I) -> &L {
                unsafe {
                    &*::core::ptr::addr_of!(
                        (*::core::ptr::from_ref(input).cast::<Prefix<L>>()).link
                    )
                }
            }
        }
    });
    let plane_tags = queued.then(|| {
        [("AdmissionTag", &admission_tags), ("BuildTag", &build_tags)]
            .into_iter()
            .map(|(name, variants)| {
                let name = format_ident!("{name}");
                let representation = (!variants.is_empty()).then(|| quote!(#[repr(#repr)]));
                quote! {
                    #representation
                    #[derive(::core::clone::Clone, ::core::marker::Copy)]
                    pub(super) enum #name { #(#variants)* }
                }
            })
            .collect::<TokenStream>()
    });
    let raw_task_link = queued.then(|| quote!(pub(super) link: #native::server::task::BuildLink,));
    let raw_guard_link =
        queued.then(|| quote!(pub(super) link: #native::server::task::AdmissionLink,));
    let raw_pair = if protocol == Protocol::H2Sync {
        quote!(pub(super) body: C, pub(super) head: H,)
    } else {
        quote!(pub(super) head: H, pub(super) body: C,)
    };
    let task_layout = (entries.iter().any(|item| item.kind == spec::Kind::Fiber)).then(|| {
        quote! {
            #[repr(C)]
            pub(super) struct Task<'d, F, C> {
                pub(super) tag: #repr,
                #raw_task_link
                pub(super) id: #ns_http::request::Id<'d>,
                pub(super) fields: F,
                pub(super) body: C,
            }
        }
    });
    let buffered_layout = (entries.iter().any(|item| item.kind == spec::Kind::Sync)).then(|| {
        quote! {
            #[repr(C)]
            pub(super) struct Buffered<H, C> {
                pub(super) tag: #repr,
                #raw_pair
            }
        }
    });
    let guarded_layout = (h2
        && entries
            .iter()
            .any(|item| item.kind != spec::Kind::Duplex && !item.entry.guards.is_empty()))
    .then(|| {
        quote! {
            #[repr(C)]
            pub(super) struct Guarded<H, C> {
                pub(super) tag: #repr,
                #raw_guard_link
                #raw_pair
            }
        }
    });
    let ready_layout =
        (h2 && entries.iter().any(|item| item.kind == spec::Kind::Sync)).then(|| {
            quote! {
                #[repr(C)]
                pub(super) struct BufferedReady<H, C> {
                    pub(super) tag: #repr,
                    #raw_pair
                }
            }
        });
    let duplex_layout =
        (h2 && entries.iter().any(|item| item.kind == spec::Kind::Duplex)).then(|| {
            quote! {
                #[repr(C)]
                pub(super) struct Duplex<H, C> {
                    pub(super) tag: #repr,
                    pub(super) head: H,
                    pub(super) content_length: Option<usize>,
                    pub(super) body: C,
                }
            }
        });
    let guarded_duplex_layout = (h2
        && entries
            .iter()
            .any(|item| item.kind == spec::Kind::Duplex && !item.entry.guards.is_empty()))
    .then(|| {
        quote! {
            #[repr(C)]
            pub(super) struct GuardedDuplex<H, C> {
                pub(super) tag: #repr,
                #raw_guard_link
                pub(super) head: H,
                pub(super) content_length: Option<usize>,
                pub(super) body: C,
            }
        }
    });
    (
        quote! {
            #[repr(#repr)]
            #vis enum #ident<#(#lives,)* #(#params,)*>
            where #bounds {
                #(#variants)*
            }
            mod #raw {
                #(#tags)*
                #prefix
                #plane_tags
                #task_layout
                #buffered_layout
                #guarded_layout
                #ready_layout
                #duplex_layout
                #guarded_duplex_layout
            }
            #membership
            impl<#(#lives,)* #(#params,)*> #ns_core::decode::incoming::Incoming for #ty
            where #bounds {
                fn release<
                    O: #ns_core::body::credit::Origin,
                >(
                    mut input: #ns_core::body::credit::Loan<
                        #ns_core::o3::mem::slot::Occupied<'_, Self>, O,
                    >,
                ) -> Option<#ns_core::body::credit::Release<O>> {
                    let mut pointer = input.as_mut_ptr();
                    match unsafe { pointer.as_mut() } {
                        #(#release)*
                    }
                }
            }
        },
        ty,
    )
}

pub(super) fn tag(variant: &syn::Ident) -> syn::Ident {
    format_ident!("{}_TAG", variant.to_string().to_uppercase())
}

pub(super) fn buffered_finish<M>(
    paths: &Paths,
    spec: &spec::Spec,
    protocol: Protocol,
    item: &serve::RouteSpec<'_, M>,
    evidence: &TokenStream,
) -> TokenStream {
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let raw = protocol.raw(spec);
    let schema = item
        .entry
        .schema(paths, spec.state.ty(), &names.lifetime("env"));
    let codec = quote!(<<#schema as #core::route::Schema>::Body as #core::body::Policy>::Codec<'d>);
    let head_type = quote!(<<#schema as #core::route::Schema>::Head
        as #core::request::raw::Projection<#schema>>::Data<#http::field::metadata::section::storage::Bytes>);
    let terminal = buffered_type(paths, &codec, true);
    let [input, pointer, layout, head, body, value, ledger] = names.locals([
        "__input",
        "__pointer",
        "__layout",
        "__head",
        "__body",
        "__value",
        "__ledger",
    ]);
    quote! {
        let #pointer = #input.as_mut_ptr();
        let #layout = #pointer.cast::<#raw::Buffered<#head_type,
            #terminal,
        >>().as_ptr();
        let (#head, #body) = unsafe {
            let #body = ::core::ptr::NonNull::from(&mut (*#layout).body);
            (::core::ptr::addr_of!((*#layout).head).read(), #body)
        };
        let #value = #core::body::Body::admit(
            unsafe { #input.project(#body) }, #ledger, #evidence,
        );
    }
}

pub(super) fn buffered_ready<M>(
    paths: &Paths,
    spec: &spec::Spec,
    protocol: Protocol,
    item: &serve::RouteSpec<'_, M>,
    destination: &TokenStream,
) -> TokenStream {
    let names = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let raw = protocol.raw(spec);
    let schema = item
        .entry
        .schema(paths, spec.state.ty(), &names.lifetime("env"));
    let codec = quote!(<<#schema as #core::route::Schema>::Body as #core::body::Policy>::Codec<'d>);
    let head_type = quote!(<<#schema as #core::route::Schema>::Head
        as #core::request::raw::Projection<#schema>>::Data<#http::field::metadata::section::storage::Bytes>);
    let tag = tag(&format_ident!("{}BufferedReady", item.prepared));
    let [layout, head, value] = names.locals(["__layout", "__head", "__value"]);
    let head = quote!(::core::ptr::addr_of_mut!((*#layout).head).write(#head););
    let value = quote!(::core::ptr::addr_of_mut!((*#layout).body).write(#value););
    let fields = if protocol == Protocol::H2Sync {
        quote!(#value #head)
    } else {
        quote!(#head #value)
    };
    quote! {
        let #layout = (#destination).cast::<#raw::BufferedReady<
            #head_type, #core::body::Body<'d, #codec>,
        >>().as_ptr();
        unsafe {
            #fields
            ::core::ptr::addr_of_mut!((*#layout).tag).write(#raw::#tag);
        }
    }
}

pub(super) fn initialize<M>(
    paths: &Paths,
    spec: &spec::Spec,
    protocol: Protocol,
    item: &serve::RouteSpec<'_, M>,
    guarded: bool,
    finished: bool,
    completed: &TokenStream,
    codec_failed: &TokenStream,
) -> TokenStream {
    let symbols = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let raw = protocol.raw(spec);
    let associated = quote!(Self::Incoming);
    let queued = protocol == Protocol::H2;
    let schema = item
        .entry
        .schema(paths, spec.state.ty(), &symbols.lifetime("env"));
    let [
        vacant,
        pointer,
        layout,
        body,
        head,
        id,
        link,
        error,
        track,
        input,
    ] = symbols.locals([
        "__vacant",
        "__pointer",
        "__layout",
        "__body",
        "__head",
        "__sark_id",
        "__link",
        "__error",
        "__track",
        "__input",
    ]);
    let own = quote!(<#schema as #core::route::Own>);
    let projection = quote!(
        <<#schema as #core::route::Schema>::Head as #core::request::raw::Projection<#schema>>
    );
    if item.kind == spec::Kind::Duplex {
        let family = if guarded { "Guarded" } else { "Duplex" };
        let phase = if finished { "Finished" } else { "Open" };
        let variant = format_ident!("{}{family}{phase}", item.prepared);
        let tag = tag(&variant);
        let body_type = quote!(#core::o3::buffer::segments::Source<'d>);
        let raw_type = if guarded {
            quote!(#raw::GuardedDuplex<#core::request::raw::Parsed<
                #core::request::Head<
                    #http::field::metadata::section::storage::Bytes,
                    <#schema as #core::route::Schema>::Frame,
                >,
                #schema,
            >, #body_type>)
        } else {
            quote!(#raw::Duplex<
                #projection::Data<#http::field::metadata::section::storage::Bytes>,
                #body_type,
            >)
        };
        let link = (queued && guarded)
            .then(|| quote!(::core::ptr::addr_of_mut!((*#layout).link).write(#link);));
        let len = symbols.local("__content_length");
        return quote! {
            let #layout = #vacant.as_mut_ptr().cast::<#raw_type>().as_ptr();
            unsafe {
                #link
                ::core::ptr::addr_of_mut!((*#layout).head).write(#head);
                ::core::ptr::addr_of_mut!((*#layout).content_length).write(#len);
                ::core::ptr::addr_of_mut!((*#layout).body).write(#core::o3::buffer::segments::Source::EMPTY);
                ::core::ptr::addr_of_mut!((*#layout).tag).write(#raw::#tag);
            }
            let #pointer = #vacant.as_mut_ptr().cast::<#associated>();
            let mut #input = unsafe { #vacant.project(#pointer) };
            #completed
        };
    }
    let task = !guarded && item.kind == spec::Kind::Fiber;
    let codec = codec(paths, &schema, item.kind, guarded);
    let phase = if finished {
        quote!(#core::body::admit::Finished)
    } else {
        quote!(#core::body::admit::Open)
    };
    let receiving = if task {
        quote!(#core::body::Receiving<'d, #codec, #phase>)
    } else {
        buffered_type(paths, &codec, finished)
    };
    let family = if guarded {
        "Guarded"
    } else if task {
        "Receiving"
    } else {
        "Buffered"
    };
    let phase_name = if finished { "Finished" } else { "Open" };
    let variant = format_ident!("{}{family}{phase_name}", item.prepared);
    let tag = tag(&variant);
    let head_type = if guarded {
        quote!(#core::request::raw::Parsed<
            #core::request::Head<
                #http::field::metadata::section::storage::Bytes,
                <#schema as #core::route::Schema>::Frame,
            >,
            #schema,
        >)
    } else {
        quote!(#projection::Data<#http::field::metadata::section::storage::Bytes>)
    };
    let raw_type = if guarded {
        quote!(#raw::Guarded<#head_type, #receiving>)
    } else if task {
        quote!(#raw::Task<'d, #own::Fields<'d>, #receiving>)
    } else {
        quote!(#raw::Buffered<#head_type, #receiving>)
    };
    let context = if task {
        quote!(<#codec as #core::body::Codec<'d>>::context(#id))
    } else {
        quote!(())
    };
    let init = if finished && !task {
        quote!(<#receiving>::empty(#body, #track))
    } else if finished {
        quote!(<#receiving>::empty(#body, #context, #track))
    } else {
        quote!(<#receiving>::start(#body, #context, ::core::default::Default::default(), #track))
    };
    let copy = if task {
        let fields = symbols.local("__fields");
        let linked =
            queued.then(|| quote!(::core::ptr::addr_of_mut!((*#layout).link).write(#link);));
        quote! {
            #linked
            ::core::ptr::addr_of_mut!((*#layout).id).write(#id);
            ::core::ptr::addr_of_mut!((*#layout).fields).write(#fields);
        }
    } else {
        let linked = (queued && guarded)
            .then(|| quote!(::core::ptr::addr_of_mut!((*#layout).link).write(#link);));
        quote!(#linked ::core::ptr::addr_of_mut!((*#layout).head).write(#head);)
    };
    let publish = quote! {
        ::core::mem::drop(#body.into_uninit());
        unsafe {
            #copy
            ::core::ptr::addr_of_mut!((*#layout).tag).write(#raw::#tag);
        }
        let #pointer = #vacant.as_mut_ptr().cast::<#associated>();
        let mut #input = unsafe { #vacant.project(#pointer) };
        #completed
    };
    let initialized = if finished && !task {
        quote! { let #body = #init; #publish }
    } else {
        quote! {
            match #init {
                ::core::result::Result::Ok(#body) => {
                    #publish
                }
                ::core::result::Result::Err(#error) => { #codec_failed }
            }
        }
    };
    quote! {
        let #layout = #vacant.as_mut_ptr().cast::<#raw_type>().as_ptr();
        let #body = unsafe {
            #core::o3::mem::slot::Vacant::new(
                &mut *::core::ptr::addr_of_mut!((*#layout).body).cast(),
            )
        };
        #initialized
    }
}

pub(super) fn close<M>(
    paths: &Paths,
    spec: &spec::Spec,
    protocol: Protocol,
    item: &serve::RouteSpec<'_, M>,
    guarded: bool,
    take: &TokenStream,
    completed: &TokenStream,
    failed: &TokenStream,
) -> TokenStream {
    let symbols = &spec.state_generics;
    let core = &paths.core;
    let http = &paths.http;
    let raw = protocol.raw(spec);
    let associated = quote!(Self::Incoming);
    let schema = item
        .entry
        .schema(paths, spec.state.ty(), &symbols.lifetime("env"));
    let [input, vacant, selected, pointer] =
        symbols.locals(["__input", "__vacant", "__selected", "__pointer"]);
    let [body, destination, rejected, error] =
        symbols.locals(["__body", "__destination", "__rejected", "__error"]);
    let family = if guarded {
        "Guarded"
    } else {
        match item.kind {
            spec::Kind::Fiber => "Receiving",
            spec::Kind::Sync => "Buffered",
            spec::Kind::Duplex => "Duplex",
            spec::Kind::Stream => return TokenStream::new(),
        }
    };
    let finished = format_ident!("{}{family}Finished", item.prepared);
    let finished_tag = tag(&finished);
    let restore = quote! {
        let #pointer = #vacant.as_mut_ptr().cast::<#associated>();
        let mut #input = unsafe { #vacant.project(#pointer) };
    };
    if item.kind == spec::Kind::Duplex {
        return quote! {
                #take
                let mut #vacant = #input.into_uninit();
                unsafe { ::core::ptr::write(#vacant.as_mut_ptr().as_ptr().cast(), #raw::#finished_tag) };
                #restore
                #completed
        };
    }
    let own = quote!(<#schema as #core::route::Own>);
    let codec = codec(paths, &schema, item.kind, guarded);
    let head = quote!(
        <<#schema as #core::route::Schema>::Head
            as #core::request::raw::Projection<#schema>>::Data<
                #http::field::metadata::section::storage::Bytes,
            >
    );
    let task = !guarded && item.kind == spec::Kind::Fiber;
    let layout = |finished: bool| {
        let receiving = if task {
            let phase = if finished {
                quote!(#core::body::admit::Finished)
            } else {
                quote!(#core::body::admit::Open)
            };
            quote!(#core::body::Receiving<'d, #codec, #phase>)
        } else {
            buffered_type(paths, &codec, finished)
        };
        if guarded {
            quote!(#raw::Guarded<#core::request::raw::Parsed<
                #core::request::Head<
                    #http::field::metadata::section::storage::Bytes,
                    <#schema as #core::route::Schema>::Frame,
                >,
                #schema,
            >, #receiving>)
        } else if item.kind == spec::Kind::Fiber {
            quote!(#raw::Task<'d, #own::Fields<'d>, #receiving>)
        } else {
            quote!(#raw::Buffered<#head, #receiving>)
        }
    };
    let old = layout(false);
    let new = layout(true);
    let close = if task {
        quote!(close_at)
    } else {
        quote!(into_body_at)
    };
    let closing_head = symbols.local("__closing_head");
    let read_head = (protocol == Protocol::H2Sync).then(|| {
        quote! {
            let #closing_head = unsafe {
                ::core::ptr::addr_of!((*#pointer.cast::<#old>().as_ptr()).head).read()
            };
        }
    });
    let moved_head = (protocol == Protocol::H2Sync).then(|| {
        quote! {
            unsafe {
                ::core::ptr::addr_of_mut!((*#pointer.cast::<#new>().as_ptr()).head)
                    .write(#closing_head);
            }
        }
    });
    let restore_head = (protocol == Protocol::H2Sync).then(|| {
        quote! {
            unsafe {
                ::core::ptr::addr_of_mut!((*#pointer.cast::<#old>().as_ptr()).head)
                    .write(#closing_head);
            }
        }
    });
    let failure = symbols.lifetime("__close_failed");
    let completed = if protocol == Protocol::H3 {
        quote!(return { #completed };)
    } else {
        completed.clone()
    };
    quote! {
            const {
                assert!(
                    ::core::mem::offset_of!(#old, body)
                        == ::core::mem::offset_of!(#new, body)
                );
            }
            #take
            let mut #vacant = #input.into_uninit();
            let #error = #failure: {
                {
                    let mut #selected = #vacant.reborrow();
                    let #pointer = #selected.as_mut_ptr();
                    #read_head
                    let #body = unsafe {
                        ::core::ptr::NonNull::from(&mut (*#pointer.cast::<#old>().as_ptr()).body)
                    };
                    let #destination = unsafe {
                        ::core::ptr::addr_of_mut!((*#pointer.cast::<#new>().as_ptr()).body).cast()
                    };
                    match unsafe {
                        #core::body::Receiving::<'d, #codec>::#close(
                            #selected.project(#body).into_slot(), #destination,
                        )
                    } {
                        ::core::result::Result::Ok(#body) => {
                            ::core::mem::drop(#body.into_uninit());
                            #moved_head
                        }
                        ::core::result::Result::Err(#rejected) => {
                            let (#body, #error) = #rejected.into_parts();
                            ::core::mem::drop(#body.into_uninit());
                            #restore_head
                            break #failure #error;
                        }
                    };
                }
                unsafe { ::core::ptr::write(#vacant.as_mut_ptr().as_ptr().cast(), #raw::#finished_tag) };
                #restore
                #completed
            };
            #restore
            #failed
    }
}
