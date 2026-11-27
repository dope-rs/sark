use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{serve, serve::duplex},
    runtime::paths::Paths,
};

use super::route;

impl serve::RouteSpec<'_, serve::Mode<'_>> {
    pub(super) fn empty_body(&self) -> bool {
        use crate::app::route::Method;
        matches!(self.entry.method, Method::Get | Method::Head)
    }

    pub(super) fn streams_response(&self) -> bool {
        self.entry.method != crate::app::route::Method::Head
            && match &self.mode {
                serve::Mode::Fiber { fiber, .. } => fiber.stream,
                mode => matches!(mode, serve::Mode::Stream { .. }),
            }
    }
}

pub(in crate::app::serve) struct H1Plan<'source, 'spec> {
    pub(in crate::app::serve) cleartext: Option<&'source TokenStream>,
    pub(in crate::app::serve) duplex: &'source duplex::Plan<'spec>,
    entries: &'source [serve::RouteSpec<'spec, serve::Mode<'spec>>],
    pub(in crate::app::serve) upgrade: bool,
    pub(super) streaming: bool,
    pub(in crate::app::serve) stamp: TokenStream,
    pub(in crate::app::serve) egress_bound: TokenStream,
    pub(super) operations: Vec<usize>,
    pub(in crate::app::serve) state: State,
}

pub(in crate::app::serve) struct State {
    pub(super) name: syn::Ident,
    pub(super) root: syn::Ident,
    pub(super) header: TokenStream,
    pub(super) tag: syn::Ident,
    pub(super) active: TokenStream,
    pub(in crate::app::serve) definition: TokenStream,
    pub(in crate::app::serve) ty: TokenStream,
    pub(super) root_ty: TokenStream,
    pub(in crate::app::serve) bounds: TokenStream,
}

impl State {
    fn new(
        paths: &Paths,
        plan: &serve::ProtocolPlan<'_>,
        operations: &[usize],
        cleartext: bool,
    ) -> Self {
        let spec = plan.spec;
        let core = &paths.core;
        let http = &paths.http;
        let h1 = &paths.h1;
        let fiber = &paths.fiber;
        let symbols = &spec.state_generics;
        let state = spec.state.ty();
        let environment = symbols.lifetime("env");
        let id = symbols.ident("__ID");
        let name = format_ident!("__{}H1State", spec.name);
        let root = format_ident!("__{}H1Request", spec.name);
        let header = quote!(#h1::wire::head::Header);
        let tag = format_ident!("__{}H1Tag", spec.name);
        let active = quote!(#h1::session::Active);
        let selected: Vec<_> = plan
            .entries
            .iter()
            .enumerate()
            .filter(|(index, _)| operations[*index] == *index)
            .collect();
        let bodies: Vec<_> = selected
            .iter()
            .copied()
            .filter(|(_, item)| !item.entry.upgrade && !item.empty_body())
            .collect();
        let mut input_variants = Vec::new();
        let mut work_variants = Vec::new();
        let has_bodies = !bodies.is_empty();
        let has_receivers = bodies
            .iter()
            .any(|(_, item)| matches!(item.mode, serve::Mode::Fiber { .. }));
        let mut bounds = Vec::new();
        let mut parameters = Vec::new();
        let mut arguments = Vec::new();
        if has_bodies {
            parameters.push(quote!(__Exchange));
            arguments.push(quote!(#core::life::exchange::Id<
                #fiber::dope::manifold::network::listener::conn::Id<'d, #id>, u64
            >));
        }
        if has_receivers {
            parameters.push(quote!(__RequestId));
            arguments.push(quote!(#http::request::Id<'d>));
        }
        let line = route::line_owner(paths);
        let cold = route::cold_type(paths, &header);
        let mut body_tags = Vec::new();
        let mut variants = vec![
            quote!(Empty = 0,),
            quote!(Line { source: #line },),
            quote!(Unrouted { header: #cold },),
        ];
        if cleartext {
            variants.push(quote!(Prefix { prefix: #http::preface::Prefix },));
        }
        for (index, item) in selected {
            let variant = Self::head(index);
            let parameter = format_ident!("__Header{index:04}");
            let request = item.entry.schema(paths, state, &environment);
            let line = route::line_type(paths, &request, item.entry);
            let projection = route::projection(paths, &request, item.entry.upgrade);
            let storage = route::storage(paths, &request, &line, &projection);
            let admission = if item.entry.upgrade {
                quote!(#h1::wire::head::Upgrade)
            } else {
                quote!(())
            };
            if item.entry.upgrade {
                bounds.push(quote! {
                    <#request as #core::route::Schema>::Head:
                        #core::request::raw::Read<#request>,
                });
            } else {
                bounds.push(quote! {
                    #projection: #h1::wire::head::Storage<#request, #line>,
                    #http::h1::head::Error<
                        <#request as #http::request::Fields>::Error,
                        <#admission as #http::h1::head::Admission>::Error
                    >: ::core::convert::From<#storage::CaptureError>,
                });
            }
            parameters.push(quote!(#parameter));
            arguments.push(route::ty(paths, &header, &request, &storage, &admission));
            variants.push(quote!(#variant { header: #parameter },));
        }
        for (index, item) in bodies {
            let request = item.entry.schema(paths, state, &environment);
            let fields = format_ident!("__Fields{index:04}");
            let open = format_ident!("__Open{index:04}");
            let fixed_open = format_ident!("__FixedOpen{index:04}");
            let finished = format_ident!("__Finished{index:04}");
            let ingress = format_ident!("__Ingress{index:04}");
            let (fields_type, codec, account, request_id) = match &item.mode {
                serve::Mode::Fiber { fiber, .. } => {
                    if matches!(fiber.body, crate::app::inputs::Body::Segmented) {
                        bounds.push(quote!(
                            #request: #core::route::Own<Codec<'d> = #core::body::Segmented>,
                        ));
                    }
                    let account = if matches!(fiber.body, crate::app::inputs::Body::Discarded) {
                        bounds.push(quote!(#request: #core::route::Own<Codec<'d> = ()>,));
                        quote!(())
                    } else {
                        quote!(#core::body::credit::raw::Account)
                    };
                    (
                        quote!(<#request as #core::route::Own>::Fields<'d>),
                        quote!(<#request as #core::route::Own>::Codec<'d>),
                        account,
                        quote!(__RequestId),
                    )
                }
                _ => (
                    quote!(<<#request as #core::route::Schema>::Head
                            as #core::request::raw::Projection<#request>>::Data<
                                #http::o3::buffer::storage::Shared>),
                    quote!(<<#request as #core::route::Schema>::Body
                            as #core::body::Policy>::Codec<'d>),
                    quote!(()),
                    quote!(()),
                ),
            };
            parameters.push(quote!(#fields));
            arguments.push(fields_type);
            parameters.push(quote!(#open));
            let amount = if matches!(item.mode, serve::Mode::Fiber { .. }) {
                quote!(<#codec as #core::body::Codec<'d>>::Credit)
            } else {
                quote!(<#codec as #core::body::Codec<'d>>::Parts)
            };
            arguments.push(quote!(#core::body::Receiving<'d, #codec,
                #core::body::admit::Open, #amount>));
            parameters.push(quote!(#fixed_open));
            arguments.push(quote!(#core::body::Receiving<'d, #codec,
                #core::body::admit::Open, #amount, ::core::num::NonZero<usize>>));
            parameters.push(quote!(#ingress));
            arguments.push(quote!(#core::body::ingress::Ingress<'d,
                <#codec as #core::body::Codec<'d>>::Buffer>));
            let waits = Self::waits(item);
            if waits.iter().any(|(_, finished, _)| *finished) {
                parameters.push(quote!(#finished));
                arguments.push(quote!(#core::body::Receiving<'d, #codec,
                    #core::body::admit::Finished, #amount>));
            }
            for &(phase, closed, fixed) in waits {
                let variant = format_ident!("{phase}{index:04}");
                let body_tag = format_ident!("{tag}{phase}{index:04}");
                let discriminant = syn::LitInt::new(&variants.len().to_string(), tag.span());
                body_tags.push(quote!(const #body_tag: #tag = #discriminant;));
                let body = if closed {
                    &finished
                } else if fixed {
                    &fixed_open
                } else {
                    &open
                };
                let frame = if fixed {
                    quote!(#h1::wire::body::fixed::Fixed)
                } else {
                    quote!(())
                };
                let ingress = (!closed).then(|| quote!(ingress: #ingress,));
                if !closed {
                    input_variants.push(variant.clone());
                }
                if phase != "InputFixed" && phase != "InputChunked" {
                    work_variants.push(variant.clone());
                }
                variants.push(quote! {
                    #variant {
                        fields: #fields,
                        response: #h1::wire::response::Context,
                        exchange: __Exchange,
                        id: #request_id,
                        account: #account,
                        body: #body,
                        #ingress
                        frame: #frame,
                    } = #body_tag,
                });
            }
        }
        let input_test = if input_variants.is_empty() {
            quote!(false)
        } else {
            quote!(matches!(self.state, #(#name::#input_variants { .. })|*))
        };
        let work_test = if work_variants.is_empty() {
            quote!(false)
        } else {
            quote!(matches!(self.state, #(#name::#work_variants { .. })|*))
        };
        let maximum = variants.len() - 1;
        let repr = if u8::try_from(maximum).is_ok() {
            quote!(u8)
        } else if u16::try_from(maximum).is_ok() {
            quote!(u16)
        } else if u32::try_from(maximum).is_ok() {
            quote!(u32)
        } else {
            quote!(usize)
        };
        let parameters = (!parameters.is_empty()).then(|| quote!(<#(#parameters),*>));
        let arguments = (!arguments.is_empty()).then(|| quote!(<#(#arguments),*>));
        let definition = quote! {
            type #tag = #repr;
            #(#body_tags)*
            #[repr(#repr)]
            pub enum #name #parameters {
                #(#variants)*
            }
            pub struct #root #parameters {
                ranges: #core::body::ingress::Ranges,
                state: #name #parameters,
            }
            impl #parameters #h1::session::Request for #root #parameters {
                fn has_input(&self) -> bool { #input_test }
                fn has_work(&self) -> bool { #work_test }
            }
        };
        let ty = quote!(#name #arguments);
        let root_ty = quote!(#root #arguments);
        let bounds = quote!(#(#bounds)*);
        Self {
            name,
            root,
            header,
            tag,
            active,
            definition,
            ty,
            root_ty,
            bounds,
        }
    }

    pub(super) fn value(
        &self,
        paths: &Paths,
        names: &crate::types::Generics,
        ty: &TokenStream,
        field: &syn::Ident,
    ) -> TokenStream {
        let [request, request_tag, selected] = names.locals(["request", "request_tag", "selected"]);
        let h1 = &paths.h1;
        let tag = &self.tag;
        quote! {
            let #selected = ::core::ptr::from_mut(&mut *#request)
                .cast::<#h1::session::raw::Value<#tag, #ty>>();
            let #h1::session::raw::Value { tag: #request_tag, value: #field } =
                unsafe { &mut *#selected };
        }
    }

    pub(super) fn take(names: &crate::types::Generics, field: &syn::Ident) -> TokenStream {
        let request_tag = names.local("request_tag");
        quote! {
            *#request_tag = 0;
            let #field = unsafe { ::core::ptr::read(#field) };
        }
    }

    pub(super) fn drop(names: &crate::types::Generics, field: &syn::Ident) -> TokenStream {
        let request_tag = names.local("request_tag");
        quote! {
            *#request_tag = 0;
            unsafe { ::core::ptr::drop_in_place(#field) };
        }
    }

    pub(super) fn head(index: usize) -> syn::Ident {
        format_ident!("Head{index:04}")
    }

    pub(super) fn waits(
        item: &serve::RouteSpec<'_, serve::Mode<'_>>,
    ) -> &'static [(&'static str, bool, bool)] {
        const WAITS: [(&str, bool, bool); 5] = [
            ("InputFixed", false, true),
            ("InputChunked", false, false),
            ("Finish", true, false),
            ("WorkFixed", false, true),
            ("WorkChunked", false, false),
        ];
        let count = match &item.mode {
            serve::Mode::Fiber { fiber, .. } => match fiber.body {
                crate::app::inputs::Body::Json => 5,
                crate::app::inputs::Body::Contiguous => 3,
                _ => 2,
            },
            _ => 2,
        };
        &WAITS[..count]
    }
}

impl<'source, 'spec> H1Plan<'source, 'spec> {
    pub(in crate::app::serve) fn new(
        paths: &Paths,
        plan: &'source serve::ProtocolPlan<'spec>,
        cleartext: Option<&'source TokenStream>,
    ) -> Self {
        let mut upgrade = false;
        let mut sync = std::collections::BTreeMap::new();
        let mut operations = Vec::with_capacity(plan.entries.len());
        for (index, route) in plan.entries.iter().enumerate() {
            let entry = route.entry;
            upgrade |= entry.upgrade;
            let operation = if matches!(route.mode, serve::Mode::Sync)
                && entry.guards.is_empty()
                && entry.route.qself.is_none()
                && let Some(handler) = entry.route.path.get_ident()
            {
                *sync.entry((entry.method, handler)).or_insert(index)
            } else {
                index
            };
            operations.push(operation);
        }
        let duplex = plan.duplex.state();
        let clock = plan.spec.state_generics.lifetime("clock");
        let h1 = &paths.h1;
        let stamp = duplex.stamp(
            quote!(&#clock #h1::server::date::Clock),
            duplex.retention(paths),
            upgrade.then(|| quote!(::std::vec::Vec<::core::primitive::u8>)),
        );
        let egress_bound = if cleartext.is_some() || matches!(duplex, duplex::State::Enabled) {
            let http = &paths.http;
            quote!(#http::o3::buffer::resident::bound::Unbounded)
        } else {
            let driver = syn::Lifetime::new("'d", proc_macro2::Span::call_site());
            serve::handle::decode::egress(
                paths,
                plan.spec,
                &plan.entries,
                &plan.spec.state_generics.lifetime("env"),
                &driver,
            )
        };
        let streaming = plan.entries.iter().any(serve::RouteSpec::streams_response);
        let state = State::new(paths, plan, &operations, cleartext.is_some());
        Self {
            cleartext,
            upgrade,
            streaming,
            stamp,
            egress_bound,
            duplex: &plan.duplex,
            entries: &plan.entries,
            operations,
            state,
        }
    }

    pub(in crate::app::serve) fn frame(&self, paths: &Paths) -> TokenStream {
        if self.streaming {
            let h1 = &paths.h1;
            quote!(#h1::server::payload::Frame<'d>)
        } else {
            quote!(::core::convert::Infallible)
        }
    }

    pub(in crate::app::serve) fn output(&self, paths: &Paths) -> TokenStream {
        let core = &paths.core;
        let frame = self.frame(paths);
        quote!(#core::manifold::Content<'d, #frame>)
    }

    pub(super) fn connection(&self, paths: &Paths, request: TokenStream) -> TokenStream {
        let h1 = &paths.h1;
        let root = &self.state.root;
        let active = if self.streaming {
            let active = &self.state.active;
            quote!(#active::Idle)
        } else {
            quote!(::core::default::Default::default())
        };
        quote! {
            #h1::session::Conn {
                recv: ::core::default::Default::default(),
                chunked: ::core::default::Default::default(),
                request: #root {
                    ranges: ::core::default::Default::default(),
                    state: #request,
                },
                discard_remaining: 0,
                active: #active,
                session: ::core::default::Default::default(),
                deferred_action: ::core::option::Option::None,
                deferred: #h1::wire::head::Connection::KeepAlive,
                transitions: ::core::default::Default::default(),
            }
        }
    }

    pub(super) fn active_present(&self, value: TokenStream) -> TokenStream {
        if self.streaming {
            let active = &self.state.active;
            quote!(!matches!(#value, #active::Idle))
        } else {
            quote!((#value).is_some())
        }
    }

    pub(super) fn heads(
        &self,
    ) -> impl Iterator<Item = (usize, &serve::RouteSpec<'spec, serve::Mode<'spec>>)> {
        self.entries
            .iter()
            .enumerate()
            .filter(|(index, _)| self.operations[*index] == *index)
    }
}
