use std::collections;

use crate::runtime::paths::Paths;

mod machine;
mod mount;
mod radix;

use crate::app::{files, route, spec};

/// Canonical route language and generated matcher plan.
pub(in crate::app) struct Plan {
    routes: Vec<Route>,
    machine: machine::Machine,
    pub(in crate::app) mounts: Vec<files::Mount>,
}

pub(super) struct Route {
    ordinal: usize,
    pub(super) method: route::Method,
    protocol: Option<Vec<u8>>,
    path: syn::LitStr,
    pub(super) target: Target,
    params: Vec<Param>,
}

struct Param {
    name: Vec<u8>,
    depth: usize,
}

pub(super) enum Target {
    Path(Vec<route::Seg>),
    Mount(Vec<route::Seg>),
    Asterisk,
}

enum Relation {
    Compatible,
    Same,
    Ambiguous,
}

impl Target {
    pub(super) fn path(&self) -> Option<&[route::Seg]> {
        match self {
            Self::Path(segments) | Self::Mount(segments) => Some(segments),
            Self::Asterisk => None,
        }
    }

    fn relation(&self, other: &Self) -> Relation {
        use route::Seg::{Literal, Param};
        let (left, right) = match (self, other) {
            (Self::Asterisk, Self::Asterisk) => return Relation::Same,
            (Self::Mount(a), Self::Mount(b)) if a == b => return Relation::Same,
            (Self::Path(left), Self::Path(right)) if left.len() == right.len() => (left, right),
            _ => return Relation::Compatible,
        };
        let mut narrower = false;
        let mut wider = false;
        for segments in left.iter().zip(right) {
            match segments {
                (Literal(a), Literal(b)) if a != b => return Relation::Compatible,
                (Literal(_), Param) => narrower = true,
                (Param, Literal(_)) => wider = true,
                _ => {}
            }
        }
        match (narrower, wider) {
            (false, false) => Relation::Same,
            (true, true) => Relation::Ambiguous,
            _ => Relation::Compatible,
        }
    }
}

impl Plan {
    pub(in crate::app) fn new(
        entries: &[spec::Entry],
        mounts: Vec<files::Mount>,
    ) -> syn::Result<Self> {
        let primary = entries
            .iter()
            .enumerate()
            .map(|(i, entry)| (i, entry, &entry.paths.0));
        let aliases = entries
            .iter()
            .enumerate()
            .flat_map(|(i, entry)| entry.paths.1.iter().map(move |path| (i, entry, path)));
        let routes = primary
            .chain(aliases)
            .map(|(ordinal, entry, path)| {
                let raw = path.value();
                let (target, params) = if raw == "*" {
                    if !matches!(
                        entry.method,
                        route::Method::Options | route::Method::Connect
                    ) {
                        return Err(syn::Error::new_spanned(
                            path,
                            "only OPTIONS or classic CONNECT may use the asterisk request target",
                        ));
                    }
                    (Target::Asterisk, Vec::new())
                } else {
                    let Some(rest) = raw.strip_prefix('/') else {
                        return Err(syn::Error::new_spanned(
                            path,
                            "an HTTP route path must start with `/`",
                        ));
                    };
                    if raw.as_bytes().contains(&b'?') || raw.as_bytes().contains(&b'#') {
                        return Err(syn::Error::new_spanned(
                            path,
                            "a route pattern cannot contain a query or fragment",
                        ));
                    }
                    if mounts.iter().any(|mount| mount.routes.contains(&ordinal)) {
                        mount::parse(path, rest)?
                    } else {
                        let (segments, params) = route::Seg::parse(path, rest)?;
                        let params = params
                            .into_iter()
                            .map(|(name, depth)| Param { name, depth })
                            .collect();
                        (Target::Path(segments), params)
                    }
                };
                Ok(Route {
                    ordinal,
                    method: entry.method,
                    protocol: entry
                        .protocol
                        .as_ref()
                        .map(|protocol| protocol.value().into_bytes()),
                    path: path.clone(),
                    target,
                    params,
                })
            })
            .collect::<syn::Result<Vec<_>>>()?;
        let mut plan = Self {
            routes,
            machine: machine::Machine::default(),
            mounts,
        };
        plan.validate()?;
        plan.machine = machine::Machine::build(&plan);
        Ok(plan)
    }

    pub(in crate::app) fn has_params(&self, index: usize) -> bool {
        !self.route(index).params.is_empty()
    }

    pub(in crate::app) fn is_mount(&self, index: usize) -> bool {
        matches!(self.route(index).target, Target::Mount(_))
    }

    pub(in crate::app) fn capture_type(
        &self,
        paths: &Paths,
        index: usize,
    ) -> proc_macro2::TokenStream {
        let ns_core = &paths.core;
        let fields = self
            .route(index)
            .params
            .iter()
            .map(|_param| quote::quote!(#ns_core::route::raw::PathCapture));
        quote::quote!((#(#fields,)*))
    }

    pub(in crate::app) fn check_schema(
        &self,
        paths: &Paths,
        spec: &spec::Spec,
    ) -> proc_macro2::TokenStream {
        use quote::quote;
        let ns_core = &paths.core;
        let state = spec.state.ty();
        let env = spec.state_generics.lifetime("env");
        let checks = self.routes.iter().map(|route| {
            let entry = &spec.route_specs[route.ordinal];
            let schema = entry.schema(paths, state, &env);
            let names = route
                .params
                .iter()
                .map(|param| syn::LitByteStr::new(&param.name, route.path.span()));
            quote! {
                const {
                    ::core::assert!(#ns_core::route::raw::PathCapture::is_schema(
                        &[ #( #names, )* ],
                        <<#schema as #ns_core::route::Schema>::RawParams
                            as #ns_core::route::RawParams>::PATH_NAMES,
                    ), "path schema");
                };
            }
        });
        quote!( #( #checks )* )
    }

    /// Emits the allocation-free matcher for the validated route language.
    pub(in crate::app) fn compile(
        &self,
        paths: &Paths,
        generics: &crate::types::Generics,
        choice: &syn::Ident,
        variants: &[&syn::Ident],
    ) -> proc_macro2::TokenStream {
        use quote::quote;
        let ns_core = &paths.core;
        let [v_method, v_target] = generics.locals(["__method", "__target"]);
        let [v_proto] = generics.locals(["__route_protocol"]);
        let [v_caps, v_pend] = generics.locals(["__route_captures", "__path_end"]);
        let [v_start] = generics.locals(["__segment_start"]);
        let [v_nstate, v_rtail] = generics.locals(["__next_state", "__route_tail"]);
        let [v_rstate, v_tail] = generics.locals(["__route_state", "__tail"]);
        let [v_byte] = generics.locals(["__byte"]);
        let matched = |index: usize, captures| {
            Self::matched(
                choice,
                variants[self.route(index).ordinal],
                &v_pend,
                captures,
            )
        };

        let machine = &self.machine;
        let depths = self
            .routes
            .iter()
            .filter(|route| !matches!(route.target, Target::Mount(_)))
            .flat_map(|route| route.params.iter().map(|param| param.depth))
            .collect::<collections::BTreeSet<_>>();
        let slots = depths
            .iter()
            .copied()
            .enumerate()
            .map(|(slot, depth)| (depth, slot))
            .collect::<collections::BTreeMap<_, _>>();
        let count = slots.len();
        let init = if slots.is_empty() {
            proc_macro2::TokenStream::new()
        } else {
            quote! {
                let mut #v_caps = [
                    ::core::mem::MaybeUninit::<
                        #ns_core::route::raw::PathCapture
                    >::uninit();
                    #count
                ];
            }
        };
        let starts = machine.starts.iter().map(|(method, state)| {
            let method = method.key_token(paths);
            quote!(#method => ::core::option::Option::Some(#state))
        });
        let asterisk = (!machine.asterisk.is_empty()).then(|| {
            let methods = machine.asterisk.iter().map(|(method, routes)| {
                let method = method.key_token(paths);
                let bodies = routes.iter().map(|&index| {
                    let protocol = self.guard(index, &v_proto);
                    let body = matched(index, quote!(()));
                    quote! {
                        if #protocol {
                            let #v_pend = 1usize;
                            #body
                        }
                    }
                });
                quote!(#method => { #( #bodies )* })
            });
            quote! {
                if #v_target == b"*" {
                    match #v_method {
                        #( #methods, )*
                        _ => {}
                    }
                    break '__sark_route_match;
                }
            }
        });
        let steps = machine.states.iter().enumerate().map(|(id, state)| {
            let scan = radix::emit_scan(&state.literals, state.fallback, paths, generics);
            let capture = if state.fallback.is_some() {
                let slot = slots[&state.depth];
                quote! {
                    #v_caps[#slot].write(unsafe {
                        #ns_core::route::raw::PathCapture::new(
                            #v_start,
                            #v_target.len() - #v_rtail.len(),
                        )
                    });
                }
            } else {
                proc_macro2::TokenStream::new()
            };
            quote! {
                #id => {
                    let #v_nstate = { #scan };
                    #capture
                    #v_nstate
                }
            }
        });
        let accepts = machine
            .states
            .iter()
            .enumerate()
            .filter_map(|(id, state)| {
                if state.accept.is_empty() {
                    return None;
                }
                let bodies = state.accept.iter().map(|&index| {
                    let protocol = self.guard(index, &v_proto);
                    let captures = self.captures(index, &slots, &v_caps);
                    let body = matched(index, captures);
                    quote! {
                        if #protocol {
                            #body
                        }
                    }
                });
                Some(quote!(#id => { #( #bodies )* }))
            })
            .collect::<Vec<_>>();

        let mounts = mount::emit(self, paths, generics, choice, variants);
        let paths = if machine.states.is_empty() {
            proc_macro2::TokenStream::new()
        } else {
            quote! {
                let ::core::option::Option::Some((&b'/', mut #v_rtail)) =
                    #v_target.split_first()
                else {
                    break '__sark_route_match;
                };
                let ::core::option::Option::Some(mut #v_rstate) = (match #v_method {
                    #( #starts, )*
                    _ => ::core::option::Option::None,
                }) else {
                    break '__sark_route_match;
                };
                #init
                let mut #v_pend = 1usize;

                '__sark_exact: {
                if ::core::matches!(
                    #v_rtail.first(),
                    ::core::option::Option::Some(#v_byte) if *#v_byte != b'?'
                ) {
                    loop {
                        let #v_start = #v_target.len() - #v_rtail.len();
                        let #v_nstate = match #v_rstate {
                            #( #steps, )*
                            _ => ::core::option::Option::None,
                        };
                        let ::core::option::Option::Some(#v_nstate) = #v_nstate else {
                            break '__sark_exact;
                        };
                        #v_rstate = #v_nstate;
                        let ::core::option::Option::Some((&b'/', #v_tail)) =
                            #v_rtail.split_first()
                        else {
                            #v_pend = #v_target.len() - #v_rtail.len();
                            break;
                        };
                        #v_rtail = #v_tail;
                    }
                }
                match #v_rstate {
                    #( #accepts, )*
                    _ => {}
                }
                }
                #mounts
            }
        };

        quote! {
            '__sark_route_match: {
                #asterisk
                #paths
            }
        }
    }

    pub(super) fn route(&self, index: usize) -> &Route {
        &self.routes[index]
    }

    fn matched(
        choice: &syn::Ident,
        variant: &syn::Ident,
        end: &syn::Ident,
        captures: proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        quote::quote! {
            return ::core::option::Option::Some(#choice::#variant {
                path_end: #end,
                captures: #captures,
            });
        }
    }

    fn guard(&self, index: usize, protocol: &syn::Ident) -> proc_macro2::TokenStream {
        use quote::quote;

        match &self.route(index).protocol {
            Some(value) => {
                let literal = syn::LitByteStr::new(value, self.route(index).path.span());
                quote!(#protocol == ::core::option::Option::Some(#literal))
            }
            None => quote!(#protocol.is_none()),
        }
    }

    fn captures(
        &self,
        index: usize,
        slots: &collections::BTreeMap<usize, usize>,
        captures: &syn::Ident,
    ) -> proc_macro2::TokenStream {
        use quote::quote;

        let captures = self.route(index).params.iter().map(|param| {
            let slot = slots[&param.depth];
            quote!(unsafe { #captures[#slot].assume_init() })
        });
        quote!(( #( #captures, )* ))
    }

    fn validate(&self) -> syn::Result<()> {
        for left in 0..self.routes.len() {
            for right in left + 1..self.routes.len() {
                let a = self.route(left);
                let b = self.route(right);
                if a.method != b.method || a.protocol != b.protocol {
                    continue;
                }
                match a.target.relation(&b.target) {
                    Relation::Same => {
                        return Err(syn::Error::new_spanned(
                            &b.path,
                            format!(
                                "duplicate route language: `{}` matches the same targets as `{}`",
                                b.path.value(),
                                a.path.value(),
                            ),
                        ));
                    }
                    Relation::Ambiguous => {
                        return Err(syn::Error::new_spanned(
                            &b.path,
                            format!(
                                "ambiguous route language overlaps `{}`; make one pattern strictly more specific or make them disjoint",
                                a.path.value(),
                            ),
                        ));
                    }
                    Relation::Compatible => {}
                }
            }
        }
        Ok(())
    }
}
