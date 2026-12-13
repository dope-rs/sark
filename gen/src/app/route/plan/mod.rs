use crate::runtime::paths::Paths;

mod machine;
mod mount;
mod radix;
pub(in crate::app) mod tree;

use crate::app::{
    files,
    route::{self, Param},
    spec,
};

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

impl Route {
    fn matched(
        &self,
        choice: &syn::Ident,
        variants: &[&syn::Ident],
        end: impl quote::ToTokens,
        captures: proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        let variant = variants[self.ordinal];
        quote::quote! {
            return ::core::option::Option::Some(#choice::#variant {
                path_end: #end,
                captures: #captures,
            });
        }
    }

    fn guarded(
        &self,
        [choice, protocol]: [&syn::Ident; 2],
        variants: &[&syn::Ident],
        end: impl quote::ToTokens,
        captures: proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        use quote::quote;
        let guard = match &self.protocol {
            Some(value) => {
                let literal = syn::LitByteStr::new(value, self.path.span());
                quote!(#protocol == ::core::option::Option::Some(#literal))
            }
            None => quote!(#protocol.is_none()),
        };
        let body = self.matched(choice, variants, end, captures);
        quote!(if #guard { #body })
    }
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
        plan.validate(entries.len())?;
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
        schema: &impl quote::ToTokens,
    ) -> proc_macro2::TokenStream {
        let ns_core = &paths.core;
        let count = self.route(index).params.len();
        if count == 0 {
            quote::quote!(())
        } else {
            quote::quote!(#ns_core::route::Captures<#schema, #count>)
        }
    }

    pub(in crate::app) fn param_names(&self, index: usize) -> impl ExactSizeIterator<Item = &str> {
        self.route(index)
            .params
            .iter()
            .map(|param| param.name.as_str())
    }

    /// Emits the allocation-free matcher for the validated route language.
    pub(in crate::app) fn compile(
        &self,
        paths: &Paths,
        generics: &crate::types::Generics,
        [v_method, v_target, v_proto, only]: &[syn::Ident; 4],
        choice: &syn::Ident,
        variants: &[&syn::Ident],
    ) -> proc_macro2::TokenStream {
        use quote::quote;
        let ns_core = &paths.core;
        let [v_pend, v_nstate, v_rstate, v_byte, scan @ ..] = generics.idents([
            "__path_end",
            "__next_state",
            "__route_state",
            "__byte",
            "__route_tail",
            "__tail",
            "__prefix",
        ]);
        let [v_rtail, v_tail, _] = &scan;
        let guard = [choice, v_proto];

        let machine = &self.machine;
        let starts = machine.starts.iter().map(|(method, state)| {
            let method = method.key_token(paths);
            quote!(#method => ::core::option::Option::Some(#state))
        });
        let asterisk = (!machine.asterisk.is_empty()).then(|| {
            let methods = machine.asterisk.iter().map(|(method, routes)| {
                let method = method.key_token(paths);
                let bodies = routes.iter().map(|&index| {
                    self.route(index)
                        .guarded(guard, variants, 1usize, quote!(()))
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
        let mut walk = proc_macro2::TokenStream::new();
        let mut first = 0usize;
        let mut spans = Vec::<[syn::Ident; 2]>::new();
        for group in machine.states.chunk_by(|a, b| a.depth == b.depth) {
            let states = (first..).zip(group);
            let start = first == 0;
            first += group.len();
            let last = first == machine.states.len();
            if !start {
                let mut arms = states
                    .clone()
                    .filter_map(|(id, state)| {
                        if state.accept.is_empty() {
                            return None;
                        }
                        let bodies = state.accept.iter().map(|&index| {
                            let route = self.route(index);
                            let caps = route.params.iter().map(|param| {
                                let [lo, hi] = &spans[param.depth];
                                quote!(#ns_core::route::PathCapture::new(#v_target, #lo..#hi)?)
                            });
                            route.guarded(guard, variants, &v_pend, quote!([#(#caps,)*].into()))
                        });
                        Some(quote!(#id => { #( #bodies )* }))
                    })
                    .peekable();
                let accept = arms.peek().is_some().then(|| {
                    quote! {
                        let #v_pend = #v_target.len() - #v_rtail.len();
                        match #v_rstate { #( #arms, )* _ => {} }
                    }
                });
                if last {
                    if let Some(accept) = accept {
                        walk.extend(quote! {
                            if !#v_rtail.starts_with(b"/") { #accept }
                        });
                    }
                    break;
                }
                walk.extend(quote! {
                    let ::core::option::Option::Some((&b'/', #v_tail)) = #v_rtail.split_first() else {
                        #accept
                        break '__sark_exact;
                    };
                    #v_rtail = #v_tail;
                });
            } else if last {
                break;
            }
            let depth = spans.len();
            let pair = generics.idents([&format!("__lo{depth}"), &format!("__hi{depth}")]);
            let [lo, hi] = &pair;
            let keep = group.iter().any(|state| state.fallback.is_some());
            let begin = keep.then(|| quote!(let #lo = #v_target.len() - #v_rtail.len();));
            let end = keep.then(|| quote!(let #hi = #v_target.len() - #v_rtail.len();));
            let steps = states.filter_map(|(id, state)| {
                let scan = radix::emit_scan(&state.literals, state.fallback, paths, &scan, only)?;
                Some(quote!(#id => { #scan }))
            });
            walk.extend(quote! {
                #begin
                let ::core::option::Option::Some(#v_nstate) = (match #v_rstate {
                    #( #steps, )* _ => ::core::option::Option::None,
                }) else { break '__sark_exact; };
                #v_rstate = #v_nstate;
                #end
            });
            spans.push(pair);
        }

        let mounts = mount::emit(
            self,
            paths,
            [&v_rstate, v_rtail, v_target, &v_pend, v_proto, only],
            choice,
            variants,
        );
        let [v_path, v_rest] = generics.idents(["__exact_path", "__exact_rest"]);
        let exact = tree::emit(
            self,
            paths,
            [v_method, v_target, only, &v_pend, &v_path, &v_rest],
            guard,
            variants,
        );
        let paths = if machine.states.is_empty() {
            if asterisk.is_none() {
                return exact;
            }
            proc_macro2::TokenStream::new()
        } else {
            let active = !walk.is_empty();
            let mutable = active.then(|| quote!(mut));
            let walk = active.then(|| {
                quote! {
                    '__sark_exact: {
                        if ::core::matches!(
                            #v_rtail.first(),
                            ::core::option::Option::Some(#v_byte) if #only || *#v_byte != b'?'
                        ) {
                            #walk
                        }
                    }
                }
            });
            quote! {
                let ::core::option::Option::Some((&b'/', #mutable #v_rtail)) =
                    #v_target.split_first()
                else {
                    break '__sark_route_match;
                };
                let ::core::option::Option::Some(#mutable #v_rstate) = (match #v_method {
                    #( #starts, )*
                    _ => ::core::option::Option::None,
                }) else {
                    break '__sark_route_match;
                };
                #walk
                #mounts
            }
        };

        quote! {
            '__sark_route_match: {
                #asterisk
                #exact
                #paths
            }
        }
    }

    pub(super) fn route(&self, index: usize) -> &Route {
        &self.routes[index]
    }

    fn validate(&self, count: usize) -> syn::Result<()> {
        for alias in &self.routes[count..] {
            let primary = self.route(alias.ordinal);
            for slot in 0..primary.params.len().max(alias.params.len()) {
                let expected = primary.params.get(slot).map(|p| p.name.as_str());
                let actual = alias.params.get(slot).map(|p| p.name.as_str());
                if actual != expected {
                    return Err(syn::Error::new_spanned(
                        &alias.path,
                        format!(
                            "path schema mismatch at slot {slot} in alias `{}`, expected `{}` from `{}`, found `{}`",
                            alias.path.value(),
                            expected.unwrap_or("<none>"),
                            primary.path.value(),
                            actual.unwrap_or("<none>"),
                        ),
                    ));
                }
            }
        }
        let mut routes = self.routes.iter();
        while let Some(a) = routes.next() {
            for b in routes.clone() {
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
