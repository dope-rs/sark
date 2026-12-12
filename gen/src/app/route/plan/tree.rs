use std::collections::BTreeMap;

use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::route::{
        Method, Seg,
        plan::{Plan, Target},
    },
    runtime::paths::Paths,
};

struct Exact {
    path: Vec<u8>,
    body: TokenStream,
}

#[derive(Clone, Copy)]
enum Split {
    Leaf,
    At(usize),
}

type Memo = BTreeMap<u64, (u32, Split)>;

type Routes = BTreeMap<Vec<u8>, TokenStream>;

struct Tree<'a> {
    stops: &'a [u8],
    names: [&'a syn::Ident; 6],
}

pub(super) fn emit(
    plan: &Plan,
    paths: &Paths,
    [method, target, only, line, end, path, rest]: [&syn::Ident; 7],
    accept: impl Fn(usize) -> TokenStream,
) -> TokenStream {
    let mut methods = BTreeMap::<Method, (Routes, Routes)>::new();
    for (index, route) in plan.routes.iter().enumerate() {
        let Target::Path(segments) = &route.target else {
            continue;
        };
        let mut literal = Vec::new();
        for segment in segments {
            let Seg::Literal(name) = segment else {
                literal.clear();
                break;
            };
            literal.push(b'/');
            literal.extend_from_slice(name);
        }
        if segments.is_empty() {
            literal.push(b'/');
        }
        if literal.is_empty() {
            continue;
        }
        let plain = literal
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'_' | b'.'));
        let sets = methods.entry(route.method).or_default();
        let set = if plain { &mut sets.0 } else { &mut sets.1 };
        set.entry(literal).or_default().extend(accept(index));
    }
    let names = [target, only, line, end, path, rest];
    let arms = methods.into_iter().map(|(key, (plain, coded))| {
        let key = key.key_token(paths);
        let plain = Tree {
            stops: b"? ",
            names,
        }
        .tree(plain);
        let coded = Tree {
            stops: b"?",
            names,
        }
        .tree(coded);
        let coded = if coded.is_empty() {
            coded
        } else {
            quote!(if !#line { #coded })
        };
        quote!(#key => { #plain #coded })
    });
    quote! {
        match #method {
            #( #arms )*
            _ => {}
        }
    }
}

impl Tree<'_> {
    fn members(mask: u64, routes: &[Exact]) -> impl Iterator<Item = &Exact> {
        routes
            .iter()
            .enumerate()
            .filter_map(move |(index, route)| (mask & (1 << index) != 0).then_some(route))
    }

    fn tree(&self, routes: Routes) -> TokenStream {
        let routes = routes
            .into_iter()
            .map(|(path, body)| Exact { path, body })
            .collect::<Vec<_>>();
        if routes.len() > u64::BITS as usize {
            return self.greedy(&routes.iter().collect::<Vec<_>>());
        }
        let all = (0..routes.len()).fold(0, |mask, index| mask | 1 << index);
        let mut memo = Memo::new();
        self.optimal(all, &routes, &mut memo);
        self.planned(all, &routes, &memo)
    }

    fn symbol(&self, route: &Exact, at: usize) -> Option<u8> {
        route
            .path
            .get(at)
            .copied()
            .filter(|byte| !self.stops.contains(byte))
    }

    fn groups(&self, mask: u64, routes: &[Exact], at: usize) -> BTreeMap<Option<u8>, u64> {
        let mut groups = BTreeMap::<Option<u8>, u64>::new();
        for (index, route) in routes.iter().enumerate() {
            if mask & (1 << index) != 0 {
                *groups.entry(self.symbol(route, at)).or_default() |= 1 << index;
            }
        }
        groups
    }

    fn optimal(&self, mask: u64, routes: &[Exact], memo: &mut Memo) -> u32 {
        if let Some(&(cost, _)) = memo.get(&mask) {
            return cost;
        }
        let reach = Self::members(mask, routes)
            .map(|route| route.path.len())
            .min()
            .unwrap_or(0);
        let mut best = (mask.count_ones(), Split::Leaf);
        for at in 1..=reach {
            let groups = self.groups(mask, routes, at);
            if groups.len() < 2 {
                continue;
            }
            let mut worst = 0;
            for &group in groups.values() {
                worst = worst.max(self.optimal(group, routes, memo));
            }
            if worst + 1 < best.0 {
                best = (worst + 1, Split::At(at));
            }
        }
        memo.insert(mask, best);
        best.0
    }

    fn planned(&self, mask: u64, routes: &[Exact], memo: &Memo) -> TokenStream {
        let Some(&(_, Split::At(at))) = memo.get(&mask) else {
            return self.confirm(Self::members(mask, routes));
        };
        self.branch(
            at,
            self.groups(mask, routes, at)
                .into_iter()
                .map(|(symbol, group)| (symbol, self.planned(group, routes, memo))),
        )
    }

    fn greedy(&self, routes: &[&Exact]) -> TokenStream {
        let reach = routes
            .iter()
            .map(|route| route.path.len())
            .min()
            .unwrap_or(0);
        let mut best = None::<(usize, usize, BTreeMap<Option<u8>, Vec<&Exact>>)>;
        for at in 1..=reach {
            let mut groups = BTreeMap::<Option<u8>, Vec<&Exact>>::new();
            for &route in routes {
                groups
                    .entry(self.symbol(route, at))
                    .or_default()
                    .push(route);
            }
            let largest = groups.values().map(Vec::len).max().unwrap_or(0);
            if groups.len() > 1 && best.as_ref().is_none_or(|best| largest < best.1) {
                best = Some((at, largest, groups));
            }
        }
        let Some((at, _, groups)) = best else {
            return self.confirm(routes.iter().copied());
        };
        self.branch(
            at,
            groups
                .into_iter()
                .map(|(symbol, group)| (symbol, self.greedy(&group))),
        )
    }

    fn branch(
        &self,
        at: usize,
        arms: impl Iterator<Item = (Option<u8>, TokenStream)>,
    ) -> TokenStream {
        let [target, ..] = self.names;
        let stops = self.stops;
        let arms = arms.map(|(symbol, next)| match symbol {
            Some(byte) => quote!(::core::option::Option::Some(&#byte) => { #next }),
            None => quote! {
                ::core::option::Option::None
                    #( | ::core::option::Option::Some(&#stops) )* => { #next }
            },
        });
        quote! {
            match #target.get(#at) {
                #( #arms )*
                _ => {}
            }
        }
    }

    fn confirm<'r>(&self, routes: impl Iterator<Item = &'r Exact>) -> TokenStream {
        let [target, only, line, end, path, rest] = self.names;
        let checks = routes.map(|route| {
            let len = route.path.len();
            let literal = syn::LitByteStr::new(&route.path, proc_macro2::Span::call_site());
            let body = &route.body;
            quote! {
                if let ::core::option::Option::Some((#path, #rest)) =
                    #target.split_first_chunk::<#len>()
                    && match #rest.first() {
                        ::core::option::Option::None => !#line,
                        ::core::option::Option::Some(&b'?') => #line || !#only,
                        ::core::option::Option::Some(&b' ') => #line,
                        _ => false,
                    }
                    && #path == #literal
                {
                    let #end = #len;
                    #body
                }
            }
        });
        quote!(#( #checks )*)
    }
}
