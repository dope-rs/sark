use std::{collections::BTreeMap, iter, num::NonZero};

use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::route::{
        Method,
        plan::{Plan, Route, Target},
    },
    macros::tokens::local,
    runtime::paths::Paths,
};

struct Exact {
    path: Vec<u8>,
    body: TokenStream,
}

#[derive(Clone, Copy)]
enum Split {
    Leaf(Mask),
    At(usize),
}

type Mask = NonZero<u64>;

struct Branch {
    at: usize,
    arms: Vec<(Option<u8>, Split)>,
}

#[derive(Default)]
struct Memo {
    splits: BTreeMap<Mask, (u32, Split)>,
    branches: Vec<Branch>,
}

type Routes = BTreeMap<Vec<u8>, TokenStream>;

struct Tree<'a> {
    stops: &'a [u8],
    input: Input<'a>,
}

#[derive(Clone, Copy)]
enum Input<'a> {
    Path([&'a syn::Ident; 5]),
    Line(&'a syn::Ident),
}

fn literal(route: &Route) -> Option<Vec<u8>> {
    if !matches!(route.target, Target::Path(_)) || !route.params.is_empty() {
        return None;
    }
    Some(route.path.value().into_bytes())
}

pub(super) fn emit(
    plan: &Plan,
    paths: &Paths,
    [method, target, only, end, path, rest]: [&syn::Ident; 6],
    guard: [&syn::Ident; 2],
    variants: &[&syn::Ident],
) -> TokenStream {
    let mut methods = BTreeMap::<Method, Routes>::new();
    for route in &plan.routes {
        let Some(literal) = literal(route) else {
            continue;
        };
        let set = methods.entry(route.method).or_default();
        set.entry(literal)
            .or_default()
            .extend(route.guarded(guard, variants, end, quote!(())));
    }
    if methods.is_empty() {
        return TokenStream::new();
    }
    let tree = Tree {
        stops: b"?",
        input: Input::Path([target, only, end, path, rest]),
    };
    tree.select(paths, methods, quote!(#method))
}

pub(in crate::app) fn line(
    plan: &Plan,
    paths: &Paths,
    input: &syn::Ident,
    cases: &BTreeMap<usize, TokenStream>,
) -> TokenStream {
    let core = &paths.core;
    let line = quote!(#core::http::h1::head::line);
    let [prefix, proof, selected] = ["__prefix", "__proof", "__selected"].map(local);
    let mut methods = BTreeMap::<Method, Routes>::new();
    let mut choices = BTreeMap::new();
    for route in &plan.routes {
        if route.method == Method::Connect || route.protocol.is_some() {
            continue;
        }
        let Some(literal) = literal(route) else {
            continue;
        };
        if !literal
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'_' | b'.'))
        {
            continue;
        }
        let index = route.ordinal;
        let arm = choices
            .entry(index)
            .or_insert_with(|| quote::format_ident!("R{index}"));
        let path = &route.path;
        let check = quote! {
            let #prefix = match #prefix.delimiter(const {
                match #line::Literal::new(#path) {
                    ::core::option::Option::Some(path) => path,
                    ::core::option::Option::None => ::core::panic!("path"),
                }
            }) {
                ::core::result::Result::Ok(value) => break '__sark_found (__Exact::#arm, value),
                ::core::result::Result::Err(next) => next,
            };
        };
        methods
            .entry(route.method)
            .or_default()
            .insert(literal, check);
    }
    if choices.is_empty() {
        return TokenStream::new();
    }
    let tree = Tree {
        stops: b"? ",
        input: Input::Line(&prefix),
    };
    let select = tree.select(paths, methods, quote!(#prefix.method()));
    let names = choices.values();
    let arms = choices.iter().map(|(index, name)| {
        let body = &cases[index];
        quote!(__Exact::#name => { #body })
    });
    quote! {
        '__sark_fast: {
            let ::core::option::Option::Some(#prefix) = #line::Prefix::new(&mut *#input) else {
                break '__sark_fast;
            };
            enum __Exact { #(#names,)* }
            let (#selected, #proof) = '__sark_found: {
                #select
                break '__sark_fast;
            };
            match #selected { #(#arms,)* }
        }
    }
}

impl Tree<'_> {
    fn select(
        &self,
        paths: &Paths,
        methods: BTreeMap<Method, Routes>,
        method: TokenStream,
    ) -> TokenStream {
        let arms = methods.into_iter().map(|(key, routes)| {
            let key = key.key_token(paths);
            let body = self.tree(routes);
            quote!(#key => { #body })
        });
        quote!(match #method { #(#arms,)* _ => {} })
    }

    fn members(mask: Mask, routes: &[Exact]) -> impl Iterator<Item = (Mask, &Exact)> {
        iter::successors(Some(mask), |set| Mask::new(set.get() & (set.get() - 1))).map(move |set| {
            (
                set.isolate_lowest_one(),
                &routes[set.trailing_zeros() as usize],
            )
        })
    }

    fn tree(&self, routes: Routes) -> TokenStream {
        let routes = routes
            .into_iter()
            .map(|(path, body)| Exact { path, body })
            .collect::<Vec<_>>();
        if routes.len() > u64::BITS as usize {
            return self.greedy(&routes.iter().collect::<Vec<_>>());
        }
        let Some(all) = Mask::new(u64::MAX.unbounded_shr(u64::BITS - routes.len() as u32)) else {
            return TokenStream::new();
        };
        let mut memo = Memo::default();
        let (_, split) = self.optimal(all, &routes, &mut memo);
        drop(memo.splits);
        self.planned(split, &routes, &memo.branches)
    }

    fn symbol(&self, route: &Exact, at: usize) -> Option<u8> {
        route
            .path
            .get(at)
            .copied()
            .filter(|byte| !self.stops.contains(byte))
    }

    fn optimal(&self, mask: Mask, routes: &[Exact], memo: &mut Memo) -> (u32, Split) {
        let mut cost = mask.count_ones().get();
        if cost <= 2 {
            return (cost, Split::Leaf(mask));
        }
        if let Some(&cached) = memo.splits.get(&mask) {
            return cached;
        }
        let Some(reach) = Self::members(mask, routes)
            .map(|(_bit, route)| route.path.len())
            .min()
        else {
            unreachable!("mask")
        };
        let mut best = None;
        let mut arms = Vec::new();
        'positions: for at in 1..=reach {
            let mut groups = BTreeMap::<Option<u8>, Mask>::new();
            for (bit, route) in Self::members(mask, routes) {
                groups
                    .entry(self.symbol(route, at))
                    .and_modify(|group| *group |= bit)
                    .or_insert(bit);
            }
            if groups.len() < 2 {
                continue;
            }
            arms.clear();
            let mut worst = 1;
            for (symbol, group) in groups {
                let (child, split) = self.optimal(group, routes, memo);
                worst = worst.max(child + 1);
                if worst >= cost {
                    continue 'positions;
                }
                arms.push((symbol, split));
            }
            cost = worst;
            arms = best
                .replace(Branch { at, arms })
                .map_or_else(Vec::new, |branch| branch.arms);
            if cost == 2 {
                break;
            }
        }
        let split = best.map_or(Split::Leaf(mask), |branch| {
            let index = memo.branches.len();
            memo.branches.push(branch);
            Split::At(index)
        });
        memo.splits.insert(mask, (cost, split));
        (cost, split)
    }

    fn planned(&self, split: Split, routes: &[Exact], branches: &[Branch]) -> TokenStream {
        match split {
            Split::Leaf(mask) => {
                self.confirm(Self::members(mask, routes).map(|(_bit, route)| route))
            }
            Split::At(index) => {
                let branch = &branches[index];
                self.branch(
                    branch.at,
                    branch
                        .arms
                        .iter()
                        .map(|&(symbol, next)| (symbol, self.planned(next, routes, branches))),
                )
            }
        }
    }

    fn greedy(&self, routes: &[&Exact]) -> TokenStream {
        if routes.len() == 1 {
            return self.confirm(routes.iter().copied());
        }
        let Some(reach) = routes.iter().map(|route| route.path.len()).min() else {
            unreachable!("routes")
        };
        let mut best = None::<(usize, usize, BTreeMap<Option<u8>, Vec<&Exact>>)>;
        'positions: for at in 1..=reach {
            let mut groups = BTreeMap::<Option<u8>, Vec<&Exact>>::new();
            let mut largest = 0;
            for &route in routes {
                let group = groups.entry(self.symbol(route, at)).or_default();
                group.push(route);
                largest = largest.max(group.len());
                if best.as_ref().is_some_and(|best| largest >= best.1) {
                    continue 'positions;
                }
            }
            if groups.len() > 1 {
                best = Some((at, largest, groups));
                if largest == 1 {
                    break;
                }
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
        let target = match self.input {
            Input::Path([target, ..]) => quote!(#target),
            Input::Line(prefix) => quote!(#prefix.target()),
        };
        let stops = self.stops;
        let arms = arms.map(|(symbol, next)| match symbol {
            Some(byte) => quote!(::core::option::Option::Some(#byte) => { #next }),
            None => quote! {
                ::core::option::Option::None
                    #( | ::core::option::Option::Some(#stops) )* => { #next }
            },
        });
        quote! {
            match #target.get(#at).copied() {
                #( #arms )*
                _ => {}
            }
        }
    }

    fn confirm<'r>(&self, routes: impl Iterator<Item = &'r Exact>) -> TokenStream {
        let Input::Path([target, only, end, path, rest]) = self.input else {
            let checks = routes.map(|route| &route.body);
            return quote!(#(#checks)*);
        };
        let checks = routes.map(|route| {
            let len = route.path.len();
            let literal = syn::LitByteStr::new(&route.path, proc_macro2::Span::call_site());
            let body = &route.body;
            quote! {
                if let ::core::option::Option::Some((#path, #rest)) =
                    #target.split_first_chunk::<#len>()
                    && (#rest.is_empty() || (!#only && #rest.starts_with(b"?")))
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
