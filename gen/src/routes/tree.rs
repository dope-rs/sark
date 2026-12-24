use crate::routes::{self, rpc};
use std::collections;

/// so many edges are tried one behind the other
const FEW: usize = 2;

#[derive(Default)]
pub(super) struct Tree {
    exact: collections::BTreeMap<String, Methods>,
    root: Node,
    fallback: Option<Hit>,
}

type Methods = collections::BTreeMap<String, Hit>;

#[derive(Clone)]
struct Hit {
    case: syn::Ident,
    args: Option<proc_macro2::TokenStream>,
}

struct Arm {
    page: proc_macro2::TokenStream,
    verbs: Vec<proc_macro2::TokenStream>,
}

#[derive(Default)]
struct Node {
    ends: Methods,
    text: collections::BTreeMap<String, Node>,
    param: Option<Box<Node>>,
    tail: Methods,
}

/// a text that a path is, or that it begins with, and what is done then
struct Edge {
    text: String,
    is_open: bool,
    code: proc_macro2::TokenStream,
}

/// what tells the edges of a text apart
#[derive(Clone, Copy)]
enum Ask {
    Size,
    Byte(usize),
}

/// what stands before the first part of a path
struct Front<'t> {
    text: String,
    part: syn::Ident,
    ends: Option<&'t Methods>,
}

impl Tree {
    pub(super) fn add(&mut self, page: &routes::Page) -> syn::Result<Vec<String>> {
        use syn::Error;
        let case = &page.case;
        let mut names = None;
        let hit = Hit {
            case: case.clone(),
            args: None,
        };
        if page.place.fallback && self.fallback.replace(hit).is_some() {
            return Err(Error::new(page.name.span(), "expected only one fallback"));
        }
        for (path, verbs) in &page.place.paths {
            let value = path.value();
            let Some(rest) = value.strip_prefix('/') else {
                return Err(Error::new(path.span(), "expected a path starting with `/`"));
            };
            use crate::routes::spell;
            let spelled = spell::path(&value);
            if spelled != value {
                return Err(Error::new(
                    path.span(),
                    format!("no request spells its path so, write `{spelled}`"),
                ));
            }
            let mut binds = collections::BTreeMap::new();
            let mut node = &mut self.root;
            let mut tail = false;
            let dynamic = rest.split('/').any(|p| p.starts_with([':', '*']));
            if dynamic {
                for (i, part) in rest.split('/').enumerate() {
                    if tail {
                        return Err(Error::new(
                            path.span(),
                            "expected `*rest` at the end of the path",
                        ));
                    }
                    if let Some(name) = part.strip_prefix([':', '*']) {
                        tail = part.starts_with('*');
                        if name != "_" {
                            if !page.args.iter().any(|a| a.name == name) {
                                return Err(Error::new(
                                    path.span(),
                                    format!(
                                        "unknown argument in `{part}`, expected a parameter name or `_`"
                                    ),
                                ));
                            }
                            if binds.insert(name.to_owned(), bind(i)).is_some() {
                                return Err(Error::new(
                                    path.span(),
                                    format!("duplicate path argument `{name}`"),
                                ));
                            }
                        }
                        if !tail {
                            node = node.param.get_or_insert_default();
                        }
                    } else {
                        node = node.text.entry(part.to_owned()).or_default();
                    }
                }
            }
            let methods = if !dynamic {
                self.exact.entry(value).or_default()
            } else if tail {
                &mut node.tail
            } else {
                &mut node.ends
            };
            let keys = binds.keys().cloned().collect::<Vec<_>>();
            if names.as_ref().is_some_and(|n| *n != keys) {
                return Err(Error::new(
                    path.span(),
                    "expected the same arguments on every path of this handler",
                ));
            }
            names = Some(keys);
            let values = binds.values();
            let hit = Hit {
                case: case.clone(),
                args: (!binds.is_empty()).then(|| quote::quote!((#(#values),*))),
            };
            for verb in verbs {
                if methods.insert(verb.to_string(), hit.clone()).is_some() {
                    return Err(Error::new(
                        path.span(),
                        format!("expected only one {verb} handler for this path"),
                    ));
                }
            }
        }
        Ok(names.unwrap_or_default())
    }

    pub(super) fn write(
        &self,
        names: &routes::Names,
        calls: &rpc::Calls,
    ) -> proc_macro2::TokenStream {
        let sark = &names.sark;
        let mut code = self.found(names, calls);
        code.extend(match &self.fallback {
            Some(hit) => {
                let page = visit(names, hit);
                let miss = names.miss(&quote::quote!(Missing));
                quote::quote! {
                    if verb == #sark::Verb::Connect {
                        return #miss;
                    }
                    #page
                }
            }
            None => calls
                .miss()
                .unwrap_or_else(|| names.miss(&quote::quote!(Missing))),
        });
        code
    }

    pub(super) fn paths(
        &self,
        names: &routes::Names,
        calls: &rpc::Calls,
    ) -> Vec<proc_macro2::TokenStream> {
        let routes::Names { sark, app, .. } = names;
        let is_told = names.told();
        let mut paths = Vec::new();
        for (path, methods) in &self.exact {
            let at = paths.len() as u16;
            let pages = pages(names, methods);
            paths.push(quote::quote! {
                #sark::head::Path::new(#at, #path, const {
                    !#is_told && (false #(|| #sark::request::Keys::of::<#app, #pages>().is_some())*)
                })
            });
        }
        for path in &calls.paths {
            let at = paths.len() as u16;
            paths.push(quote::quote!(#sark::head::Path::new(#at, #path, false)));
        }
        for Front { text, ends, .. } in self.root.fronts() {
            let at = paths.len() as u16;
            let is_count = |path: &str| {
                let rest = path.strip_prefix(&text);
                rest.is_some_and(|rest| {
                    !rest.is_empty() && rest.bytes().all(|byte| byte.is_ascii_digit())
                })
            };
            let is_alone = !self.exact.keys().any(|path| is_count(path));
            let pages = ends.filter(|_ends| is_alone).map(|ends| pages(names, ends));
            let reads = pages.map(
                |pages| quote::quote!(!#is_told #(&& <#pages as #sark::Page<'d, #app>>::OPEN)*),
            );
            let reads = reads.unwrap_or_else(|| quote::quote!(false));
            paths.push(quote::quote!(#sark::head::Path::open(#at, #text, const { #reads })));
        }
        paths
    }

    /// a path that was found by its code goes to its page by its number, a text is led there
    fn found(&self, names: &routes::Names, calls: &rpc::Calls) -> proc_macro2::TokenStream {
        let sark = &names.sark;
        let exact = self.exact.values().map(|methods| choose(names, methods));
        let fronts = self.root.fronts().into_iter().map(|front| {
            let part = &front.part;
            let page = choose(names, front.ends?);
            Some(quote::quote! {
                let #part = #sark::request::Part::Number(__part);
                #page
            })
        });
        let pages = calls.pages.iter().cloned();
        let pages: Vec<_> = exact.chain(pages).map(Some).chain(fronts).collect();
        if pages.is_empty() {
            return quote::quote!(let path = path.text(););
        }
        let first = self.exact.len();
        let own = self.exact.keys().enumerate();
        let mut edges: Vec<_> = own
            .map(|(at, path)| Edge::whole(path, &quote::quote!(break 'at #at;)))
            .collect();
        self.root.gather(
            0,
            names,
            (&mut String::new(), Some((first, calls))),
            &mut edges,
        );
        let calls = calls.asked(first, None);
        let label = (first != 0 || !calls.is_empty()).then(|| quote::quote!('at:));
        let lead = lead(edges);
        let arms = (0usize..).zip(pages).filter_map(|(at, page)| {
            let page = page?;
            Some(quote::quote!(#at => { #page }))
        });
        quote::quote! {
            let (__at, __part, path) = match path {
                #sark::head::Found::Known(path, part) => (path.at as usize, part, &b""[..]),
                #sark::head::Found::Text(path) => (
                    #label { let __rest = path; #lead #calls usize::MAX }, 0, path
                ),
            };
            match __at {
                #(#arms)*
                _ => {}
            }
        }
    }
}

impl Edge {
    fn whole(text: &str, code: &proc_macro2::TokenStream) -> Self {
        let lit = proc_macro2::Literal::byte_string(text.as_bytes());
        Self {
            text: text.to_owned(),
            is_open: false,
            code: quote::quote!(if __rest == #lit { #code }),
        }
    }

    fn open(text: &str, code: &proc_macro2::TokenStream) -> Self {
        let lit = proc_macro2::Literal::byte_string(text.as_bytes());
        Self {
            text: text.to_owned(),
            is_open: true,
            code: quote::quote! {
                if let Some(__rest) = __rest.strip_prefix(#lit) { #code }
            },
        }
    }

    /// the answer that leads here; an open edge that ends before the question stands behind all others
    fn answer(&self, ask: Ask) -> Option<Option<usize>> {
        match ask {
            Ask::Byte(at) => match self.text.as_bytes().get(at) {
                Some(byte) => Some(Some(usize::from(*byte))),
                None => (!self.is_open).then_some(None),
            },
            Ask::Size => (!self.is_open).then_some(Some(self.text.len())),
        }
    }
}

impl Ask {
    /// how many edges are tried in vain with it, over all of them
    fn cost(self, edges: &[Edge]) -> usize {
        let mut arms = collections::BTreeMap::new();
        let mut rest = 0;
        for edge in edges {
            match edge.answer(self) {
                Some(key) => *arms.entry(key).or_insert(0) += 1,
                None => rest += 1,
            }
        }
        arms.values().map(|count| count * count).sum::<usize>() + rest * edges.len()
    }
}

/// leads a text to its edge: each question is the one that tells the most of them apart
fn lead(edges: Vec<Edge>) -> proc_macro2::TokenStream {
    use std::iter::once;
    let longest = edges.iter().map(|edge| edge.text.len()).max();
    let asks = (0..longest.unwrap_or(0)).map(Ask::Byte);
    let ask = once(Ask::Size)
        .chain(asks)
        .min_by_key(|ask| ask.cost(&edges))
        .filter(|ask| edges.len() > FEW && ask.cost(&edges) < edges.len() * edges.len());
    let Some(ask) = ask else {
        return edges.into_iter().map(|edge| edge.code).collect();
    };
    let mut arms = collections::BTreeMap::<_, Vec<_>>::new();
    let mut rest = Vec::new();
    for edge in edges {
        match edge.answer(ask) {
            Some(key) => arms.entry(key).or_default().push(edge),
            None => rest.push(edge),
        }
    }
    let arms = arms.into_iter().map(|(key, edges)| {
        let code = lead(edges);
        match (ask, key) {
            (Ask::Size, size) => quote::quote!(#size => { #code }),
            (Ask::Byte(_), Some(byte)) => {
                let byte = proc_macro2::Literal::byte_character(byte as u8);
                quote::quote!(Some(#byte) => { #code })
            }
            (Ask::Byte(_), None) => quote::quote!(None => { #code }),
        }
    });
    let asked = match ask {
        Ask::Size => quote::quote!(__rest.len()),
        Ask::Byte(at) => quote::quote!(__rest.get(#at)),
    };
    let rest = lead(rest);
    quote::quote!(match #asked { #(#arms)* _ => {} } #rest)
}

fn bind(at: usize) -> syn::Ident {
    quote::format_ident!("__part{at}")
}

impl Node {
    fn fronts(&self) -> Vec<Front<'_>> {
        let mut fronts = Vec::new();
        self.front(0, "/", &mut fronts);
        fronts
    }

    fn front<'t>(&'t self, depth: usize, text: &str, fronts: &mut Vec<Front<'t>>) {
        if self.param.is_some() || !self.tail.is_empty() {
            let ends = self.param.as_ref().map(|child| &child.ends);
            fronts.push(Front {
                text: text.to_owned(),
                part: bind(depth),
                ends: ends.filter(|ends| !ends.is_empty()),
            });
        }
        for (part, child) in &self.text {
            child.front(depth + 1, &format!("{text}{part}/"), fronts);
        }
    }

    /// the edges below `key`; `calls` are asked before a part of a path is taken for a value
    fn gather(
        &self,
        depth: usize,
        names: &routes::Names,
        (key, calls): (&mut String, Option<(usize, &rpc::Calls)>),
        edges: &mut Vec<Edge>,
    ) {
        if !self.ends.is_empty() {
            edges.push(Edge::whole(key, &choose(names, &self.ends)));
        }
        if self.param.is_none() && self.tail.is_empty() {
            let len = key.len();
            for (part, child) in &self.text {
                key.push('/');
                key.push_str(part);
                child.gather(depth + 1, names, (key, calls), edges);
                key.truncate(len);
            }
            return;
        }
        key.push('/');
        let mut inner = Vec::new();
        for (part, child) in &self.text {
            child.gather(depth + 1, names, (&mut part.clone(), None), &mut inner);
        }
        let mut code = proc_macro2::TokenStream::new();
        if let Some((first, calls)) = calls {
            code = calls.asked(first, Some(key));
        }
        code.extend(lead(inner));
        if let Some(child) = &self.param {
            let sark = &names.sark;
            let part = bind(depth);
            let mut next = Vec::new();
            child.gather(depth + 1, names, (&mut String::new(), None), &mut next);
            let next = lead(next);
            code.extend(quote::quote! {
                {
                    let (#part, __rest) = #sark::request::Part::split(__rest);
                    if !#part.is_empty() {
                        let #part = #sark::request::Part::Text(#part);
                        #next
                    }
                }
            });
        }
        if !self.tail.is_empty() {
            let sark = &names.sark;
            let part = bind(depth);
            let pick = choose(names, &self.tail);
            code.extend(quote::quote! {
                if !__rest.is_empty() {
                    let #part = #sark::request::Part::Text(__rest);
                    #pick
                }
            });
        }
        edges.push(Edge::open(key, &code));
    }
}

fn visit(names: &routes::Names, Hit { case, args }: &Hit) -> proc_macro2::TokenStream {
    let page = names.page(case);
    quote::quote!(__visit.page(#page #args))
}

fn pages(names: &routes::Names, methods: &Methods) -> Vec<proc_macro2::TokenStream> {
    let hits: collections::BTreeMap<_, _> = methods.values().map(|hit| (&hit.case, hit)).collect();
    let pages = hits.values().map(|Hit { case, args }| {
        let page = names.page(case);
        let scope = args.is_some().then(|| quote::quote!(<'_>));
        quote::quote!(#page #scope)
    });
    pages.collect()
}

fn choose(names: &routes::Names, methods: &Methods) -> proc_macro2::TokenStream {
    let sark = &names.sark;
    let mut methods = methods.clone();
    if let Some(get) = methods.get("Get").cloned() {
        methods.entry("Head".into()).or_insert(get);
    }
    let mut arms: Vec<Arm> = Vec::new();
    let mut allow = proc_macro2::TokenStream::new();
    for (name, hit) in methods {
        let name = quote::format_ident!("{name}");
        let verb = quote::quote!(#sark::Verb::#name);
        if allow.is_empty() {
            allow = quote::quote!(#sark::Allow::only(#verb));
        } else {
            allow.extend(quote::quote!(.with(#verb)));
        }
        let page = visit(names, &hit);
        let text = page.to_string();
        match arms.iter_mut().find(|arm| arm.page.to_string() == text) {
            Some(arm) => arm.verbs.push(verb),
            None => arms.push(Arm {
                page,
                verbs: vec![verb],
            }),
        }
    }
    if arms.is_empty() {
        return allow;
    }
    let arms = arms
        .iter()
        .map(|Arm { page, verbs }| quote::quote!(#(#verbs)|* => #page,));
    let miss = names.miss(&quote::quote!(Method(const { #allow })));
    quote::quote!(return match verb { #(#arms)* _ => #miss })
}
