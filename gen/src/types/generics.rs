use proc_macro2::{Span, TokenStream};
use std::array;
use syn::{
    GenericParam, Lifetime, WherePredicate,
    ext::IdentExt,
    punctuated::Punctuated,
    visit::{self, Visit},
    visit_mut::VisitMut,
};

use crate::{
    macros::tokens,
    types::{arguments, lifetime},
};

/// Declaration, application, and proof carried by a generated state family.
#[derive(Clone)]
pub(crate) struct Generics {
    pub(crate) lifetimes: Vec<Lifetime>,
    pub(crate) parameters: Vec<GenericParam>,
    pub(crate) predicates: Vec<WherePredicate>,
    references: Vec<(syn::Ident, bool)>,
}

impl Generics {
    pub(crate) fn declaration(&self) -> TokenStream {
        let lives = &self.lifetimes;
        let params = &self.parameters;
        if lives.is_empty() && params.is_empty() {
            TokenStream::new()
        } else {
            quote::quote!(<#( #lives, )* #( #params, )*>)
        }
    }

    pub(crate) fn application(&self) -> TokenStream {
        let lives = &self.lifetimes;
        if lives.is_empty() && self.parameters.is_empty() {
            TokenStream::new()
        } else {
            let args = self.arguments();
            quote::quote!(<#( #lives, )* #args>)
        }
    }

    pub(crate) fn arguments(&self) -> TokenStream {
        arguments(&self.parameters)
    }

    pub(crate) fn new(input: syn::Generics) -> Self {
        let mut output = Self {
            lifetimes: Vec::new(),
            parameters: Vec::new(),
            references: Vec::new(),
            predicates: input
                .where_clause
                .into_iter()
                .flat_map(|clause| clause.predicates)
                .collect(),
        };
        for param in input.params {
            match param {
                GenericParam::Lifetime(param) => {
                    let lifetime = param.lifetime;
                    if !param.bounds.is_empty() {
                        let bounds = param.bounds;
                        output
                            .predicates
                            .push(syn::parse_quote!(#lifetime: #bounds));
                    }
                    output.lifetimes.push(lifetime);
                }
                GenericParam::Type(mut param) => {
                    let name = &param.ident;
                    let (relaxed, bounds): (Punctuated<syn::TypeParamBound, syn::Token![+]>, _) =
                        param.bounds.into_iter().partition(|bound| {
                            matches!(bound, syn::TypeParamBound::Trait(bound)
                            if bound.maybe.is_some())
                        });
                    if !bounds.is_empty() {
                        output.predicates.push(syn::parse_quote!(#name: #bounds));
                    }
                    if relaxed.is_empty() {
                        param.colon_token = None;
                    }
                    param.bounds = relaxed;
                    param.default = None;
                    output.parameters.push(GenericParam::Type(param));
                }
                GenericParam::Const(mut param) => {
                    param.default = None;
                    output.parameters.push(GenericParam::Const(param));
                }
            }
        }
        output
    }

    pub(crate) fn is_used_by<'a>(&self, types: impl IntoIterator<Item = &'a syn::Type>) -> bool {
        let mut names = Vec::new();
        let mut visitor = Names {
            names: &mut names,
            opaque: false,
        };
        for ty in types {
            visitor.visit_type(ty);
        }
        visitor.opaque
            || self
                .lifetimes
                .iter()
                .any(|value| names.contains(&(value.ident.unraw(), true)))
            || self.parameters.iter().any(|param| has_param(&names, param))
    }

    pub(crate) fn used_by<'a>(
        &self,
        types: impl IntoIterator<Item = &'a syn::Type>,
        exprs: impl IntoIterator<Item = &'a syn::Expr>,
        all: bool,
    ) -> Self {
        let mut names = Vec::new();
        let mut visitor = Names {
            names: &mut names,
            opaque: false,
        };
        for ty in types {
            visitor.visit_type(ty);
        }
        for expr in exprs {
            visitor.visit_expr(expr);
        }
        if all {
            for bound in &self.predicates {
                visitor.visit_where_predicate(bound);
            }
        }
        let mut opaque = visitor.opaque;
        let mut included = vec![all; self.predicates.len()];
        loop {
            let count = names.len();
            for (index, bound) in self.predicates.iter().enumerate() {
                if included[index] {
                    continue;
                }
                let mut subject = Vec::new();
                let mut visitor = Names {
                    names: &mut subject,
                    opaque: false,
                };
                match bound {
                    WherePredicate::Type(value) => visitor.visit_type(&value.bounded_ty),
                    WherePredicate::Lifetime(value) => visitor.visit_lifetime(&value.lifetime),
                    _ => {
                        opaque = true;
                    }
                }
                opaque |= visitor.opaque;
                if opaque || subject.iter().any(|name| names.contains(name)) {
                    included[index] = true;
                    let mut visitor = Names {
                        names: &mut names,
                        opaque: false,
                    };
                    visitor.visit_where_predicate(bound);
                    opaque |= visitor.opaque;
                }
            }
            if opaque {
                return self.clone();
            }
            if names.len() == count {
                break;
            }
        }
        let mut output = self.clone();
        for param in &self.parameters {
            output.reserve().visit_generic_param(param);
        }
        output
            .lifetimes
            .retain(|value| names.contains(&(value.ident.unraw(), true)));
        output.parameters.retain(|param| has_param(&names, param));
        output.predicates = output
            .predicates
            .into_iter()
            .zip(included)
            .filter_map(|(bound, used)| used.then_some(bound))
            .collect();
        output
    }

    pub(crate) fn include(&mut self, lives: impl IntoIterator<Item = Lifetime>) {
        for lifetime in lives {
            if !self
                .lifetimes
                .iter()
                .any(|known| known.ident.unraw() == lifetime.ident.unraw())
            {
                self.lifetimes.push(lifetime);
            }
        }
    }

    pub(crate) fn lifetime(&self, base: &str) -> Lifetime {
        let [lifetime] = self.lives([base]);
        lifetime
    }

    pub(crate) fn ident(&self, base: &str) -> syn::Ident {
        let [ident] = self.idents([base]);
        ident
    }

    pub(crate) fn lives<const N: usize>(&self, bases: [&str; N]) -> [Lifetime; N] {
        let mut taken = [false; N];
        self.mark(&bases, &mut taken);
        array::from_fn(|i| {
            let base = bases[i];
            let suffix = taken[i].then(|| self.suffixed(base));
            Lifetime::new(
                &format!("'{}", suffix.as_deref().unwrap_or(base)),
                Span::call_site(),
            )
        })
    }

    pub(crate) fn idents<const N: usize>(&self, bases: [&str; N]) -> [syn::Ident; N] {
        let mut taken = [false; N];
        self.mark(&bases, &mut taken);
        array::from_fn(|i| {
            let base = bases[i];
            let suffix = taken[i].then(|| self.suffixed(base));
            tokens::local(suffix.as_deref().unwrap_or(base))
        })
    }

    pub(crate) fn reserve(&mut self) -> impl for<'ast> Visit<'ast> + '_ {
        Names {
            names: &mut self.references,
            opaque: false,
        }
    }

    fn mark<const N: usize>(&self, names: &[&str; N], hits: &mut [bool; N]) {
        Used { names, hits }.scan(self);
    }

    fn suffixed(&self, base: &str) -> String {
        let mut name = base.to_owned();
        loop {
            name.push('_');
            let mut hit = [false];
            self.mark(&[&name], &mut hit);
            if !hit[0] {
                return name;
            }
        }
    }

    /// The driver placeholder has the same meaning in state bounds and state types.
    pub(crate) fn bind_driver(input: &mut syn::Generics) -> Option<Lifetime> {
        let mut driver = None;
        lifetime::rewrite(|lifetime| {
            if lifetime.ident == "_" {
                lifetime.ident = quote::format_ident!("d");
                driver = Some(lifetime.clone());
            }
        })
        .visit_generics_mut(input);
        driver
    }
}

struct Used<'a> {
    names: &'a [&'a str],
    hits: &'a mut [bool],
}

impl Used<'_> {
    fn scan(&mut self, scope: &Generics) {
        for lifetime in &scope.lifetimes {
            self.visit_lifetime(lifetime);
        }
        for param in &scope.parameters {
            self.visit_generic_param(param);
        }
        for bound in &scope.predicates {
            self.visit_where_predicate(bound);
        }
        for (name, _) in &scope.references {
            self.visit_ident(name);
        }
    }
}

impl<'ast> Visit<'ast> for Used<'_> {
    fn visit_ident(&mut self, ident: &'ast syn::Ident) {
        let text = ident.to_string();
        let bare = text.strip_prefix("r#").unwrap_or(&text);
        for (hit, name) in self.hits.iter_mut().zip(self.names) {
            *hit |= bare == *name;
        }
    }
}

struct Names<'a> {
    names: &'a mut Vec<(syn::Ident, bool)>,
    opaque: bool,
}

impl<'ast> Visit<'ast> for Names<'_> {
    fn visit_ident(&mut self, ident: &'ast syn::Ident) {
        self.names.push((ident.unraw(), false));
    }

    fn visit_lifetime(&mut self, lifetime: &'ast Lifetime) {
        self.names.push((lifetime.ident.unraw(), true));
    }

    fn visit_type(&mut self, ty: &'ast syn::Type) {
        self.opaque |= matches!(ty, syn::Type::Verbatim(_));
        visit::visit_type(self, ty);
    }

    fn visit_expr(&mut self, expr: &'ast syn::Expr) {
        self.opaque |= matches!(expr, syn::Expr::Verbatim(_));
        visit::visit_expr(self, expr);
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        self.opaque = true;
        visit::visit_macro(self, mac);
    }
}

fn has_param(names: &[(syn::Ident, bool)], param: &GenericParam) -> bool {
    let (name, life) = match param {
        GenericParam::Type(value) => (&value.ident, false),
        GenericParam::Const(value) => (&value.ident, false),
        GenericParam::Lifetime(value) => (&value.lifetime.ident, true),
    };
    names.contains(&(name.unraw(), life))
}
