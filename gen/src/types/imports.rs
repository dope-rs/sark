use std::{collections::BTreeMap, mem};

use proc_macro2::TokenStream;
use quote::{ToTokens, quote};
use syn::{
    Error, GenericParam,
    punctuated::Pair,
    visit_mut::{self, VisitMut},
};

use crate::types::Generics;

fn parameters(generics: &syn::Generics) -> impl Iterator<Item = (syn::Ident, bool)> + '_ {
    generics.params.iter().filter_map(|param| match param {
        GenericParam::Type(value) => Some((value.ident.clone(), true)),
        GenericParam::Const(value) => Some((value.ident.clone(), false)),
        GenericParam::Lifetime(_) => None,
    })
}

pub(crate) struct Imports {
    names: Generics,
    prefix: String,
    bindings: Vec<(syn::Ident, bool)>,
    paths: BTreeMap<String, (syn::Path, syn::Ident)>,
    in_type: bool,
    error: Option<syn::Error>,
}

impl Imports {
    pub(crate) fn new(names: Generics, prefix: String) -> Self {
        Self {
            names,
            prefix,
            bindings: Vec::new(),
            paths: BTreeMap::new(),
            in_type: false,
            error: None,
        }
    }

    pub(crate) fn bind(&mut self, generics: &syn::Generics) {
        self.bindings = parameters(generics).collect();
    }

    pub(crate) fn constant(&mut self, expr: &mut syn::Expr) {
        let previous = mem::replace(&mut self.in_type, true);
        self.visit_expr_mut(expr);
        self.in_type = previous;
    }

    pub(crate) fn finish(self) -> syn::Result<(TokenStream, TokenStream)> {
        if let Some(error) = self.error {
            return Err(error);
        }
        let mut outer = TokenStream::new();
        let mut names = TokenStream::new();
        for (path, alias) in self.paths.into_values() {
            outer.extend(quote!(use #path as #alias;));
            names.extend(quote!(#alias,));
        }
        Ok((outer, quote!(use super::{ #names };)))
    }

    fn path(&mut self, path: &mut syn::Path, qself: &mut Option<syn::QSelf>) {
        let len = path.segments.len();
        let Some(first) = path.segments.pairs_mut().next().map(Pair::into_value) else {
            return;
        };
        if path.leading_colon.is_some()
            || first.ident == "Self"
            || first.ident == "crate"
            || self
                .bindings
                .iter()
                .any(|(name, is_type)| name == &first.ident && (*is_type || len == 1))
            || qself.as_ref().is_some_and(|value| value.position == 0)
        {
            return;
        }
        let args = mem::take(&mut first.arguments);
        let count = path
            .segments
            .pairs()
            .map(Pair::into_value)
            .take(qself.as_ref().map_or(len, |value| value.position))
            .take_while(|segment| segment.ident == "self" || segment.ident == "super")
            .count()
            .max(1);
        let mut segs = mem::take(&mut path.segments)
            .into_pairs()
            .map(Pair::into_value);
        let root = syn::Path {
            leading_colon: None,
            segments: segs.by_ref().take(count).collect(),
        };
        let key = root.to_token_stream().to_string();
        let next = self.paths.len();
        let alias = &self
            .paths
            .entry(key)
            .or_insert_with(|| {
                (
                    root,
                    self.names.ident(&format!("{}Path{next}", self.prefix)),
                )
            })
            .1;
        path.segments.push(syn::PathSegment {
            ident: alias.clone(),
            arguments: args,
        });
        path.segments.extend(segs);
        if let Some(qself) = qself {
            qself.position -= count - 1;
        }
    }
}

impl VisitMut for Imports {
    fn visit_impl_item_fn_mut(&mut self, item: &mut syn::ImplItemFn) {
        let count = self.bindings.len();
        self.bindings.extend(parameters(&item.sig.generics));
        visit_mut::visit_impl_item_fn_mut(self, item);
        self.bindings.truncate(count);
    }

    fn visit_type_mut(&mut self, ty: &mut syn::Type) {
        let previous = mem::replace(&mut self.in_type, true);
        visit_mut::visit_type_mut(self, ty);
        self.in_type = previous;
    }

    fn visit_type_path_mut(&mut self, ty: &mut syn::TypePath) {
        visit_mut::visit_type_path_mut(self, ty);
        self.path(&mut ty.path, &mut ty.qself);
    }

    fn visit_trait_bound_mut(&mut self, bound: &mut syn::TraitBound) {
        let previous = mem::replace(&mut self.in_type, true);
        visit_mut::visit_trait_bound_mut(self, bound);
        self.in_type = previous;
        self.path(&mut bound.path, &mut None);
    }

    fn visit_expr_path_mut(&mut self, expr: &mut syn::ExprPath) {
        visit_mut::visit_expr_path_mut(self, expr);
        if self.in_type || expr.qself.is_some() || expr.path.segments.len() > 1 {
            self.path(&mut expr.path, &mut expr.qself);
        }
    }

    fn visit_pat_ident_mut(&mut self, pattern: &mut syn::PatIdent) {
        if self.in_type {
            self.error = Some(Error::new_spanned(
                pattern,
                "generated const arguments cannot introduce bindings",
            ));
            return;
        }
        visit_mut::visit_pat_ident_mut(self, pattern);
    }

    fn visit_expr_struct_mut(&mut self, expr: &mut syn::ExprStruct) {
        visit_mut::visit_expr_struct_mut(self, expr);
        self.path(&mut expr.path, &mut expr.qself);
    }

    fn visit_pat_struct_mut(&mut self, pattern: &mut syn::PatStruct) {
        visit_mut::visit_pat_struct_mut(self, pattern);
        self.path(&mut pattern.path, &mut pattern.qself);
    }

    fn visit_pat_tuple_struct_mut(&mut self, pattern: &mut syn::PatTupleStruct) {
        visit_mut::visit_pat_tuple_struct_mut(self, pattern);
        self.path(&mut pattern.path, &mut pattern.qself);
    }

    fn visit_item_mut(&mut self, item: &mut syn::Item) {
        if self.in_type {
            self.error = Some(Error::new_spanned(
                item,
                "generated const arguments cannot declare local items",
            ));
            return;
        }
        visit_mut::visit_item_mut(self, item);
    }

    fn visit_macro_mut(&mut self, mac: &mut syn::Macro) {
        if self.in_type {
            self.error = Some(Error::new_spanned(
                mac,
                "generated types require explicit type and const arguments",
            ));
        }
    }
}
