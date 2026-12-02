use syn::{
    FnArg, ItemFn, Type,
    ext::IdentExt,
    visit::{self, Visit},
};

use crate::types::Lifetimes;

pub(super) struct Inputs {
    pub(super) request: Request,
    pub(super) state: State,
    pub(super) timer: Timer,
}

pub(super) enum Request {
    Declared(Type),
    Argument { ty: Type },
}

pub(super) enum State {
    Generic(Type),
    Argument {
        ty: Type,
        lifetime: Option<syn::Lifetime>,
        index: usize,
    },
}

pub(super) enum Timer {
    Absent,
    Present,
}

impl Inputs {
    pub(super) fn validate(sig: &syn::Signature) -> syn::Result<()> {
        let mut reserved = Reserved(None);
        reserved.visit_signature(sig);
        match reserved.0 {
            Some(lifetime) => Err(syn::Error::new_spanned(
                lifetime,
                "handler signature higher-ranked lifetimes cannot be named 'req or 'd; choose another name",
            )),
            None => Ok(()),
        }
    }

    pub(super) fn parse(
        fun: &mut ItemFn,
        declared: Option<Type>,
        implicit: bool,
    ) -> syn::Result<Self> {
        let task = fun.sig.asyncness.is_some();
        let mut index = 0;
        let request = match declared {
            Some(request) => Request::Declared(Self::schema(request)?),
            None if implicit => Request::Declared(syn::parse_quote!(())),
            None => {
                let argument = Self::typed(fun, index, "request")?;
                index += 1;
                Request::Argument {
                    ty: Self::schema((*argument.ty).clone())?,
                }
            }
        };
        let next = Self::optional(fun, index)?;
        let (state, timer) = match next {
            Some(argument) => match argument.ty.as_ref() {
                Type::Reference(refer) => {
                    index += 1;
                    (
                        State::Argument {
                            ty: (*refer.elem).clone(),
                            lifetime: refer.lifetime.clone(),
                            index: index - 1,
                        },
                        Self::optional(fun, index)?,
                    )
                }
                _ => (
                    State::Generic(syn::parse_quote!(__SarkState)),
                    Some(argument),
                ),
            },
            None => (State::Generic(syn::parse_quote!(__SarkState)), None),
        };
        let timer = match (timer, task) {
            (Some(_), false) => {
                return Err(syn::Error::new_spanned(
                    &fun.sig.inputs,
                    "timer argument is only valid on async handlers",
                ));
            }
            (Some(argument), true) => {
                *argument.ty = Lifetimes::new(&argument.ty).anonymous("d");
                Timer::Present
            }
            (None, _) => Timer::Absent,
        };
        let consumed = match timer {
            Timer::Absent => index,
            Timer::Present => index + 1,
        };
        if consumed != fun.sig.inputs.len() {
            return Err(syn::Error::new_spanned(
                &fun.sig.inputs,
                "handler accepts request, state, and timer at most once",
            ));
        }
        Ok(Self {
            request,
            state,
            timer,
        })
    }

    pub(super) fn bind(&self, fun: &mut ItemFn, request: Type, state: Type, timer: Type) {
        let count = fun.sig.inputs.len();
        for (index, argument) in fun.sig.inputs.iter_mut().enumerate() {
            let FnArg::Typed(argument) = argument else {
                continue;
            };
            if index == 0 && matches!(self.request, Request::Argument { .. }) {
                *argument.ty = request.clone();
            } else if matches!(self.state, State::Argument { index: at, .. } if at == index) {
                *argument.ty = state.clone();
            } else if index + 1 == count && matches!(self.timer, Timer::Present) {
                *argument.ty = timer.clone();
            }
        }
    }

    fn schema(mut request: Type) -> syn::Result<Type> {
        let message = "handler request must be a generated request path without generic arguments";
        let path = match &mut request {
            Type::Path(path) => path,
            other => return Err(syn::Error::new_spanned(other, message)),
        };
        if path.qself.is_some()
            || path
                .path
                .segments
                .iter()
                .any(|segment| !matches!(segment.arguments, syn::PathArguments::None))
        {
            return Err(syn::Error::new_spanned(path, message));
        }
        let Some(segment) = path.path.segments.last_mut() else {
            return Err(syn::Error::new(proc_macro2::Span::call_site(), message));
        };
        segment.arguments = syn::PathArguments::AngleBracketed(syn::parse_quote!(<'static>));
        Ok(request)
    }

    fn typed<'a>(fun: &'a ItemFn, index: usize, role: &str) -> syn::Result<&'a syn::PatType> {
        match fun.sig.inputs.iter().nth(index) {
            Some(FnArg::Typed(argument)) => Ok(argument),
            argument => Err(syn::Error::new_spanned(
                argument,
                format!("handler {role} argument must be typed"),
            )),
        }
    }

    fn optional(fun: &mut ItemFn, index: usize) -> syn::Result<Option<&mut syn::PatType>> {
        match fun.sig.inputs.iter_mut().nth(index) {
            Some(FnArg::Typed(argument)) => Ok(Some(argument)),
            Some(FnArg::Receiver(receiver)) => Err(syn::Error::new_spanned(
                receiver,
                "handler arguments must be typed",
            )),
            None => Ok(None),
        }
    }
}

struct Reserved<'a>(Option<&'a syn::Lifetime>);

impl<'ast> Visit<'ast> for Reserved<'ast> {
    fn visit_bound_lifetimes(&mut self, bound: &'ast syn::BoundLifetimes) {
        self.0 = self.0.or_else(|| {
            bound.lifetimes.iter().find_map(|param| {
                let syn::GenericParam::Lifetime(param) = param else {
                    return None;
                };
                let lifetime = &param.lifetime;
                let name = lifetime.ident.unraw();
                (name == "req" || name == "d").then_some(lifetime)
            })
        });
    }

    fn visit_stmt(&mut self, stmt: &'ast syn::Stmt) {
        if !matches!(stmt, syn::Stmt::Item(_)) {
            visit::visit_stmt(self, stmt);
        }
    }
}

pub(super) struct Body {
    pub(super) ident: syn::Ident,
}

impl Body {
    pub(super) fn take(generics: &mut syn::Generics) -> syn::Result<Option<Self>> {
        let mut body = None;
        for parameter in &mut generics.params {
            let syn::GenericParam::Type(parameter) = parameter else {
                continue;
            };
            for attribute in &parameter.attrs {
                if attribute.path().is_ident("body") {
                    attribute.meta.require_path_only()?;
                    if body.is_some() {
                        return Err(syn::Error::new_spanned(
                            attribute,
                            "duplicate body type parameter",
                        ));
                    }
                    body = Some(Self {
                        ident: parameter.ident.clone(),
                    });
                }
            }
            parameter
                .attrs
                .retain(|attribute| !attribute.path().is_ident("body"));
        }
        Ok(body)
    }

    pub(super) fn in_type(&self, value: &syn::Type) -> bool {
        let mut usage = BodyUse {
            body: &self.ident,
            found: false,
        };
        usage.visit_type(value);
        usage.found
    }

    pub(super) fn response_bound(
        &self,
        paths: &crate::runtime::paths::Paths,
        value: &syn::Type,
        lifetime: &syn::Lifetime,
        declaration: &proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        use quote::quote;
        let http = &paths.http;
        if !self.in_type(value) {
            return quote!(<#value as #http::payload::response::dispatch::Response<
                #lifetime, #lifetime, #declaration,
            >>::Bound);
        }
        if let syn::Type::Path(path) = value {
            if let Some(segment) = path.path.segments.last() {
                let result = segment.ident == "Result";
                if result || segment.ident == "Either" {
                    if let syn::PathArguments::AngleBracketed(arguments) = &segment.arguments {
                        let mut types =
                            arguments.args.iter().filter_map(|argument| match argument {
                                syn::GenericArgument::Type(ty) => Some(ty),
                                _ => None,
                            });
                        if let (Some(left), Some(right), None) =
                            (types.next(), types.next(), types.next())
                        {
                            let left = self.response_bound(paths, left, lifetime, declaration);
                            let error = if result {
                                quote!(())
                            } else {
                                declaration.clone()
                            };
                            let right = self.response_bound(paths, right, lifetime, &error);
                            return quote!(#http::o3::buffer::resident::bound::Max<#left, #right>);
                        }
                    }
                }
            }
        }
        quote!(#http::o3::buffer::resident::bound::Unbounded)
    }

    pub(super) fn in_bound(&self, value: &syn::WherePredicate) -> bool {
        let mut usage = BodyUse {
            body: &self.ident,
            found: false,
        };
        usage.visit_where_predicate(value);
        usage.found
    }
}

struct BodyUse<'a> {
    body: &'a syn::Ident,
    found: bool,
}

impl<'ast> Visit<'ast> for BodyUse<'_> {
    fn visit_path(&mut self, path: &'ast syn::Path) {
        self.found |= path
            .segments
            .first()
            .is_some_and(|segment| segment.ident == *self.body);
        visit::visit_path(self, path);
    }
}
