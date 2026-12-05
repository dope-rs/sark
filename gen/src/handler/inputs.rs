use syn::{
    FnArg, ItemFn, Type,
    ext::IdentExt,
    visit::{self, Visit},
};

use crate::{handler::Mode, runtime::paths::Paths, types::Lifetimes};

pub(super) struct Inputs {
    pub(super) schema: Type,
    pub(super) request: Request,
    pub(super) state: State,
    timer: bool,
}

pub(super) enum Request {
    Implicit,
    Declared,
    Argument,
}

pub(super) enum State {
    Generic(Type),
    Argument {
        ty: Type,
        lifetime: Option<syn::Lifetime>,
    },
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

    pub(super) fn parse(fun: &mut ItemFn, declared: Option<Type>, mode: Mode) -> syn::Result<Self> {
        let mut args = fun.sig.inputs.iter_mut().peekable();
        let implicit = !matches!(mode, Mode::Duplex)
            && args.peek().is_none_or(|argument| match argument {
                FnArg::Typed(argument) => match argument.ty.as_ref() {
                    Type::Reference(_) => true,
                    Type::Path(path) if matches!(mode, Mode::Task) => path
                        .path
                        .segments
                        .iter()
                        .any(|segment| !matches!(segment.arguments, syn::PathArguments::None)),
                    _ => false,
                },
                FnArg::Receiver(_) => false,
            });
        let (schema, request) = match declared {
            Some(ty) => (Self::schema(ty)?, Request::Declared),
            None if implicit => (syn::parse_quote!(()), Request::Implicit),
            None => match args.next() {
                Some(FnArg::Typed(argument)) => {
                    (Self::schema((*argument.ty).clone())?, Request::Argument)
                }
                argument => {
                    return Err(syn::Error::new_spanned(
                        argument,
                        "handler request argument must be typed",
                    ));
                }
            },
        };
        let next = args.next().map(Self::typed).transpose()?;
        let (state, timer) = match next {
            Some(argument) => match argument.ty.as_ref() {
                Type::Reference(refer) => (
                    State::Argument {
                        ty: (*refer.elem).clone(),
                        lifetime: refer.lifetime.clone(),
                    },
                    args.next().map(Self::typed).transpose()?,
                ),
                _ => (
                    State::Generic(syn::parse_quote!(__SarkState)),
                    Some(argument),
                ),
            },
            None => (State::Generic(syn::parse_quote!(__SarkState)), None),
        };
        let timer = match timer {
            Some(argument) if matches!(mode, Mode::Task) => {
                *argument.ty = Lifetimes::new(&argument.ty).anonymous("d");
                true
            }
            Some(_) => {
                return Err(syn::Error::new_spanned(
                    &fun.sig.inputs,
                    "timer argument is only valid on async handlers",
                ));
            }
            None => false,
        };
        if args.next().is_some() {
            return Err(syn::Error::new_spanned(
                &fun.sig.inputs,
                "handler accepts request, state, and timer at most once",
            ));
        }
        Ok(Self {
            schema,
            request,
            state,
            timer,
        })
    }

    pub(super) fn arguments<T>(&self, request: T, state: T, timer: T) -> [Option<T>; 3] {
        [
            matches!(self.request, Request::Argument).then_some(request),
            matches!(self.state, State::Argument { .. }).then_some(state),
            self.timer.then_some(timer),
        ]
    }

    pub(super) fn bind(&self, fun: &mut ItemFn, request: Type, state: Type, timer: Type) {
        for (argument, ty) in fun
            .sig
            .inputs
            .iter_mut()
            .zip(self.arguments(request, state, timer).into_iter().flatten())
        {
            if let FnArg::Typed(argument) = argument {
                *argument.ty = ty;
            }
        }
    }

    pub(super) fn state_param(&self) -> Option<proc_macro2::TokenStream> {
        match &self.state {
            State::Generic(ty) => Some(quote::quote!(#ty,)),
            State::Argument { .. } => None,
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

    fn typed(argument: &mut FnArg) -> syn::Result<&mut syn::PatType> {
        match argument {
            FnArg::Typed(argument) => Ok(argument),
            FnArg::Receiver(receiver) => Err(syn::Error::new_spanned(
                receiver,
                "handler arguments must be typed",
            )),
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
        for param in &mut generics.params {
            let syn::GenericParam::Type(param) = param else {
                continue;
            };
            for attr in &param.attrs {
                if attr.path().is_ident("body") {
                    attr.meta.require_path_only()?;
                    if body.is_some() {
                        return Err(syn::Error::new_spanned(
                            attr,
                            "duplicate body type parameter",
                        ));
                    }
                    body = Some(Self {
                        ident: param.ident.clone(),
                    });
                }
            }
            param.attrs.retain(|attr| !attr.path().is_ident("body"));
        }
        Ok(body)
    }

    pub(super) fn is_in_type(&self, value: &syn::Type) -> bool {
        let mut usage = BodyUse {
            body: &self.ident,
            found: false,
        };
        usage.visit_type(value);
        usage.found
    }

    pub(super) fn bound(
        &self,
        paths: &Paths,
        value: &syn::Type,
        lifetime: &syn::Lifetime,
        marker: &proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        use quote::quote;
        let http = &paths.http;
        if !self.is_in_type(value) {
            return quote!(<#value as #http::payload::response::dispatch::Emit<
                #lifetime, #lifetime, #marker,
            >>::Bound);
        }
        if let syn::Type::Path(path) = value {
            if let Some(segment) = path.path.segments.last() {
                let result = segment.ident == "Result";
                if result || segment.ident == "Either" {
                    if let syn::PathArguments::AngleBracketed(args) = &segment.arguments {
                        let mut types = args.args.iter().filter_map(|argument| match argument {
                            syn::GenericArgument::Type(ty) => Some(ty),
                            _ => None,
                        });
                        if let (Some(left), Some(right), None) =
                            (types.next(), types.next(), types.next())
                        {
                            let left = self.bound(paths, left, lifetime, marker);
                            let error = if result { quote!(()) } else { marker.clone() };
                            let right = self.bound(paths, right, lifetime, &error);
                            return quote!(#http::o3::buffer::resident::bound::Max<#left, #right>);
                        }
                    }
                }
            }
        }
        quote!(#http::o3::buffer::resident::bound::Unbounded)
    }

    pub(super) fn is_in_bound(&self, value: &syn::WherePredicate) -> bool {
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
