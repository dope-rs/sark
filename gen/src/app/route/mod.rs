use crate::runtime::paths::Paths;

mod plan;

pub(super) use plan::Plan;

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Method {
    Get,
    Post,
    Put,
    Patch,
    Delete,
    Head,
    Options,
    Connect,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Seg {
    Literal(Vec<u8>),
    Param,
}

struct Param {
    name: Vec<u8>,
    depth: usize,
}

impl Seg {
    fn parse(path: &syn::LitStr, rest: &str) -> syn::Result<(Vec<Self>, Vec<Param>)> {
        if rest.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let count = rest.split('/').count();
        let mut segments = Vec::with_capacity(count);
        let mut params: Vec<Param> = Vec::new();
        for (depth, segment) in rest.split('/').enumerate() {
            match segment.strip_prefix(':') {
                Some(name) => {
                    Self::parameter(name, path.span())?;
                    if params.iter().any(|prior| prior.name == name.as_bytes()) {
                        return Err(syn::Error::new_spanned(
                            path,
                            format!("duplicate path parameter `{name}`"),
                        ));
                    }
                    segments.push(Self::Param);
                    params.push(Param {
                        name: name.as_bytes().to_vec(),
                        depth,
                    });
                }
                None => segments.push(Self::Literal(segment.as_bytes().to_vec())),
            }
        }
        params.sort_by(|left, right| left.name.cmp(&right.name));
        Ok((segments, params))
    }

    fn parameter(name: &str, span: proc_macro2::Span) -> syn::Result<()> {
        let Some((first, tail)) = name.as_bytes().split_first() else {
            return Err(syn::Error::new(
                span,
                "path parameter names must match `[A-Za-z_][A-Za-z0-9_]*`",
            ));
        };
        if !(first.is_ascii_alphabetic() || *first == b'_')
            || !tail
                .iter()
                .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
        {
            return Err(syn::Error::new(
                span,
                "path parameter names must match `[A-Za-z_][A-Za-z0-9_]*`",
            ));
        }
        if name == "_" || name == "crate" || name == "self" || name == "Self" || name == "super" {
            return Err(syn::Error::new(
                span,
                "a path parameter name must be representable as a Rust field identifier",
            ));
        }
        Ok(())
    }
}

impl Method {
    pub(super) const ALL: [(Self, &str, &str); 8] = [
        (Self::Get, "GET", "Get"),
        (Self::Post, "POST", "Post"),
        (Self::Put, "PUT", "Put"),
        (Self::Patch, "PATCH", "Patch"),
        (Self::Delete, "DELETE", "Delete"),
        (Self::Head, "HEAD", "Head"),
        (Self::Options, "OPTIONS", "Options"),
        (Self::Connect, "CONNECT", "Connect"),
    ];

    pub(super) fn parse(value: &syn::Ident) -> syn::Result<(Self, bool)> {
        let name = value.to_string();
        if name == "WS" {
            return Ok((Self::Get, true));
        }
        for (method, wire, _) in Self::ALL {
            if name == wire {
                return Ok((method, false));
            }
        }
        Err(syn::Error::new_spanned(
            value,
            "unsupported method; use one of GET/POST/PUT/PATCH/DELETE/HEAD/OPTIONS/CONNECT/WS",
        ))
    }

    pub(super) fn lines(span: proc_macro2::Span) -> Vec<(Self, syn::LitByteStr)> {
        Self::ALL
            .into_iter()
            .filter(|(method, _wire, _ident)| *method != Self::Connect)
            .map(|(method, wire, _ident)| {
                (method, syn::LitByteStr::new(format!("{wire} ").as_bytes(), span))
            })
            .collect()
    }

    pub(super) fn key_token(self, paths: &Paths) -> proc_macro2::TokenStream {
        let ns_http = &paths.http;
        let path = syn::Ident::new(Self::ALL[self as usize].2, proc_macro2::Span::call_site());
        quote::quote!(#ns_http::method::Known::#path)
    }

    pub(super) fn response(self, paths: &Paths) -> proc_macro2::TokenStream {
        let http = &paths.http;
        let method = match self {
            Self::Head => quote::quote!(Head),
            Self::Connect => quote::quote!(Connect),
            _ => quote::quote!(Other),
        };
        quote::quote!(#http::payload::response::Method::#method)
    }

    pub(super) fn http_token(self, paths: &Paths) -> proc_macro2::TokenStream {
        let ns_http = &paths.http;
        let path = syn::Ident::new(Self::ALL[self as usize].1, proc_macro2::Span::call_site());
        quote::quote!(#ns_http::method::Method::#path)
    }
}
