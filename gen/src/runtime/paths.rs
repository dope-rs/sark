use std::cell::Cell;

use quote::ToTokens;

use crate::runtime;

/// Admitted generator-owned paths; user syntax is never rewritten.
pub(crate) struct Paths {
    pub(crate) core: Path,
    pub(crate) http: Path,
    pub(crate) json: Path,
    pub(crate) fiber: Path,
    pub(crate) h1: Path,
    pub(crate) h2: Path,
    pub(crate) h3: Path,
    pub(crate) grpc: Path,
}

pub(crate) enum Library {
    Protocol,
    Http,
    Json,
    Fiber,
    H1,
    H2,
    H3,
    Grpc,
}

impl Library {
    fn name(&self) -> &str {
        match self {
            Self::Protocol => "sark or sark-fiber",
            Self::Http => "sark, sark-fiber, or sark-json",
            Self::Json => "sark-json",
            Self::Fiber => "sark-fiber",
            Self::H1 => "sark-h1",
            Self::H2 => "sark-h2",
            Self::H3 => "sark-h3",
            Self::Grpc => "sark-grpc",
        }
    }
}

pub(crate) enum Path {
    Found(proc_macro2::TokenStream),
    Missing { package: Library, used: Cell<bool> },
}

impl Path {
    fn dependency(package: Library, path: Option<syn::Path>) -> Self {
        match path {
            Some(path) => Self::Found(path.into_token_stream()),
            None => Self::Missing {
                package,
                used: Cell::new(false),
            },
        }
    }

    pub(crate) fn require(&self) -> syn::Result<()> {
        match self {
            Self::Found(_) => Ok(()),
            Self::Missing { package, .. } => Err(syn::Error::new(
                proc_macro2::Span::call_site(),
                format!(
                    "generated code requires `{}` as a direct dependency",
                    package.name()
                ),
            )),
        }
    }
}

impl ToTokens for Path {
    fn to_tokens(&self, tokens: &mut proc_macro2::TokenStream) {
        match self {
            Self::Found(path) => path.to_tokens(tokens),
            Self::Missing { used, .. } => {
                used.set(true);
                quote::quote!(::__sark_missing_dependency).to_tokens(tokens);
            }
        }
    }
}

impl Paths {
    pub(crate) fn resolve(need: runtime::Requirement) -> syn::Result<Self> {
        let fiber = runtime::lookup("sark-fiber")?;
        let in_fiber = matches!(fiber, Some(proc_macro_crate::FoundCrate::Itself));
        let fiber = runtime::path("sark-fiber", fiber)?;
        let json = runtime::optional("sark-json")?;
        let h1 = runtime::optional("sark-h1")?;
        let h2 = runtime::optional("sark-h2")?;
        let h3 = runtime::optional("sark-h3")?;
        let grpc = if matches!(need, runtime::Requirement::Fiber(true)) {
            runtime::optional("sark-grpc")?
        } else {
            None
        };
        let (core, http) = if in_fiber {
            (
                Path::Found(quote::quote!(::sark_core)),
                Path::Found(quote::quote!(::sark_http)),
            )
        } else if let Some(root) = runtime::optional("sark")? {
            (
                Path::Found(quote::quote!(#root::core)),
                Path::Found(quote::quote!(#root::http)),
            )
        } else if let Some(root) = &fiber {
            (
                Path::Found(quote::quote!(#root::sark_core)),
                Path::Found(quote::quote!(#root::sark_http)),
            )
        } else {
            (
                Path::dependency(Library::Protocol, None),
                match &json {
                    Some(root) => Path::Found(quote::quote!(#root::sark_http)),
                    None => Path::dependency(Library::Http, None),
                },
            )
        };
        let paths = Self {
            core,
            http,
            fiber: Path::dependency(Library::Fiber, fiber),
            json: Path::dependency(Library::Json, json),
            h1: Path::dependency(Library::H1, h1),
            h2: Path::dependency(Library::H2, h2),
            h3: Path::dependency(Library::H3, h3),
            grpc: Path::dependency(Library::Grpc, grpc),
        };
        match need {
            runtime::Requirement::Portable => paths.core.require()?,
            runtime::Requirement::Fiber(grpc) => {
                paths.fiber.require()?;
                if grpc {
                    paths.h2.require()?;
                    paths.grpc.require()?;
                }
            }
            runtime::Requirement::Json => paths.json.require()?,
            runtime::Requirement::Http => paths.http.require()?,
        }
        Ok(paths)
    }

    pub(crate) fn finish(
        &self,
        tokens: proc_macro2::TokenStream,
    ) -> syn::Result<proc_macro2::TokenStream> {
        for path in [
            &self.core,
            &self.http,
            &self.json,
            &self.fiber,
            &self.h1,
            &self.h2,
            &self.h3,
            &self.grpc,
        ] {
            if let Path::Missing { used, .. } = path
                && used.get()
            {
                path.require()?;
            }
        }
        Ok(tokens)
    }

    pub(crate) fn h1(&self) -> runtime::H1<'_> {
        match self.h1 {
            Path::Found(_) => runtime::H1::Available(None),
            Path::Missing { .. } => runtime::H1::Missing,
        }
    }

    pub(crate) fn h2(&self) -> Option<&Path> {
        match &self.h2 {
            path @ Path::Found(_) => Some(path),
            Path::Missing { .. } => None,
        }
    }

    pub(crate) fn h2_key(&self) -> proc_macro2::TokenStream {
        let core = &self.core;
        let h2 = &self.h2;
        quote::quote!(#core::o3::depot::arena::slab::raw::Packed<#h2::stream::Id, #h2::stream::Issuer>)
    }

    pub(crate) fn h3(&self) -> Option<&Path> {
        match &self.h3 {
            path @ Path::Found(_) => Some(path),
            Path::Missing { .. } => None,
        }
    }
}
