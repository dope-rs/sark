use std::cell::Cell;

use quote::ToTokens;

use crate::runtime;

/// Admitted generator-owned paths; user syntax is never rewritten.
pub(crate) struct Paths {
    pub(crate) core: proc_macro2::TokenStream,
    pub(crate) fiber: Path,
    pub(crate) h1: Path,
    pub(crate) h2: Path,
    pub(crate) h3: Path,
    pub(crate) grpc: Path,
}

pub(crate) enum Library {
    Core,
    Fiber,
    H1,
    H2,
    H3,
    Grpc,
}

impl Library {
    fn missing(&self) -> syn::Error {
        let name = match self {
            Self::Core => "sark-core, sark, or sark-fiber",
            Self::Fiber => "sark-fiber",
            Self::H1 => "sark-h1",
            Self::H2 => "sark-h2",
            Self::H3 => "sark-h3",
            Self::Grpc => "sark-grpc",
        };
        syn::Error::new(
            proc_macro2::Span::call_site(),
            format!("generated code requires `{name}` as a direct dependency"),
        )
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
            Self::Missing { package, .. } => Err(package.missing()),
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
        let fiber = Path::dependency(Library::Fiber, runtime::optional("sark-fiber")?);
        if matches!(need, runtime::Requirement::Fiber(_)) {
            fiber.require()?;
        }
        let core = if let Some(root) = runtime::optional("sark-core")? {
            root.into_token_stream()
        } else if let Some(root) = runtime::optional("sark")? {
            quote::quote!(#root::core)
        } else if let Path::Found(root) = &fiber {
            quote::quote!(#root::sark_core)
        } else {
            return Err(Library::Core.missing());
        };
        let grpc = if matches!(need, runtime::Requirement::Fiber(true)) {
            runtime::optional("sark-grpc")?
        } else {
            None
        };
        let paths = Self {
            core,
            fiber,
            h1: Path::dependency(Library::H1, runtime::optional("sark-h1")?),
            h2: Path::dependency(Library::H2, runtime::optional("sark-h2")?),
            h3: Path::dependency(Library::H3, runtime::optional("sark-h3")?),
            grpc: Path::dependency(Library::Grpc, grpc),
        };
        if matches!(need, runtime::Requirement::Fiber(true)) {
            paths.h2.require()?;
            paths.grpc.require()?;
        }
        Ok(paths)
    }

    pub(crate) fn finish(
        &self,
        tokens: proc_macro2::TokenStream,
    ) -> syn::Result<proc_macro2::TokenStream> {
        for path in [&self.fiber, &self.h1, &self.h2, &self.h3, &self.grpc] {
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
