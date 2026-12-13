pub(super) mod paths;

use proc_macro_crate::{self, Error, FoundCrate};
use proc_macro2::Span;

#[derive(Clone, Copy)]
pub(crate) enum Requirement {
    Portable,
    Json,
    Http,
    Fiber(bool),
}

#[derive(Clone, Copy)]
pub(crate) enum H1<'a> {
    Available(Option<&'a proc_macro2::TokenStream>),
    Missing,
}

pub(crate) fn optional(package: &str) -> syn::Result<Option<syn::Path>> {
    path(package, lookup(package)?)
}

fn lookup(package: &str) -> syn::Result<Option<FoundCrate>> {
    match proc_macro_crate::crate_name(package) {
        Ok(found) => Ok(Some(found)),
        Err(Error::CrateNotFound {
            crate_name: reported,
            path,
        }) => {
            if reported == package {
                Ok(None)
            } else {
                Err(syn::Error::new(
                    Span::call_site(),
                    format!(
                        "dependency lookup for `{package}` reported missing `{reported}` in `{}`",
                        path.display(),
                    ),
                ))
            }
        }
        Err(Error::NotFound(path)) => Err(syn::Error::new(
            Span::call_site(),
            format!(
                "cannot inspect `{package}` runtime dependency: no Cargo manifest at `{}`",
                path.display(),
            ),
        )),
        Err(Error::CargoManifestDirNotSet) => Err(syn::Error::new(
            Span::call_site(),
            format!("cannot inspect `{package}` runtime dependency: CARGO_MANIFEST_DIR is absent"),
        )),
        Err(Error::FailedGettingWorkspaceManifestPath) => Err(syn::Error::new(
            Span::call_site(),
            format!(
                "cannot inspect `{package}` runtime dependency: Cargo did not resolve the workspace manifest"
            ),
        )),
        Err(Error::CouldNotRead { path, source }) => Err(syn::Error::new(
            Span::call_site(),
            format!(
                "cannot inspect `{package}` runtime dependency: cannot read `{}`: {source}",
                path.display(),
            ),
        )),
        Err(Error::InvalidToml { source }) => Err(syn::Error::new(
            Span::call_site(),
            format!("cannot inspect `{package}` runtime dependency: invalid manifest: {source}"),
        )),
    }
}

fn path(package: &str, found: Option<FoundCrate>) -> syn::Result<Option<syn::Path>> {
    let name = match found {
        Some(FoundCrate::Itself) => package.replace('-', "_"),
        Some(FoundCrate::Name(name)) => name,
        None => return Ok(None),
    };
    let ident = syn::parse_str::<proc_macro2::Ident>(&name)?;
    Ok(Some(syn::parse_quote!(::#ident)))
}
