use crate::{
    json::scalar::{Classified, Scalar},
    runtime::paths::Paths,
    types::View,
};

#[derive(Clone, Copy, Default)]
pub(super) struct FieldMode {
    pub(super) raw: bool,
    pub(super) plain: bool,
    pub(super) prepared: bool,
    pub(super) nested: bool,
    pub(super) seq: bool,
    pub(super) flatten: bool,
}

#[derive(Clone, Copy)]
pub(super) enum Projection<'a> {
    Task(&'a syn::Lifetime),
    Request,
}

impl FieldMode {
    pub(super) fn from_field(
        field: &syn::Field,
        plain: bool,
    ) -> syn::Result<(Self, Option<String>)> {
        let mut mode = Self {
            plain,
            ..Self::default()
        };
        let mut name = None;
        for attr in &field.attrs {
            if attr.path().is_ident("raw") {
                mode.raw = true;
            } else if attr.path().is_ident("plain") {
                mode.plain = true;
            } else if attr.path().is_ident("field") {
                attr.parse_nested_meta(|meta| {
                    let key = &meta.path;
                    if key.is_ident("raw") {
                        mode.raw = true;
                    } else if key.is_ident("plain") {
                        mode.plain = true;
                    } else if key.is_ident("prepared") {
                        mode.prepared = true;
                    } else if key.is_ident("nested") {
                        mode.nested = true;
                    } else if key.is_ident("seq") {
                        mode.seq = true;
                    } else if key.is_ident("flatten") {
                        mode.flatten = true;
                    } else if key.is_ident("name") {
                        let input = meta.value()?;
                        if input.peek(syn::Token![#]) {
                            return Err(input.error(
                                "#[field(name = ...)] expects an unadorned string literal",
                            ));
                        }
                        name = Some(input.parse::<syn::LitStr>()?.value());
                    } else {
                        return Err(meta
                            .error("expected raw, plain, prepared, nested, seq, flatten or name"));
                    }
                    Ok(())
                })?;
            }
        }
        if mode.prepared {
            let view = View::new(&field.ty);
            if mode.raw
                || mode.plain
                || mode.nested
                || mode.flatten
                || !View::new(view.vector().unwrap_or(view.value())).is_named("Shared")
            {
                return Err(syn::Error::new_spanned(
                    field,
                    "`prepared` requires decoded Shared strings",
                ));
            }
        }
        if mode.flatten && (mode.raw || mode.plain || mode.nested || mode.seq || name.is_some()) {
            return Err(syn::Error::new_spanned(
                field,
                "`flatten` cannot be combined with other field modes or a wire name",
            ));
        }
        Ok((mode, name))
    }

    pub(super) fn project(
        self,
        paths: &Paths,
        ty: &syn::Type,
        target: Projection<'_>,
    ) -> syn::Result<syn::Type> {
        let core = &paths.core;
        let view = View::new(ty);
        let inner = if self.seq || self.nested {
            None
        } else {
            view.option()
        };
        let item = if self.seq {
            view.vector().ok_or_else(|| {
                syn::Error::new_spanned(ty, "#[field(seq)] requires a Vec<T> field")
            })?
        } else {
            inner.unwrap_or(ty)
        };
        let mapped = match target {
            Projection::Task(life) if self.nested => {
                syn::parse_quote!(<#item as #core::json::segment::IntoRequest>::Request<#life>)
            }
            Projection::Request if self.nested => {
                syn::parse_quote!(<#item as #core::json::parsing::Request>::View<'req>)
            }
            _ if !View::new(item).is_named("Shared") => item.clone(),
            Projection::Task(life) => syn::parse_quote!(#core::request::Bytes<#life>),
            Projection::Request if self.raw || self.plain => {
                syn::parse_quote!(&'req [::core::primitive::u8])
            }
            Projection::Request => syn::parse_quote!(#core::json::Bytes<'req>),
        };
        Ok(if self.seq {
            syn::parse_quote!(::std::vec::Vec<#mapped>)
        } else if inner.is_some() {
            syn::parse_quote!(::core::option::Option<#mapped>)
        } else {
            mapped
        })
    }
}

/// Preserves the admitted byte domain in the generated public field.
pub(super) fn proof_type(paths: &Paths, ty: &syn::Type, mode: FieldMode) -> syn::Result<syn::Type> {
    let ns_core = &paths.core;
    let view = View::new(ty);
    if mode.nested || mode.flatten {
        return Ok(ty.clone());
    }
    if mode.seq {
        let elem = view
            .vector()
            .ok_or_else(|| syn::Error::new_spanned(ty, "sequence requires Vec"))?;
        let elem = proof_type(paths, elem, FieldMode { seq: false, ..mode })?;
        return Ok(syn::parse_quote!(::std::vec::Vec<#elem>));
    }
    if let Some(inner) = view.option() {
        let inner = proof_type(paths, inner, mode)?;
        return Ok(syn::parse_quote!(::core::option::Option<#inner>));
    }
    match Classified::of(ty)?.scalar {
        Scalar::Shared if mode.prepared => Ok(syn::parse_quote!(#ns_core::json::Frame<#ty>)),
        Scalar::String if !mode.raw && !mode.plain => Ok(ty.clone()),
        Scalar::String | Scalar::Shared | Scalar::Bytes | Scalar::Borrowed | Scalar::Token => {
            Ok(if mode.raw {
                syn::parse_quote!(#ns_core::json::Raw<#ty>)
            } else if mode.plain {
                syn::parse_quote!(#ns_core::json::Plain<#ty>)
            } else {
                syn::parse_quote!(#ns_core::json::Text<#ty>)
            })
        }
        _ => Ok(ty.clone()),
    }
}
