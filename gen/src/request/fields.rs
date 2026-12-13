use syn::ext::IdentExt as _;

use crate::{macros::tokens::local, request::bodies, runtime::paths::Paths, types};

pub(super) struct Declaration<'a> {
    pub(super) paths: &'a Paths,
    pub(super) vis: &'a syn::Visibility,
    pub(super) schema: &'a syn::Ident,
    pub(super) symbols: &'a types::Generics,
}

struct FieldAttr {
    name: syn::LitStr,
    default: Option<syn::LitStr>,
}

const SOURCES: [&str; 7] = [
    "header",
    "query",
    "path",
    "raw_body",
    "ascii_u64_body",
    "body_len",
    "authority",
];

fn contains(attrs: &[syn::Attribute], name: &str) -> bool {
    attrs.iter().any(|attr| attr.path().is_ident(name))
}

fn has_conflict(attrs: &[syn::Attribute], name: &str) -> bool {
    attrs.iter().any(|attr| {
        SOURCES
            .into_iter()
            .any(|other| other != name && attr.path().is_ident(other))
    })
}

fn parse(attrs: &[syn::Attribute], name: &str) -> syn::Result<Option<FieldAttr>> {
    let mut found = None;
    for attr in attrs {
        use syn::{Expr, Lit, punctuated::Punctuated};
        if !attr.path().is_ident(name) {
            continue;
        }
        if found.is_some() {
            return Err(syn::Error::new_spanned(
                attr,
                format!("a request field may have only one `#[{name}]` attribute"),
            ));
        }
        let args = attr.parse_args_with(Punctuated::<Expr, syn::Token![,]>::parse_terminated)?;
        let Some(first) = args.first() else {
            return Err(syn::Error::new_spanned(
                attr,
                format!("`#[{name}]` requires a string name"),
            ));
        };
        let Expr::Lit(first) = first else {
            return Err(syn::Error::new_spanned(
                first,
                format!("`#[{name}]` name must be a string literal"),
            ));
        };
        let Lit::Str(base) = &first.lit else {
            return Err(syn::Error::new_spanned(
                first,
                format!("`#[{name}]` name must be a string literal"),
            ));
        };
        let mut default = None;
        for expr in args.iter().skip(1) {
            let Expr::Assign(assign) = expr else {
                return Err(syn::Error::new_spanned(
                    expr,
                    format!("`#[{name}]` options after the name must be assignments"),
                ));
            };
            let Expr::Path(option) = assign.left.as_ref() else {
                return Err(syn::Error::new_spanned(
                    assign,
                    format!("`#[{name}]` accepts only `default = \"...\"` after the name"),
                ));
            };
            if !option.path.is_ident("default") {
                return Err(syn::Error::new_spanned(
                    option,
                    format!("unknown `#[{name}]` option; expected `default`"),
                ));
            }
            if default.is_some() {
                return Err(syn::Error::new_spanned(
                    assign,
                    format!("duplicate `#[{name}]` default"),
                ));
            }
            let Expr::Lit(value) = assign.right.as_ref() else {
                return Err(syn::Error::new_spanned(
                    assign,
                    format!("`#[{name}]` default must be a string literal"),
                ));
            };
            let Lit::Str(value) = &value.lit else {
                return Err(syn::Error::new_spanned(
                    value,
                    format!("`#[{name}]` default must be a string literal"),
                ));
            };
            default = Some(value.clone());
        }
        found = Some(FieldAttr {
            name: base.clone(),
            default,
        });
    }
    Ok(found)
}

fn path(attrs: &[syn::Attribute], ident: &syn::Ident) -> syn::Result<Option<String>> {
    let mut found = None;
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("path")) {
        if !matches!(attr.meta, syn::Meta::Path(_)) {
            return Err(syn::Error::new_spanned(
                &attr.meta,
                "`#[path]` does not accept options; the route schema requires this capture",
            ));
        }
        if found.is_some() {
            return Err(syn::Error::new_spanned(
                attr,
                "a request field may have only one `#[path]` attribute",
            ));
        }
        found = Some(ident.unraw().to_string());
    }
    Ok(found)
}

pub(super) struct Field {
    pub(super) ident: syn::Ident,
    pub(super) name: syn::LitStr,
    pub(super) default: Option<syn::LitStr>,
    pub(super) ty: syn::Type,
}

pub(super) struct Path {
    pub(super) ident: syn::Ident,
    pub(super) path: String,
    pub(super) ty: syn::Type,
}

pub(super) struct Fields {
    pub(super) headers: Vec<Field>,
    pub(super) queries: Vec<Field>,
    pub(super) paths: Vec<Path>,
    pub(super) peer: Option<(syn::Ident, syn::Type)>,
    pub(super) init: Vec<proc_macro2::TokenStream>,
    pub(super) body: bodies::Plan,
}

impl Fields {
    pub(super) fn collect(
        body_id: &syn::Ident,
        named: &mut syn::FieldsNamed,
        body: bodies::Plan,
    ) -> syn::Result<Self> {
        named.named.iter().try_for_each(|field| {
            if !contains(&field.attrs, "authority") || has_conflict(&field.attrs, "authority") {
                return Ok(());
            }
            let invalid = || syn::Error::new_spanned(&field.ty, "#[authority] requires Shared");
            let view = types::View::new(&field.ty);
            if view.is_optional() {
                return Err(invalid());
            }
            match view.kind()? {
                types::ValueKind::Bytes => Ok(()),
                _ => Err(invalid()),
            }
        })?;
        let names = ["params", "__sark_authority"].map(local);
        let mut fields = Self {
            headers: Vec::new(),
            queries: Vec::new(),
            paths: Vec::new(),
            peer: None,
            init: Vec::new(),
            body,
        };
        let mut declared = Ok(());
        for field in &mut named.named {
            let sources = SOURCES.map(|name| contains(&field.attrs, name));
            let [_, _, _, raw, numeric, len, auth] = sources;
            let count = sources.into_iter().filter(|value| *value).count();
            let body = count == 1 && (raw || numeric || len);
            let Some(ident) = &field.ident else {
                if body {
                    return Err(syn::Error::new_spanned(field, "named field required"));
                }
                if declared.is_ok() {
                    declared = Err(syn::Error::new(
                        proc_macro2::Span::call_site(),
                        "named field required",
                    ));
                }
                continue;
            };
            if body && declared.is_ok() {
                fields.body = if raw {
                    fields.body.try_raw(body_id, ident.clone(), &mut field.ty)?
                } else if numeric {
                    fields.body.try_u64(ident.clone(), &field.ty)?
                } else {
                    fields.body.try_len(ident.clone(), &field.ty)?
                };
            }
            if declared.is_ok() {
                declared = fields.admit(field, ident, count, auth, &names);
            }
        }
        declared?;
        fields.paths.sort_by(|a, b| a.path.cmp(&b.path));
        for (slot, [left, right]) in fields.paths.array_windows::<2>().enumerate() {
            if left.path == right.path {
                return Err(syn::Error::new_spanned(
                    &right.ident,
                    format!(
                        "duplicate request path parameter name `{}` at slot {slot}",
                        right.path
                    ),
                ));
            }
        }

        Ok(fields)
    }

    fn admit(
        &mut self,
        field: &syn::Field,
        ident: &syn::Ident,
        count: usize,
        auth: bool,
        [params, peer]: &[syn::Ident; 2],
    ) -> syn::Result<()> {
        if ident.unraw() == "body" {
            return Err(syn::Error::new_spanned(
                ident,
                "#[sark_gen::request] reserves field name `body`",
            ));
        }
        let header = parse(&field.attrs, "header")?;
        let query = parse(&field.attrs, "query")?;
        let path = path(&field.attrs, ident)?;
        let view = types::View::new(&field.ty);
        if types::View::new(view.value()).is_named("Qualities")
            && (!view.is_optional()
                || header.as_ref().is_none_or(|header| {
                    !header.name.value().eq_ignore_ascii_case("accept-encoding")
                        || header.default.is_some()
                }))
        {
            return Err(syn::Error::new_spanned(
                field,
                "use Option<Qualities> on an accept-encoding header without a default",
            ));
        }
        if count > 1 {
            return Err(syn::Error::new_spanned(
                field,
                "request field must have exactly one request source attribute",
            ));
        }
        let is_hdr = header.is_some();
        if let Some(FieldAttr { name, default }) = header.or(query) {
            let (fields, kind) = if is_hdr {
                (&mut self.headers, "header")
            } else {
                (&mut self.queries, "query")
            };
            if !fields.is_empty() {
                let value = name.value();
                let is_dup = if is_hdr {
                    fields
                        .iter()
                        .any(|field| field.name.value().eq_ignore_ascii_case(&value))
                } else {
                    fields.iter().any(|field| field.name.value() == value)
                };
                if is_dup {
                    return Err(syn::Error::new_spanned(
                        &name,
                        format!("duplicate request {kind} name"),
                    ));
                }
            }
            fields.push(Field {
                ident: ident.clone(),
                name,
                default,
                ty: field.ty.clone(),
            });
        } else if let Some(path) = path {
            self.paths.push(Path {
                ident: ident.clone(),
                path,
                ty: field.ty.clone(),
            });
            self.init.push(quote::quote!(#ident: #params.#ident));
        } else if auth {
            if let Some((_, first)) = &self.peer {
                let mut error = syn::Error::new_spanned(
                    field,
                    "request can contain only one #[authority] field",
                );
                error.combine(syn::Error::new_spanned(
                    first,
                    "first #[authority] field declared here",
                ));
                return Err(error);
            }
            self.peer = Some((ident.clone(), field.ty.clone()));
            self.init.push(quote::quote!(#ident: #peer));
        } else if count == 0 {
            return Err(syn::Error::new_spanned(
                field,
                "#[sark_gen::request] fields require a request source attribute",
            ));
        }
        Ok(())
    }

    pub(super) fn commit(attrs: &mut Vec<syn::Attribute>, named: &mut syn::FieldsNamed) {
        attrs.retain(|attr| !attr.path().is_ident("json_body"));
        for field in &mut named.named {
            field
                .attrs
                .retain(|attr| !SOURCES.into_iter().any(|name| attr.path().is_ident(name)));
        }
    }
}
