/// how a kind of field lies in a message
struct Kind {
    /// what reads it out of `Fields` and what makes a `Field` of it
    name: proc_macro2::Ident,
    /// its value out of what was read, `value`
    value: proc_macro2::TokenStream,
    /// what is written of its value, `one`
    text: proc_macro2::TokenStream,
    /// is `one` the value of a field that did not come
    blank: proc_macro2::TokenStream,
}

/// may a field be left out
enum Need {
    /// if it has the value of a field that did not come
    Plain,
    Optional,
    Required,
}

/// a field that comes once
pub(super) struct Single {
    pub(super) number: u32,
    /// it did not come and is not nothing
    pub(super) is_odd: bool,
    place: syn::Member,
    kind: Kind,
    need: Need,
}

impl Kind {
    /// none for all that prost reads and writes itself
    fn new(kind: &str) -> Option<Self> {
        let (value, text) = match kind {
            "bool" => (quote::quote!(value != 0), quote::quote!(u64::from(*one))),
            "int32" => (
                quote::quote!(value as i32),
                quote::quote!(*one as i64 as u64),
            ),
            "int64" => (quote::quote!(value as i64), quote::quote!(*one as u64)),
            "uint32" => (quote::quote!(value as u32), quote::quote!(u64::from(*one))),
            "uint64" => (quote::quote!(value), quote::quote!(*one)),
            "sint32" => (
                quote::quote!((value as u32 >> 1) as i32 ^ -(value as i32 & 1)),
                quote::quote!(u64::from((*one << 1 ^ *one >> 31) as u32)),
            ),
            "sint64" => (
                quote::quote!((value >> 1) as i64 ^ -(value as i64 & 1)),
                quote::quote!((*one << 1 ^ *one >> 63) as u64),
            ),
            "fixed32" => return Some(Self::fixed("four", "u32")),
            "sfixed32" => return Some(Self::fixed("four", "i32")),
            "float" => return Some(Self::fixed("four", "f32")),
            "fixed64" => return Some(Self::fixed("eight", "u64")),
            "sfixed64" => return Some(Self::fixed("eight", "i64")),
            "double" => return Some(Self::fixed("eight", "f64")),
            "string" => return Some(Self::part("text", quote::quote!(value.to_owned()))),
            "bytes" => return Some(Self::part("part", quote::quote!(value.to_vec()))),
            _ => return None,
        };
        let blank = if kind == "bool" {
            quote::quote!(!*one)
        } else {
            quote::quote!(*one == 0)
        };
        Some(Self {
            name: quote::format_ident!("number"),
            value,
            text,
            blank,
        })
    }

    fn fixed(size: &str, number: &str) -> Self {
        let number = quote::format_ident!("{number}");
        Self {
            name: quote::format_ident!("{size}"),
            value: quote::quote!(#number::from_le_bytes(value)),
            text: quote::quote!(one.to_le_bytes()),
            blank: quote::quote!(*one == #number::default()),
        }
    }

    fn part(name: &str, value: proc_macro2::TokenStream) -> Self {
        Self {
            name: quote::format_ident!("{name}"),
            value,
            text: quote::quote!(one),
            blank: quote::quote!(one.is_empty()),
        }
    }
}

impl Single {
    /// none for all that prost reads and writes itself
    pub(super) fn new(at: usize, field: &syn::Field) -> syn::Result<Option<Self>> {
        let (mut number, mut kind, mut is_one) = (None, None, true);
        let (mut need, mut is_odd) = (Need::Plain, false);
        let attrs = field.attrs.iter();
        for attr in attrs.filter(|attr| attr.path().is_ident("prost")) {
            attr.parse_nested_meta(|meta| {
                use syn::Token;
                let name = meta.path.require_ident()?.to_string();
                let mut text = None;
                if meta.input.peek(Token![=]) {
                    use syn::LitStr;
                    text = Some(meta.value()?.parse::<LitStr>()?);
                }
                match (name.as_str(), &text) {
                    ("optional", _) => need = Need::Optional,
                    ("required", _) => need = Need::Required,
                    ("default", _) => is_odd = true,
                    ("tag", Some(tag)) => {
                        use syn::LitInt;
                        number = Some(tag.parse::<LitInt>()?.base10_parse()?);
                    }
                    ("enumeration", Some(_)) => kind = Kind::new("int32"),
                    ("bytes", Some(text)) if text.value() != "vec" => is_one = false,
                    (one, _) => {
                        kind = Kind::new(one);
                        is_one &= kind.is_some();
                    }
                }
                Ok(())
            })?;
        }
        let place = match &field.ident {
            Some(name) => name.clone().into(),
            None => at.into(),
        };
        let known = if is_one { number.zip(kind) } else { None };
        Ok(known.map(|(number, kind)| Self {
            number,
            is_odd,
            place,
            kind,
            need,
        }))
    }

    pub(super) fn read(&self) -> proc_macro2::TokenStream {
        let Kind { name, value, .. } = &self.kind;
        let (number, place) = (self.number, &self.place);
        quote::quote! {
            if let Some(value) = fields.#name::<#number>() {
                self.#place = (#value).into();
            }
        }
    }

    pub(super) fn write(&self, grpc: &proc_macro2::TokenStream) -> proc_macro2::TokenStream {
        let Kind {
            name, text, blank, ..
        } = &self.kind;
        let (number, place) = (self.number, &self.place);
        let field = quote::quote!(#grpc::Field::#name::<#number>(#text));
        match self.need {
            Need::Plain => quote::quote! {{
                let one = &self.#place;
                if #blank { #grpc::Field::NONE } else { #field }
            }},
            Need::Optional => quote::quote! {
                match &self.#place {
                    ::std::option::Option::Some(one) => #field,
                    ::std::option::Option::None => #grpc::Field::NONE,
                }
            },
            Need::Required => quote::quote! {{
                let one = &self.#place;
                #field
            }},
        }
    }
}
