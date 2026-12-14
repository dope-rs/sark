use crate::{
    json::{field, scalar},
    runtime::paths::Paths,
    types,
};

pub(in crate::json) struct Names {
    pub(super) sink: syn::Ident,
    pub(super) writer: syn::Ident,
    pub(super) size: syn::Ident,
    item: syn::Ident,
    len: syn::Ident,
    iter: syn::Ident,
    value: syn::Ident,
}

pub(in crate::json) const FRAMED: [&str; 9] = [
    "__W", "__w", "__size", "__e", "__n", "__iter", "value", "__OBJECT", "__FIRST",
];
pub(in crate::json) const LOCALS: [&str; 7] = {
    let [locals @ .., _, _] = FRAMED;
    locals
};

impl From<[syn::Ident; 7]> for Names {
    fn from([sink, writer, size, item, len, iter, value]: [syn::Ident; 7]) -> Self {
        Self {
            sink,
            writer,
            size,
            item,
            len,
            iter,
            value,
        }
    }
}

pub(super) fn object(
    paths: &Paths,
    generics: &syn::Generics,
    target: proc_macro2::TokenStream,
    names: &Names,
    size: proc_macro2::TokenStream,
    write: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let ns_core = &paths.core;
    let (imp, _, bounds) = generics.split_for_impl();
    let sink = &names.sink;
    let writer = &names.writer;
    quote::quote! {
        impl #imp #ns_core::json::writing::TrySize for #target #bounds {
            fn try_size(&self) -> ::core::result::Result<::core::primitive::usize, #ns_core::http::payload::response::exact::Overflow> {
                #size
            }
        }

        impl #imp #ns_core::json::writing::TryEncode for #target #bounds {
            fn try_write<#sink: #ns_core::o3::buffer::write::Init>(
                &self,
                #writer: &mut #sink,
            ) -> ::core::result::Result<(), <#sink as #ns_core::o3::buffer::write::Sink>::Error> {
                #write
            }
        }
    }
}

pub(in crate::json) fn call(
    names: &Names,
    method: proc_macro2::TokenStream,
    value: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let writer = &names.writer;
    quote::quote!(#writer.#method(#value)?;)
}

pub(super) struct Encoding {
    pub(super) len: proc_macro2::TokenStream,
    write: proc_macro2::TokenStream,
    last: Option<proc_macro2::TokenStream>,
}

impl Encoding {
    pub(super) fn try_value(
        paths: &Paths,
        ty: &syn::Type,
        mode: field::FieldMode,
        access: proc_macro2::TokenStream,
        head: &proc_macro2::TokenStream,
        names: &Names,
    ) -> syn::Result<Self> {
        use scalar::{Classified, Scalar};

        let (kind, optional) = if mode.nested {
            (None, false)
        } else {
            let ty = if mode.seq {
                types::View::new(ty).vector().ok_or_else(|| {
                    syn::Error::new_spanned(ty, "#[field(seq)] requires a Vec<T> field")
                })?
            } else {
                ty
            };
            let class = Classified::of(ty)?;
            if mode.seq && class.optional {
                return Err(syn::Error::new_spanned(
                    ty,
                    "sequence field elements cannot be Option<T>",
                ));
            }
            if mode.seq
                && matches!(
                    class.scalar,
                    Scalar::U64 | Scalar::I64 | Scalar::F64 | Scalar::Bool
                )
            {
                return Err(syn::Error::new_spanned(
                    ty,
                    "sequence field element must be a byte string",
                ));
            }
            (Some(class.scalar), class.optional)
        };
        let ns_core = &paths.core;
        let item = &names.item;
        let binding = &names.value;
        let writer = &names.writer;
        let value = if optional {
            quote::quote!(*#binding)
        } else {
            access.clone()
        };
        let input = if optional {
            quote::quote!(#binding)
        } else if mode.seq {
            quote::quote!(#item)
        } else {
            quote::quote!(&#access)
        };
        let len = match kind {
            Some(Scalar::U64 | Scalar::I64 | Scalar::F64) => {
                quote::quote!(#ns_core::json::writing::Size::json_size(#input))
            }
            Some(Scalar::Bool) => quote::quote!(if #value { 4usize } else { 5usize }),
            Some(_) if mode.raw => quote::quote!((#input).len()),
            _ => quote::quote!(#ns_core::json::writing::TrySize::try_size(#input)?),
        };
        let emission = match kind {
            None => Self::new(
                len,
                quote::quote!(#ns_core::json::writing::TryEncode::try_write(#input, #writer)?;),
            ),
            Some(Scalar::U64) => Self::new(len, call(names, quote::quote!(put_u64), value)),
            Some(Scalar::I64) => Self::new(len, call(names, quote::quote!(put_i64), value)),
            Some(Scalar::F64) => Self::new(len, call(names, quote::quote!(put_f64), value)),
            Some(Scalar::Bool) => Self::slice(
                len,
                quote::quote!(if #value { b"true".as_slice() } else { b"false".as_slice() }),
            ),
            Some(Scalar::Shared) if mode.prepared => Self::new(
                len,
                quote::quote! {
                    match #input {
                        #ns_core::json::Frame::Plain(#binding) => #writer.put_plain(#binding)?,
                        #ns_core::json::Frame::Decoded(#binding) => #writer.put_str(#binding)?,
                    }
                },
            ),
            Some(
                Scalar::String | Scalar::Shared | Scalar::Borrowed | Scalar::Bytes | Scalar::Token,
            ) => {
                if mode.raw {
                    Self::slice(len, quote::quote!((#input).as_slice()))
                } else if mode.plain {
                    Self::new(len, call(names, quote::quote!(put_plain), input))
                } else {
                    Self::new(len, call(names, quote::quote!(put_str), input))
                }
            }
        };
        Ok(if mode.seq {
            let project = mode.nested.then(|| {
                quote::quote! {
                    use #ns_core::json::writing::Nested as _;
                    let #item = #ns_core::json::writing::Item(#item);
                    let #item = #item.into_ref();
                }
            });
            emission.sequence(paths, &access, head, project, names)
        } else if optional {
            emission.optional(&access, names)
        } else {
            emission
        })
    }

    pub(super) fn new(len: proc_macro2::TokenStream, write: proc_macro2::TokenStream) -> Self {
        Self {
            len,
            write,
            last: None,
        }
    }

    fn slice(len: proc_macro2::TokenStream, bytes: proc_macro2::TokenStream) -> Self {
        Self {
            len,
            write: proc_macro2::TokenStream::new(),
            last: Some(bytes),
        }
    }

    pub(super) fn finish(
        &self,
        names: &Names,
        next: Option<&proc_macro2::TokenStream>,
    ) -> proc_macro2::TokenStream {
        let suffix = match (self.last.as_ref(), next) {
            (Some(value), Some(literal)) => call(
                names,
                quote::quote!(write_pair),
                quote::quote!(#value, #literal),
            ),
            (Some(bytes), None) | (None, Some(bytes)) => {
                call(names, quote::quote!(write_slice), bytes.clone())
            }
            (None, None) => proc_macro2::TokenStream::new(),
        };
        let write = &self.write;
        quote::quote! { #write #suffix }
    }

    pub(super) fn close(&self, names: &Names, object: &syn::Ident) -> proc_macro2::TokenStream {
        let writer = &names.writer;
        let value = &names.value;
        let write = &self.write;
        let close = match &self.last {
            Some(last) => quote::quote! {
                match (#object, #last) {
                    (true, #value) => #writer.write_pair(#value, b"}"),
                    (false, #value) => #writer.write_slice(#value),
                }?;
            },
            None => quote::quote! { if #object { #writer.write_slice(b"}")?; } },
        };
        quote::quote! { #write #close }
    }

    fn sequence(
        self,
        paths: &Paths,
        access: &proc_macro2::TokenStream,
        head: &proc_macro2::TokenStream,
        project: Option<proc_macro2::TokenStream>,
        names: &Names,
    ) -> Self {
        let ns_core = &paths.core;
        let write = self.finish(names, None);
        let len = self.len;
        let size = &names.len;
        let iter = &names.iter;
        let item = &names.item;
        let open = call(names, quote::quote!(write_pair), quote::quote!(#head, b"["));
        let comma = call(names, quote::quote!(write_slice), quote::quote!(b","));
        let sequence = |sep, element| {
            quote::quote! {
                use ::core::iter::{IntoIterator as _, Iterator as _};
                let mut #iter = #ns_core::json::writing::Item(&#access).into_iter();
                if let ::core::option::Option::Some(mut #item) = #iter.next() {
                    loop {
                        {
                            let #item = #item;
                            #project
                            #element
                        }
                        #item = match #iter.next() {
                            ::core::option::Option::Some(next) => next,
                            ::core::option::Option::None => break,
                        };
                        #sep
                    }
                }
            }
        };
        let measure = sequence(
            quote::quote!(#size = #ns_core::http::payload::response::exact::Overflow::try_add(#size, 1)?;),
            quote::quote!(#size = #ns_core::http::payload::response::exact::Overflow::try_add(#size, #len)?;),
        );
        let emit = sequence(comma, write);
        Self {
            len: quote::quote! {{
                let mut #size = 2usize;
                #measure
                #size
            }},
            write: quote::quote! {{
                #open
                #emit
            }},
            last: Some(quote::quote!(b"]")),
        }
    }

    fn optional(self, access: &proc_macro2::TokenStream, names: &Names) -> Self {
        let write = self.finish(names, None);
        let len = self.len;
        let value = &names.value;
        let null = call(names, quote::quote!(write_slice), quote::quote!(b"null"));
        Self::new(
            quote::quote! {
                match &#access {
                    ::core::option::Option::Some(#value) => #len,
                    ::core::option::Option::None => 4usize,
                }
            },
            quote::quote! {
                match &#access {
                    ::core::option::Option::Some(#value) => { #write }
                    ::core::option::Option::None => { #null }
                }
            },
        )
    }
}
