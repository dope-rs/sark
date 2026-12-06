use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::LitByteStr;

use crate::{macros::tokens, runtime::paths::Paths};

pub(super) struct Plan<'a> {
    pub(super) mode: &'a mode::Mode,
    pub(super) fields: Vec<JsonField>,
}

pub(super) struct JsonField {
    pub(super) ident: syn::Ident,
    pub(super) bind: syn::Ident,
    pub(super) ty: syn::Type,
    pub(super) vis: syn::Visibility,
    pub(super) name: String,
    pub(super) mode: field::FieldMode,
}

struct Emission {
    lengths: Vec<TokenStream>,
    writes: Vec<TokenStream>,
}

impl Emission {
    fn size(&self, paths: &Paths, size: &syn::Ident, base: TokenStream) -> TokenStream {
        let ns_http = &paths.http;
        let lengths = &self.lengths;
        quote! {
            let mut #size = #base;
            #( #size = #ns_http::payload::response::exact::Overflow::try_add(#size, #lengths)?; )*
            ::core::result::Result::Ok(#size)
        }
    }

    fn write(&self, paths: &Paths) -> TokenStream {
        let ns_json = &paths.json;
        let writes = &self.writes;
        quote! {
            use #ns_json::writing::Write as _;
            #( #writes )*
            ::core::result::Result::Ok(())
        }
    }
}

impl Plan<'_> {
    pub(super) fn locals(&self, paths: &Paths) -> syn::Result<Vec<proc_macro2::TokenStream>> {
        if matches!(self.mode.kind, mode::JsonKind::Ordered) {
            return Ok(Vec::new());
        }
        self.fields
            .iter()
            .map(|field| {
                let bind = &field.bind;
                let ty = field::proof_type(paths, &field.ty, field.mode)?;
                Ok(quote::quote!(let mut #bind: ::core::option::Option<#ty> = ::core::option::Option::None;))
            })
            .collect()
    }

    pub(super) fn match_arms(&self, paths: &Paths) -> syn::Result<Vec<proc_macro2::TokenStream>> {
        let ns_json = &paths.json;
        let [v_raw, v_idx, v_depth] = ["__raw", "__idx", "__depth"].map(tokens::local);
        let [v_name, v_hand] = ["__name", "__handled"].map(tokens::local);
        use crate::types::lengths::LengthArms;
        let entries = self
            .fields
            .iter()
            .map(|field| {
                let bind = &field.bind;
                let lit = LitByteStr::new(field.name.as_bytes(), Span::call_site());
                let decode = sources::expr(paths, &field.ty, field.mode)?;
                Ok((
                    field.name.len(),
                    quote::quote! {
                        if !#v_hand && #v_name.is_equal(#lit) {
                            if #bind.is_none() {
                                #bind = ::core::option::Option::Some(#decode);
                            } else {
                                #ns_json::input::Input::skip_depth(#v_raw, &mut #v_idx, #v_depth)?;
                            }
                            #v_hand = true;
                        }
                    },
                ))
            })
            .collect::<syn::Result<Vec<_>>>()?;
        Ok(LengthArms::collect(entries).emit())
    }

    pub(super) fn finals(&self, paths: &Paths) -> Vec<proc_macro2::TokenStream> {
        let ns_json = &paths.json;
        self.fields
            .iter()
            .map(|field| {
                let ident = &field.ident;
                let bind = &field.bind;
                if matches!(self.mode.kind, mode::JsonKind::Ordered) {
                    quote::quote!(#ident: #bind)
                } else if types::View::new(&field.ty).is_optional() {
                    quote::quote!(#ident: #bind.flatten())
                } else {
                    let name = &field.name;
                    quote::quote! {
                        #ident: #bind
                            .ok_or_else(|| {
                                #ns_json::parsing::Error::Missing(#name)
                            })?
                    }
                }
            })
            .collect()
    }

    pub(super) fn ordered(&self, paths: &Paths) -> syn::Result<Vec<proc_macro2::TokenStream>> {
        let ns_json = &paths.json;
        let [v_raw, v_idx] = ["__raw", "__idx"].map(tokens::local);
        self.fields
            .iter()
            .enumerate()
            .map(|(idx, field)| {
                let bind = &field.bind;
                let name = LitByteStr::new(field.name.as_bytes(), Span::call_site());
                let first = idx == 0;
                let ty = field::proof_type(paths, &field.ty, field.mode)?;
                let decode = sources::expr(paths, &field.ty, field.mode)?;
                Ok(quote::quote! {
                    #ns_json::input::Input::expect_prop(#v_raw, &mut #v_idx, #first, #name)?;
                    let #bind: #ty = #decode;
                })
            })
            .collect()
    }

    pub(super) fn borrowed(&self, paths: &Paths) -> proc_macro2::TokenStream {
        let ns_json = &paths.json;
        let [v_raw, v_view] = ["__raw", "__view"].map(tokens::local);
        if self.fields.iter().any(|field| {
            field.mode.nested
                || field.mode.seq
                || types::View::new(types::View::new(&field.ty).value()).is_named("Shared")
        }) {
            return proc_macro2::TokenStream::new();
        }
        let fields = self.fields.iter().map(|field| {
            let ident = &field.ident;
            quote::quote!(#ident: #v_view.#ident)
        });
        quote::quote! {
            fn decode_ref<'__a>(#v_raw: &'__a [::core::primitive::u8]) ->
                ::core::result::Result<Self, #ns_json::parsing::Error<'__a>> {
                let #v_view = <Self as #ns_json::parsing::Request>::decode(#v_raw)?;
                ::core::result::Result::Ok(Self { #(#fields,)* })
            }
        }
    }

    pub(super) fn decode_body(&self, paths: &Paths) -> syn::Result<proc_macro2::TokenStream> {
        let ns_json = &paths.json;
        let [v_raw, v_idx, v_depth] = ["__raw", "__idx", "__depth"].map(tokens::local);
        let [v_name, v_hand] = ["__name", "__handled"].map(tokens::local);
        let body = match self.mode.kind {
            mode::JsonKind::Ordered => {
                let steps = self.ordered(paths)?;
                quote::quote! {
                    #(
                        #steps
                    )*
                    #ns_json::input::Input::ws(#v_raw, &mut #v_idx);
                    #ns_json::input::Input::expect_byte(#v_raw, &mut #v_idx, b'}')?;
                }
            }
            mode::JsonKind::Unordered => {
                let arms = self.match_arms(paths)?;
                quote::quote! {
                    #ns_json::input::Input::ws(#v_raw, &mut #v_idx);
                    if #ns_json::input::Input::take_byte(#v_raw, &mut #v_idx, b'}')
                        == #ns_json::input::Taken::No
                    {
                        loop {
                            let #v_name = #ns_json::input::Input::name(#v_raw, &mut #v_idx)?;
                            #ns_json::input::Input::ws(#v_raw, &mut #v_idx);
                            #ns_json::input::Input::expect_byte(#v_raw, &mut #v_idx, b':')?;
                            #ns_json::input::Input::ws(#v_raw, &mut #v_idx);
                            let mut #v_hand = false;
                            match #v_name.len() {
                                #( #arms )*
                                _ => {}
                            }
                            if !#v_hand {
                                #ns_json::input::Input::skip_depth(#v_raw, &mut #v_idx, #v_depth)?;
                            }
                            #ns_json::input::Input::ws(#v_raw, &mut #v_idx);
                            if #ns_json::input::Input::take_byte(#v_raw, &mut #v_idx, b',')
                                == #ns_json::input::Taken::Yes
                            {
                                #ns_json::input::Input::ws(#v_raw, &mut #v_idx);
                                continue;
                            }
                            #ns_json::input::Input::expect_byte(#v_raw, &mut #v_idx, b'}')?;
                            break;
                        }
                    }
                }
            }
        };
        Ok(body)
    }
}

use crate::{
    json::{field, mode, sources},
    types,
};

pub(super) mod encoding;

#[derive(Clone, Copy)]
enum Scope<'a> {
    Object,
    Framed {
        object: &'a syn::Ident,
        first: &'a syn::Ident,
    },
}

impl Plan<'_> {
    pub(in crate::json) fn object(
        &self,
        paths: &Paths,
        generics: &syn::Generics,
        target: TokenStream,
        names: &encoding::Names,
    ) -> syn::Result<TokenStream> {
        let fields = self.encoding(paths, Scope::Object, names)?;
        let base = if fields.lengths.is_empty() {
            2usize
        } else {
            1usize
        };
        Ok(encoding::object(
            paths,
            generics,
            target,
            names,
            fields.size(paths, &names.size, quote!(#base)),
            fields.write(paths),
        ))
    }

    pub(in crate::json) fn members(
        &self,
        paths: &Paths,
        st: &syn::ItemStruct,
        names: &encoding::Names,
        [object, first]: [&syn::Ident; 2],
    ) -> syn::Result<TokenStream> {
        let ns_json = &paths.json;
        let ns_http = &paths.http;
        let sink = &names.sink;
        let writer = &names.writer;
        let fields = self.encoding(paths, Scope::Framed { object, first }, names)?;
        let name = &st.ident;
        let (imp, ty, bounds) = st.generics.split_for_impl();
        let size = fields.size(
            paths,
            &names.size,
            quote!(::core::primitive::usize::from(#object)),
        );
        let write = fields.write(paths);
        let full = encoding::object(
            paths,
            &st.generics,
            quote!(#name #ty),
            names,
            quote!(#ns_json::writing::Members::fields_size::<true>(self)),
            quote!(#ns_json::writing::Members::write_fields::<_, true, true>(self, #writer)),
        );
        Ok(quote! {
            impl #imp #ns_json::writing::Members for #name #ty #bounds {
                fn fields_size<const #object: ::core::primitive::bool>(&self) -> ::core::result::Result<::core::primitive::usize, #ns_http::payload::response::exact::Overflow> {
                    #size
                }

                fn write_fields<#sink: #ns_json::o3::buffer::write::Sink, const #object: ::core::primitive::bool, const #first: ::core::primitive::bool>(
                    &self,
                    #writer: &mut #sink,
                ) -> ::core::result::Result<(), <#sink as #ns_json::o3::buffer::write::Sink>::Error> {
                    #write
                }
            }

            #full
        })
    }

    fn encoding(
        &self,
        paths: &Paths,
        scope: Scope<'_>,
        names: &encoding::Names,
    ) -> syn::Result<Emission> {
        let mut lengths = Vec::with_capacity(self.fields.len());
        let mut writes = Vec::with_capacity(self.fields.len() + 1);
        let mut previous: Option<encoding::Encoding> = None;
        for (index, field) in self.fields.iter().enumerate() {
            let (head, emission) = if field.mode.flatten {
                field.members(paths, index, scope, names)
            } else {
                field.encoding(paths, index, scope, names)?
            };
            if let Some(emission) = previous.replace(emission) {
                writes.push(emission.finish(names, head.as_ref()));
                lengths.push(emission.len);
            } else if let Some(head) = head {
                writes.push(encoding::call(names, quote!(write_slice), head));
            }
        }
        if let Some(emission) = previous {
            writes.push(match scope {
                Scope::Object => emission.finish(names, Some(&quote!(b"}"))),
                Scope::Framed { object, .. } => emission.close(names, object),
            });
            lengths.push(emission.len);
        } else {
            writes.push(encoding::call(
                names,
                quote!(write_pair),
                quote!(b"{", b"}"),
            ));
        }
        Ok(Emission { lengths, writes })
    }
}

impl JsonField {
    fn head(&self, prefix: &[u8]) -> LitByteStr {
        let mut bytes = Vec::with_capacity(self.name.len() + 4);
        bytes.extend_from_slice(prefix);
        bytes.push(b'"');
        for byte in self.name.bytes() {
            match byte {
                b'"' | b'\\' => bytes.extend_from_slice(&[b'\\', byte]),
                0..=0x1f => {
                    const HEX: &[u8; 16] = b"0123456789abcdef";
                    bytes.extend_from_slice(b"\\u00");
                    bytes.push(HEX[usize::from(byte >> 4)]);
                    bytes.push(HEX[usize::from(byte & 0xf)]);
                }
                _ => bytes.push(byte),
            }
        }
        bytes.extend_from_slice(b"\":");
        LitByteStr::new(&bytes, Span::call_site())
    }

    fn encoding(
        &self,
        paths: &Paths,
        index: usize,
        scope: Scope<'_>,
        names: &encoding::Names,
    ) -> syn::Result<(Option<TokenStream>, encoding::Encoding)> {
        let ns_http = &paths.http;
        let head = self.head(if index == 0 { b"{" } else { b"," });
        let len = head.value().len();
        let (head, head_len) = if let (0, Scope::Framed { object, first }) = (index, scope) {
            let comma = self.head(b",");
            (
                quote!(if #object { #head.as_slice() } else if #first { &#comma[1..] } else { #comma.as_slice() }),
                quote!(#len - ::core::primitive::usize::from(!#object)),
            )
        } else {
            (quote!(#head), quote!(#len))
        };
        let ident = &self.ident;
        let mut value =
            encoding::Encoding::try_value(paths, &self.ty, self.mode, quote!(self.#ident), names)?;
        let len = value.len;
        value.len = quote!(#ns_http::payload::response::exact::Overflow::try_add(#head_len, #len)?);
        Ok((Some(head), value))
    }

    fn members(
        &self,
        paths: &Paths,
        index: usize,
        scope: Scope<'_>,
        names: &encoding::Names,
    ) -> (Option<TokenStream>, encoding::Encoding) {
        let ns_json = &paths.json;
        let ns_http = &paths.http;
        let ident = &self.ident;
        let writer = &names.writer;
        let members = |first: TokenStream| quote!(#ns_json::writing::Members::write_fields::<_, false, #first>(&self.#ident, #writer)?;);
        let (head, write, extra) = match (index, scope) {
            (0, Scope::Object) => (Some(quote!(b"{")), members(quote!(true)), quote!(1usize)),
            (0, Scope::Framed { object, first }) => {
                let only = members(quote!(true));
                let more = members(quote!(false));
                (
                    None,
                    quote! {
                        if #object { #writer.write_slice(b"{")?; }
                        if #object || #first { #only } else { #more }
                    },
                    quote!(::core::primitive::usize::from(#object)),
                )
            }
            _ => (None, members(quote!(false)), quote!(1usize)),
        };
        let value = encoding::Encoding::new(
            quote!(#ns_http::payload::response::exact::Overflow::try_add(
                #extra,
                #ns_json::writing::Members::fields_size::<false>(&self.#ident)?,
            )?),
            write,
        );
        (head, value)
    }
}
