use crate::json::{self, field, read::whole, rules};

pub(super) struct Part<'a> {
    pub(super) root: &'a proc_macro2::TokenStream,
    pub(super) rules: &'a rules::Rules,
    pub(super) id: &'a proc_macro2::TokenStream,
    pub(super) name: syn::Ident,
    pub(super) fields: &'a [field::Field<'a>],
}

fn none() -> proc_macro2::TokenStream {
    quote::quote!(::std::option::Option::None)
}

impl Part<'_> {
    pub(super) fn is_fast(&self) -> bool {
        use crate::json::read::tell::is_plain;
        self.rules.check.is_empty()
            && (self.rules.tag.is_some() || !self.fields.is_empty())
            && self.fields.iter().all(|field| is_plain(&field.name))
    }

    pub(super) fn empty(&self) -> proc_macro2::TokenStream {
        let none = self.fields.iter().map(|_field| none());
        quote::quote!((#(#none,)*))
    }

    pub(super) fn straight(&self) -> proc_macro2::TokenStream {
        let rest = &self.name;
        let tag = &self.rules.tag;
        let seen = tag.as_ref().map(|_tag| quote::quote!(true,));
        let last = match tag {
            Some(tag) => quote::quote!(::std::option::Option::Some(#tag)),
            None => none(),
        };
        let (start, slots) = if self.is_fast() {
            let steps = self.steps();
            let start = quote::quote! {
                let mut __last = #last;
                let __at;
                let __slots = '__other: { #steps };
            };
            (start, quote::quote!(__slots))
        } else {
            (
                quote::quote!(let (__at, __last) = (0, #last);),
                self.empty(),
            )
        };
        quote::quote! {
            #start
            let mut __apart = __from.clone();
            let __value = #rest(&mut __apart, #slots, __at, __last, #seen);
            *__from = __apart;
            return __value;
        }
    }

    fn steps(&self) -> proc_macro2::TokenStream {
        use crate::json::read::tell::slots;
        let (root, count) = (self.root, self.fields.len());
        let slots = slots(count);
        let mut steps = proc_macro2::TokenStream::new();
        for (i, field) in self.fields.iter().enumerate() {
            use crate::json::read::tell::keys;
            let (slot, ty, key) = (&slots[i], field.ty, &field.name);
            let all: Vec<_> = field.names().map(String::as_str).collect();
            let [first, next] = keys(root, &all);
            let start = i == 0 && self.rules.tag.is_none();
            let step = if start { first } else { next };
            let way = if i + 1 == count { "last" } else { "read" };
            let read = self.read(field, &quote::quote!(__from), way);
            let (seen, rest) = (&slots[..i], slots[i..].iter().map(|_slot| none()));
            let leave = quote::quote!({
                __at = #i;
                break '__other (#(#seen,)* #(#rest,)*);
            });
            let other = if start {
                leave
            } else {
                let free = self.free(field);
                quote::quote!(if #free { ::std::option::Option::None } else { #leave })
            };
            steps.extend(quote::quote! {
                let #slot: ::std::option::Option<#ty> = if #step {
                    __last = ::std::option::Option::Some(#key);
                    ::std::option::Option::Some(#read)
                } else {
                    #other
                };
            });
        }
        let build = self.build(&slots);
        quote::quote! {
            #steps
            if !#root::json::derive::Steps(&mut *__from).ends() {
                __at = #count;
                break '__other (#(#slots,)*);
            }
            return Ok(#build);
        }
    }

    pub(super) fn build(&self, slots: &[syn::Ident]) -> proc_macro2::TokenStream {
        let id = self.id;
        let mut words = proc_macro2::TokenStream::new();
        let mut items = proc_macro2::TokenStream::new();
        for (field, slot) in self.fields.iter().zip(slots) {
            let key = field.id;
            if field.is_flat() {
                items.extend(quote::quote!(#key: #slot,));
                continue;
            }
            let value = self.take(field, slot);
            if field.is_word() {
                words.extend(quote::quote!(#value;));
            } else {
                items.extend(quote::quote!(#key: #value,));
            }
        }
        quote::quote!({ #words #id { #items } })
    }

    fn take(&self, field: &field::Field<'_>, slot: &syn::Ident) -> proc_macro2::TokenStream {
        let (root, key, ty) = (self.root, &field.name, field.ty);
        let missing = match field.missing() {
            json::field::Missing::Default => quote::quote!(::std::default::Default::default()),
            json::field::Missing::Never => {
                quote::quote!(return Err(__from.fail(#root::request::Invalid::Missing).of(#key)))
            }
            json::field::Missing::Type => quote::quote! {
                <#ty as #root::Decode<'_, _>>::missing()
                    .map_err(|cause| __from.fail(cause).of(#key))?
            },
        };
        quote::quote!(match #slot { Some(__item) => __item, None => #missing })
    }

    pub(super) fn free(&self, field: &field::Field<'_>) -> proc_macro2::TokenStream {
        let (root, ty) = (self.root, field.ty);
        match field.missing() {
            json::field::Missing::Default => quote::quote!(true),
            json::field::Missing::Never => quote::quote!(false),
            json::field::Missing::Type => {
                quote::quote!(<#ty as #root::Decode<'_, _>>::missing().is_ok())
            }
        }
    }

    pub(super) fn read(
        &self,
        field: &field::Field<'_>,
        from: &proc_macro2::TokenStream,
        way: &str,
    ) -> proc_macro2::TokenStream {
        let (root, key, ty) = (self.root, &field.name, field.ty);
        let read = if field.null {
            use quote::format_ident;
            let way = format_ident!("{way}");
            quote::quote!(#from.#way())
        } else {
            quote::quote!(#from.read().map(::std::option::Option::Some))
        };
        let limit = field.bytes().map(|n| {
            quote::quote! {
                if __item.len() > #n {
                    return Err(#from.fail(#root::request::Invalid::Long).of(#key));
                }
            }
        });
        quote::quote! {{
            let __read: ::std::result::Result<#ty, #root::json::Error> = #read;
            match __read {
                Ok(__item) => {
                    #limit
                    __item
                }
                Err(__error) => return __error.within(#key),
            }
        }}
    }

    pub(super) fn rest(&self, whole: &whole::Whole<'_>) -> proc_macro2::TokenStream {
        use crate::json::read::rest::body;
        let (root, name, target) = (self.root, &self.name, whole.target);
        let kinds = self.fields.iter().map(|field| field.ty);
        let seen = self
            .rules
            .tag
            .as_ref()
            .map(|_tag| quote::quote!(mut __seen: bool,));
        let (head, _, tail) = whole.args.split_for_impl();
        let body = body(self);
        quote::quote! {
            #[inline(never)]
            fn #name #head (
                __outer: &mut #root::json::Reader<'__json>,
                __slots: (#(::std::option::Option<#kinds>,)*),
                mut __at: usize,
                __last: ::std::option::Option<&'static str>,
                #seen
            ) -> ::std::result::Result<#target, #root::json::Error> #tail {
                let mut __near = __outer.clone();
                let __from = &mut __near;
                let mut __obj = #root::json::derive::Steps(__from).again(__last)?;
                #body
                *__outer = __near;
                Ok(__value)
            }
        }
    }
}
