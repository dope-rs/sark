use crate::json::{
    field,
    read::{part, tell, whole},
};

/// the members of a record, for an object in which others stand too
pub(super) struct Group<'a> {
    pub(super) part: &'a part::Part<'a>,
    pub(super) whole: &'a whole::Whole<'a>,
}

impl Group<'_> {
    /// the kind of a slot, and the kind of a member that stands for several
    fn kinds(&self) -> Vec<proc_macro2::TokenStream> {
        let root = self.part.root;
        let kinds = self.part.fields.iter().map(|field| {
            let ty = field.ty;
            if field.is_flat() {
                quote::quote!(<#ty as #root::json::derive::Group<'__json>>::Slots)
            } else {
                quote::quote!(::std::option::Option<#ty>)
            }
        });
        kinds.collect()
    }

    /// a slot that nothing has filled
    fn blank(&self, field: &field::Field<'_>) -> proc_macro2::TokenStream {
        let (root, ty) = (self.part.root, field.ty);
        if field.is_flat() {
            quote::quote!(<#ty as #root::json::derive::Group<'__json>>::blank(),)
        } else {
            quote::quote!(::std::option::Option::None,)
        }
    }

    fn ask(&self) -> proc_macro2::TokenStream {
        let (root, fields) = (self.part.root, self.part.fields);
        let slots = tell::slots(fields.len());
        let mut steps = proc_macro2::TokenStream::new();
        for (i, field) in fields.iter().enumerate() {
            use crate::json::read::tell::keys;
            let (slot, ty) = (&slots[i], field.ty);
            let seen = &slots[..i];
            let rest = fields[i + 1..].iter().map(|field| self.blank(field));
            let rest: proc_macro2::TokenStream = rest.collect();
            if field.is_flat() {
                steps.extend(quote::quote! {
                    let (#slot, __read) =
                        <#ty as #root::json::derive::Group<'__json>>::ask(&mut *__from, __is_first)?;
                    __is_first &= __read.last.is_none();
                    __last = __read.last.or(__last);
                    if !__read.is_whole {
                        break '__other (#(#seen,)* #slot, #rest);
                    }
                });
                continue;
            }
            let key = &field.name;
            let all: Vec<_> = field.names().map(String::as_str).collect();
            let [first, next] = keys(root, &all);
            let read = self.part.read(field, &quote::quote!(__from), "read");
            let free = self.part.free(field);
            let leave =
                quote::quote!(break '__other (#(#seen,)* ::std::option::Option::None, #rest));
            steps.extend(quote::quote! {
                let __is_here = if __is_first { #first } else { #next };
                let #slot: ::std::option::Option<#ty> = if __is_here {
                    __is_first = false;
                    __last = ::std::option::Option::Some(#key);
                    ::std::option::Option::Some(#read)
                } else if __is_first || !#free {
                    #leave;
                } else {
                    ::std::option::Option::None
                };
            });
        }
        quote::quote! {
            let mut __last = ::std::option::Option::None;
            let mut __is_whole = false;
            let __slots = '__other: {
                #steps
                __is_whole = true;
                (#(#slots,)*)
            };
            Ok((__slots, #root::json::derive::Asked { last: __last, is_whole: __is_whole }))
        }
    }

    pub(super) fn write(&self) -> proc_macro2::TokenStream {
        let (root, rules) = (self.part.root, self.part.rules);
        let fields = self.part.fields;
        let target = self.whole.target;
        let (head, _, tail) = self.whole.args.split_for_impl();
        let slots = tell::slots(fields.len());
        let kinds = self.kinds();
        let blanks = fields.iter().map(|field| self.blank(field));
        let ask = self.ask();
        let own = fields.iter().filter(|field| !field.is_flat()).count();
        let mut names = proc_macro2::TokenStream::new();
        let mut cases = proc_macro2::TokenStream::new();
        let (mut finds, mut members) = (names.clone(), names.clone());
        let (mut opens, mut takes) = (names.clone(), names.clone());
        let mut count = quote::quote!(#own);
        let mut at = 0usize;
        for (i, field) in fields.iter().enumerate() {
            let (index, slot) = (syn::Index::from(i), &slots[i]);
            let ty = field.ty;
            let group = quote::quote!(<#ty as #root::json::derive::Group<'__json>>);
            if field.is_flat() {
                count.extend(quote::quote!(+ #group::COUNT));
                opens.extend(quote::quote!(#group::open(&mut __slots.#index, __from, __last)?;));
                finds.extend(quote::quote! {
                    if let Some(__found) = #group::find(&__slots.#index, __name) {
                        return Some(__at + __found);
                    }
                    let __at = __at + #group::COUNT;
                });
                members.extend(quote::quote! {
                    if __at < #group::COUNT {
                        return #group::member(&mut __slots.#index, __at, __from);
                    }
                    let __at = __at - #group::COUNT;
                });
                takes.extend(quote::quote!(let #slot = #group::take(__slots.#index, __from)?;));
                continue;
            }
            let (key, all) = (&field.name, field.names());
            let read = self.part.read(field, &quote::quote!(__from), "read");
            names.extend(quote::quote!(#(#all)|* => return Some(#at),));
            cases.extend(quote::quote! {
                #at => {
                    if __slots.#index.is_some() {
                        return Err(__from.fail(#root::request::Invalid::Twice).of(#key));
                    }
                    __slots.#index = Some(#read);
                    return Ok(#key);
                }
            });
            takes.extend(quote::quote!(let #slot = __slots.#index;));
            at += 1;
        }
        let build = self.part.build(&slots);
        let strict = rules.strict;
        let open = (own != fields.len()).then(|| {
            quote::quote! {
                fn open(
                    __slots: &mut Self::Slots,
                    __from: &#root::json::Reader<'__json>,
                    __last: ::std::option::Option<&'static str>,
                ) -> ::std::result::Result<(), #root::json::Error> {
                    #opens
                    Ok(())
                }
            }
        });
        quote::quote! {
            #[allow(unused_variables, unused_mut, unreachable_code, clippy::all)]
            impl #head #root::json::derive::Group<'__json> for #target #tail {
                const COUNT: usize = #count;
                const STRICT: bool = #strict;

                type Slots = (#(#kinds,)*);

                fn blank() -> Self::Slots {
                    (#(#blanks)*)
                }

                #[inline(always)]
                fn ask(
                    __from: &mut #root::json::Reader<'__json>, mut __is_first: bool,
                ) -> ::std::result::Result<(Self::Slots, #root::json::derive::Asked), #root::json::Error> {
                    #ask
                }

                #open

                fn find(__slots: &Self::Slots, __name: &str) -> ::std::option::Option<usize> {
                    match __name { #names _ => {} }
                    let __at = #own;
                    #finds
                    None
                }

                fn member(
                    __slots: &mut Self::Slots, __at: usize, __from: &mut #root::json::Reader<'__json>,
                ) -> ::std::result::Result<&'static str, #root::json::Error> {
                    match __at { #cases _ => {} }
                    let __at = __at - #own;
                    #members
                    Err(__from.fail(#root::request::Invalid::Unknown))
                }

                #[inline(always)]
                fn take(
                    __slots: Self::Slots, __from: &#root::json::Reader<'__json>,
                ) -> ::std::result::Result<Self, #root::json::Error> {
                    #takes
                    Ok(#build)
                }
            }
        }
    }
}
