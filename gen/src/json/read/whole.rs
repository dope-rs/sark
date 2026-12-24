use crate::json::{self, case, read::tell, rules};

pub(super) struct Whole<'a> {
    pub(super) root: &'a proc_macro2::TokenStream,
    pub(super) args: &'a syn::Generics,
    pub(super) target: &'a proc_macro2::TokenStream,
}

impl Whole<'_> {
    fn aside(
        &self,
        more: &proc_macro2::TokenStream,
        body: &proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        let (root, target) = (self.root, self.target);
        let (head, _, tail) = self.args.split_for_impl();
        let name = quote::format_ident!("__rest");
        quote::quote! {
            #[inline(never)]
            fn #name #head (
                __from: &mut #root::json::Reader<'__json>, #more
            ) -> ::std::result::Result<#target, #root::json::Error> #tail {
                #body
            }
        }
    }

    pub(super) fn words(&self, cases: &[case::Case<'_>]) -> proc_macro2::TokenStream {
        let root = self.root;
        let mut leaves = Vec::new();
        for case in cases {
            let id = &case.id;
            case.leaves(&mut leaves, quote::quote!(return Ok(#id);));
        }
        let tree = tell::tree(
            &quote::quote!(#root::json::derive::Steps(&mut *__from)),
            &leaves.iter().collect::<Vec<_>>(),
        );
        let arms = cases.iter().map(|case| {
            let (id, names) = (&case.id, case.names());
            match &case.arm {
                json::case::Arm::Other(_) => quote::quote!(),
                _ => quote::quote!(#(#names)|* => Ok(#id),),
            }
        });
        let other = cases.iter().find_map(|case| {
            let id = &case.id;
            match &case.arm {
                json::case::Arm::Other(None) => Some(quote::quote!(Ok(#id))),
                json::case::Arm::Other(Some(_)) => {
                    Some(quote::quote!(Ok(#id(::std::convert::From::from(__word)))))
                }
                _ => None,
            }
        });
        let other = other
            .unwrap_or_else(|| quote::quote!(Err(__from.fail(#root::request::Invalid::Unknown))));
        let rest = self.aside(
            &quote::quote!(),
            &quote::quote! {
                let __word = __from.string()?;
                match &*__word {
                    #(#arms)*
                    _ => #other,
                }
            },
        );
        quote::quote! {
            #rest
            #root::json::derive::Steps(&mut *__from).blanks();
            #tree
            let mut __apart = __from.clone();
            let __value = __rest(&mut __apart);
            *__from = __apart;
            __value
        }
    }

    fn tag(
        &self,
        tag: &str,
        seen: proc_macro2::TokenStream,
        strict: bool,
    ) -> proc_macro2::TokenStream {
        let root = self.root;
        quote::quote!(#root::json::derive::Tag { name: #tag, is_seen: #seen, is_strict: #strict })
    }

    pub(super) fn tagged(
        &self,
        rules: &rules::Rules,
        tag: &str,
        cases: &[case::Case<'_>],
    ) -> proc_macro2::TokenStream {
        let (root, strict) = (self.root, rules.strict);
        let mut leaves = Vec::new();
        let mut rests = proc_macro2::TokenStream::new();
        let mut calls = proc_macro2::TokenStream::new();
        let mut other = quote::quote!(Err(__from.fail(#root::request::Invalid::Unknown)));
        for (at, case) in cases.iter().enumerate() {
            use crate::json::read::part::Part;
            let (id, names) = (&case.id, case.names());
            let part = Part {
                root,
                rules,
                id,
                name: quote::format_ident!("__rest{}", at),
                fields: match &case.arm {
                    json::case::Arm::Members(fields) => fields,
                    _ => &[],
                },
            };
            let code = match &case.arm {
                json::case::Arm::Record(ty) => {
                    let seen = self.tag(tag, quote::quote!(true), strict);
                    quote::quote! {
                        return <#ty as #root::json::derive::Group<'__json>>::arm(&mut *__from, #seen).map(#id);
                    }
                }
                _ => part.straight(),
            };
            case.leaves(&mut leaves, code);
            let call = match &case.arm {
                json::case::Arm::Members(_) => {
                    rests.extend(part.rest(self));
                    let (name, slots) = (&part.name, part.empty());
                    quote::quote!(#name(__from, #slots, 0, __last, __seen))
                }
                json::case::Arm::Record(ty) => {
                    let word = self.tag(tag, quote::quote!(__seen), strict);
                    quote::quote! {
                        <#ty as #root::json::derive::Group<'__json>>::rest(
                            __from, <#ty as #root::json::derive::Group<'__json>>::blank(), __last, Some(#word),
                        ).map(#id)
                    }
                }
                json::case::Arm::Other(ty) => {
                    let value = match ty {
                        None => quote::quote!(#id),
                        Some(_) => quote::quote!(#id(::std::convert::From::from(__word))),
                    };
                    let word = self.tag(tag, quote::quote!(__seen), false);
                    other = quote::quote! {{
                        <() as #root::json::derive::Group<'__json>>::rest(__from, (), __last, Some(#word))?;
                        Ok(#value)
                    }};
                    continue;
                }
            };
            calls.extend(quote::quote!(#(#names)|* => #call,));
        }
        let tree = tell::tree(
            &quote::quote!(#root::json::derive::Steps(&mut *__from)),
            &leaves.iter().collect::<Vec<_>>(),
        );
        let rest = self.aside(&quote::quote!(__is_open: bool), &quote::quote! {
            let (__word, __seen) = if __is_open {
                (__from.string().map_err(|error| error.of(#tag))?, true)
            } else {
                #root::json::derive::Steps(&mut *__from)
                    .tag(const { &#root::json::derive::Names::every(const { &#root::json::derive::Table::new([#tag]) }) })
                    .map_err(|error| error.of(#tag))?
            };
            let __last = __seen.then_some(#tag);
            match &*__word {
                #calls
                _ => #other,
            }
        });
        use crate::json::read::tell::is_plain;
        let open = if is_plain(tag) {
            let text = format!("{{\"{tag}\":");
            quote::quote!(#root::json::derive::Steps(&mut *__from).is_first(#text))
        } else {
            quote::quote!(false)
        };
        quote::quote! {
            #rests
            #rest
            let __is_open = #open;
            if __is_open {
                #root::json::derive::Steps(&mut *__from).blanks();
                #tree
            }
            let mut __apart = __from.clone();
            let __value = __rest(&mut __apart, __is_open);
            *__from = __apart;
            __value
        }
    }
}
