#[derive(Default)]
struct Form {
    name: Option<syn::LitStr>,
    default: Option<syn::Expr>,
    clamp: Option<syn::ExprRange>,
}

impl Form {
    fn read(attrs: &[syn::Attribute], word: &str, field: bool) -> syn::Result<Self> {
        let mut rules = Self::default();
        let mut seen = Vec::new();
        for attr in attrs.iter().filter(|attr| attr.path().is_ident(word)) {
            attr.parse_nested_meta(|meta| {
                use crate::item::once;
                match once(&meta, &mut seen)?.as_str() {
                    "default" => {
                        use syn::Token;
                        rules.default = Some(if meta.input.peek(Token![=]) {
                            meta.value()?.parse()?
                        } else {
                            use syn::parse_quote;
                            parse_quote!(::std::default::Default::default())
                        });
                    }
                    "name" if field => rules.name = Some(meta.value()?.parse()?),
                    "clamp" if field => rules.clamp = Some(meta.value()?.parse()?),
                    _ => {
                        return Err(meta.error(if field {
                            "expected name, default or clamp"
                        } else {
                            "expected default on the struct"
                        }));
                    }
                }
                Ok(())
            })?;
        }
        Ok(rules)
    }
}

pub(super) fn derive(item: syn::DeriveInput, body: bool) -> syn::Result<proc_macro2::TokenStream> {
    use crate::{
        item::{fields, held, lifetime, traits},
        paths,
    };
    use syn::ext::IdentExt as _;
    let root = paths::sark()?;
    let req = quote::quote!(#root::request);
    let traits = traits(&req, quote::quote!());
    let life = lifetime(&item)?;
    let id = &item.ident;
    let (_, args, tail) = item.generics.split_for_impl();
    let word = if body { "form" } else { "query" };
    let base = Form::read(&item.attrs, word, false)?;
    let mut names = Vec::new();
    let mut kinds = Vec::new();
    let mut numbers = quote::quote!(true);
    let mut place = quote::quote!(__slots);
    let mut pairs = proc_macro2::TokenStream::new();
    let mut full = quote::quote!(true);
    let mut cases = proc_macro2::TokenStream::new();
    let mut build = proc_macro2::TokenStream::new();
    let mut checks = proc_macro2::TokenStream::new();
    for (i, field) in fields(&item)?.enumerate() {
        use syn::Error;
        let (key, field) = field?;
        let rules = Form::read(&field.attrs, word, true)?;
        let name = rules
            .name
            .map_or_else(|| key.unraw().to_string(), |name| name.value());
        if names.contains(&name) {
            return Err(Error::new_spanned(key, "duplicate field name"));
        }
        names.push(name.clone());
        let ty = &field.ty;
        let fail = quote::quote!(|cause| #req::Wrong { name: #name, cause });
        let default = rules.default.as_ref().or(base.default.as_ref());
        let mut missing = match default {
            Some(expr) => quote::quote!(#expr),
            None => quote::quote!(<#ty as #req::Param<'_, _>>::missing().map_err(#fail)?),
        };
        let mut check = proc_macro2::TokenStream::new();
        if let Some(range) = &rules.clamp {
            use syn::RangeLimits;
            let (Some(low), RangeLimits::Closed(_), Some(high)) =
                (&range.start, &range.limits, &range.end)
            else {
                return Err(Error::new_spanned(range, "expected clamp = a..=b"));
            };
            checks.extend(quote::quote! {
                const _: () = {
                    let (__low, __high): (#ty, #ty) = (#low, #high);
                    assert!(__low <= __high, "inverted clamp");
                };
            });
            check = quote::quote! {
                if let #root::head::Slot::Good(__item) = &#place.0
                    && !(#range).contains(__item)
                {
                    #place.0 = #root::head::Slot::Wrong(#req::Invalid::Range);
                }
            };
            if let Some(expr) = default {
                if matches!(expr, syn::Expr::Call(_) | syn::Expr::MethodCall(_)) {
                    missing = quote::quote!({
                        let __item: #ty = #expr;
                        if !(#range).contains(&__item) {
                            return Err(#req::Wrong { name: #name, cause: #req::Invalid::Range });
                        }
                        __item
                    });
                } else {
                    checks.extend(quote::quote! {
                        const _: () = {
                            let __item: #ty = #expr;
                            assert!(__item >= #low && __item <= #high, "default outside clamp");
                        };
                    });
                }
            }
        }
        let text = proc_macro2::Literal::byte_string(format!("{name}=").as_bytes());
        pairs.extend(quote::quote! {
            if __source.open(#text).is_ok() {
                <Self as #req::Pairs<#life>>::answer(__slots, #i, __source);
            }
        });
        cases.extend(quote::quote! {
            #i if #place.0.is_free() => {
                #req::By::<#ty>::NEW.read(&mut #place.0, __source);
                #check
            }
        });
        full.extend(quote::quote!(&& !#place.0.is_free()));
        build.extend(quote::quote! {
            #key: match #place.0 {
                #root::head::Slot::Good(__item) => __item,
                #root::head::Slot::Wrong(cause) => return Err(#req::Wrong { name: #name, cause }),
                #root::head::Slot::Free => #missing,
            },
        });
        kinds.push(quote::quote!(#root::head::Slot<#ty>));
        numbers.extend(quote::quote!(&& #req::By::<#ty>::NUMBER));
        place = quote::quote!(#place.1);
    }
    let mut slots = quote::quote!(());
    for kind in kinds.iter().rev() {
        slots = quote::quote!((#kind, #slots));
    }
    let names = names.iter().collect::<Vec<_>>();
    let held = held(&root, !item.generics.params.is_empty());
    let (lines, take) = if body {
        checks.extend(quote::quote! {
            impl<#life> #req::Formed<#life, ()> for #id #args #tail {
                #[inline(always)]
                fn read(
                    __text: &#life [u8], _: &'static str,
                ) -> ::std::result::Result<Self, #req::Wrong> {
                    <Self as #req::Pairs<'_>>::body(__text)
                }
            }
        });
        (
            quote::quote!(
                type Slots = ();
                type Held = #root::head::Own<()>;
            ),
            quote::quote! {
                const BODY: ::std::option::Option<#req::Media> = Some(#req::Media::Form);
                fn take(__req: &#req::Request<#life>, _: ()) -> ::std::result::Result<Self, #root::Refusal> {
                    <Self as #req::Formed<'_, _>>::read(__req.body.get(), "body").map_err(#root::Refusal::Wrong)
                }
            },
        )
    } else {
        (
            quote::quote! {
                const QUERY: #root::head::List = <Self as #req::Pairs<#life>>::NAMES;
                const NUMBERS: bool = <Self as #req::Pairs<#life>>::NUMBERS;
                type Slots = <Self as #req::Pairs<#life>>::Slots;
                #held

                #[inline(always)]
                fn pairs<S: #req::Source<#life>>(__slots: &mut Self::Slots, __source: &mut S) {
                    <Self as #req::Pairs<#life>>::pairs(__slots, __source);
                }

                #[inline(always)]
                fn answer<S: #req::Source<#life>>(
                    __slots: &mut Self::Slots, __at: usize, __source: &mut S,
                ) {
                    <Self as #req::Pairs<#life>>::answer(__slots, __at, __source);
                }

                #[inline(always)]
                fn is_full(__slots: &Self::Slots) -> bool {
                    <Self as #req::Pairs<#life>>::is_full(__slots)
                }
            },
            quote::quote! {
                #[inline(always)]
                fn take(_: &#req::Request<#life>, __slots: Self::Slots)
                    -> ::std::result::Result<Self, #root::Refusal>
                {
                    <Self as #req::Pairs<#life>>::take(__slots).map_err(#root::Refusal::Wrong)
                }
            },
        )
    };
    Ok(quote::quote! {
        #checks
        impl<#life> #req::Pairs<#life> for #id #args #tail {
            const NAMES: #root::head::List = #root::head::List::of(&[#(#names),*]);
            const NUMBERS: bool = {
                #[allow(unused_imports)]
                use #req::Word as _;
                #numbers
            };
            type Slots = #slots;

            #[inline(always)]
            fn pairs<S: #req::Source<#life>>(__slots: &mut Self::Slots, __source: &mut S) {
                #pairs
            }

            #[inline(always)]
            fn answer<S: #req::Source<#life>>(
                __slots: &mut Self::Slots, __at: usize, __source: &mut S,
            ) {
                #[allow(unused_imports)]
                #traits
                match __at {
                    #cases
                    _ => {
                        __source.value();
                    }
                }
            }

            #[inline(always)]
            fn is_full(__slots: &Self::Slots) -> bool {
                #full
            }

            #[inline(always)]
            fn take(__slots: Self::Slots) -> ::std::result::Result<Self, #req::Wrong> {
                Ok(Self { #build })
            }
        }
        impl<#life> #root::head::Fields<#life> for #id #args #tail { #lines }
        impl<#life> #req::Argument<#life> for #id #args #tail { #take }
    })
}
