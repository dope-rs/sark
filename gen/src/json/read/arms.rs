use crate::json::{self, case, field, read, rules};

/// an enum that is told by a word, in an object in which others stand too
pub(super) struct Arms<'a> {
    pub(super) whole: &'a read::whole::Whole<'a>,
    pub(super) rules: &'a rules::Rules,
    pub(super) own: &'a syn::Generics,
    pub(super) seen: &'a syn::Visibility,
    pub(super) tag: &'a str,
    pub(super) cases: &'a [case::Case<'a>],
}

/// what one arm is read as, and how it becomes the arm
struct Slot {
    kind: proc_macro2::TokenStream,
    slots: proc_macro2::TokenStream,
    blank: proc_macro2::TokenStream,
    value: proc_macro2::TokenStream,
    record: proc_macro2::TokenStream,
}

impl Arms<'_> {
    fn path(&self, at: usize, inner: &proc_macro2::TokenStream) -> proc_macro2::TokenStream {
        let root = self.whole.root;
        let mut path = quote::quote!(#root::json::derive::Arms::Here(#inner));
        for _ in 0..at {
            path = quote::quote!(#root::json::derive::Arms::Next(#path));
        }
        path
    }

    /// the members of an arm as a record of their own
    fn record(&self, at: usize, case: &case::Case<'_>, fields: &[field::Field<'_>]) -> Slot {
        use crate::json::{
            bounds::{defaults, local, reads},
            read::{group::Group, part::Part},
        };
        use quote::format_ident;
        let root = self.whole.root;
        let id = format_ident!("__Arm{}", at);
        let mut args = local(self.own, fields);
        let (head, tail, _) = args.split_for_impl();
        let (names, kinds): (Vec<_>, Vec<_>) =
            fields.iter().map(|field| (field.id, field.ty)).unzip();
        let seen = self.seen;
        let shape = quote::quote!(#seen struct #id #head { #(#names: #kinds,)* });
        let kind = quote::quote!(#id #tail);
        let into = &case.id;
        let value = quote::quote!({
            let #id { #(#names),* } = __item;
            #into { #(#names),* }
        });
        reads(root, &mut args);
        defaults(fields, &mut args);
        let whole = read::whole::Whole {
            root,
            args: &args,
            target: &kind,
        };
        let part = Part {
            root,
            rules: self.rules,
            id: &quote::quote!(#id),
            name: format_ident!("__rest"),
            fields,
        };
        let group = Group {
            part: &part,
            whole: &whole,
        };
        let group = group.write();
        Slot {
            slots: quote::quote!(<#kind as #root::json::derive::Group<'__json>>::Slots),
            blank: quote::quote!(<#kind as #root::json::derive::Group<'__json>>::blank()),
            kind: quote::quote!(<#kind as #root::json::derive::Group<'__json>>),
            value,
            record: quote::quote!(#shape #group),
        }
    }

    fn arm(&self, at: usize, case: &case::Case<'_>) -> Slot {
        let (root, id) = (self.whole.root, &case.id);
        let ty = match &case.arm {
            json::case::Arm::Members(fields) if !fields.is_empty() => {
                return self.record(at, case, fields);
            }
            json::case::Arm::Record(ty) => {
                let group = quote::quote!(<#ty as #root::json::derive::Group<'__json>>);
                return Slot {
                    slots: quote::quote!(#group::Slots),
                    blank: quote::quote!(#group::blank()),
                    kind: group,
                    value: quote::quote!(#id(__item)),
                    record: proc_macro2::TokenStream::new(),
                };
            }
            json::case::Arm::Other(ty) => *ty,
            json::case::Arm::Members(_) => None,
        };
        let (kind, blank, value) = match ty {
            Some(_) => (
                quote::quote!(#root::json::derive::Word<'__json>),
                quote::quote!(__word),
                quote::quote!(#id(::std::convert::From::from(__item.0))),
            ),
            None => (quote::quote!(()), quote::quote!(()), quote::quote!(#id)),
        };
        let group = quote::quote!(<#kind as #root::json::derive::Group<'__json>>);
        Slot {
            slots: quote::quote!(#group::Slots),
            blank,
            kind: group,
            value,
            record: proc_macro2::TokenStream::new(),
        }
    }

    pub(super) fn write(&self) -> proc_macro2::TokenStream {
        use crate::json::read::tell::{keys, tree};
        let (root, tag) = (self.whole.root, self.tag);
        let target = self.whole.target;
        let (head, _, tail) = self.whole.args.split_for_impl();
        let arms = self.cases.iter().enumerate();
        let arms: Vec<_> = arms.map(|(at, case)| self.arm(at, case)).collect();
        let mut slots = quote::quote!(());
        for arm in arms.iter().rev() {
            let kind = &arm.slots;
            slots = quote::quote!(#root::json::derive::Arms<#kind, #slots>);
        }
        let records = arms.iter().map(|arm| &arm.record);
        let counts: Vec<_> = arms.iter().map(|arm| &arm.kind).collect();
        let mut named = proc_macro2::TokenStream::new();
        let mut other =
            quote::quote!(return Err(__from.fail(#root::request::Invalid::Unknown).of(#tag)));
        let mut leaves = Vec::new();
        let mut opens = proc_macro2::TokenStream::new();
        let mut finds = proc_macro2::TokenStream::new();
        let mut members = proc_macro2::TokenStream::new();
        let mut takes = proc_macro2::TokenStream::new();
        for (at, (case, arm)) in self.cases.iter().zip(&arms).enumerate() {
            let slots = self.path(at, &arm.blank);
            let path = self.path(at, &quote::quote!(__slots));
            let (kind, value) = (&arm.kind, &arm.value);
            if matches!(case.arm, json::case::Arm::Other(_)) {
                other = slots;
                case.leaves(&mut leaves, proc_macro2::TokenStream::new());
            } else {
                let names = case.names();
                named.extend(quote::quote!(#(#names)|* => #slots,));
                case.leaves(
                    &mut leaves,
                    quote::quote! {
                        let (__slots, __read) = #kind::ask(&mut *__from, false)?;
                        let __asked = #root::json::derive::Asked {
                            last: __read.last.or(::std::option::Option::Some(#tag)),
                            is_whole: __read.is_whole,
                        };
                        return Ok((::std::option::Option::Some((true, #path)), __asked));
                    },
                );
            }
            opens.extend(quote::quote!(#path => #kind::open(__slots, __from, __last),));
            finds.extend(quote::quote!(#path => #kind::find(__slots, __name).map(|at| at + 1),));
            members.extend(quote::quote!(#path => #kind::member(__slots, __at - 1, __from),));
            takes.extend(quote::quote!(#path => {
                let __item = #kind::take(__slots, __from)?;
                Ok(#value)
            },));
        }
        let named = quote::quote!(match &*__word { #named _ => #other });
        let tree = tree(
            &quote::quote!(#root::json::derive::Steps(&mut *__from)),
            &leaves.iter().collect::<Vec<_>>(),
        );
        let [first, next] = keys(root, &[tag]);
        let last = (0..arms.len()).fold(
            quote::quote!(()),
            |path, _at| quote::quote!(#root::json::derive::Arms::Next(#path)),
        );
        quote::quote! {
            #[allow(unused_variables, unused_mut, unreachable_code, clippy::all)]
            const _: () = {
                #(#records)*

                impl #head #root::json::derive::Group<'__json> for #target #tail {
                    const COUNT: usize = {
                        let mut most = 0;
                        #(if #counts::COUNT > most { most = #counts::COUNT; })*
                        1 + most
                    };

                    type Slots = ::std::option::Option<(bool, #slots)>;

                    fn blank() -> Self::Slots {
                        ::std::option::Option::None
                    }

                    #[inline(always)]
                    fn ask(
                        __from: &mut #root::json::Reader<'__json>, __is_first: bool,
                    ) -> ::std::result::Result<(Self::Slots, #root::json::derive::Asked), #root::json::Error> {
                        let __is_here = if __is_first { #first } else { #next };
                        if !__is_here {
                            let __asked = #root::json::derive::Asked {
                                last: ::std::option::Option::None,
                                is_whole: false,
                            };
                            return Ok((::std::option::Option::None, __asked));
                        }
                        #root::json::derive::Steps(&mut *__from).blanks();
                        #tree
                        let __word = __from.string().map_err(|error| error.of(#tag))?;
                        let __slots = #named;
                        let __asked = #root::json::derive::Asked {
                            last: ::std::option::Option::Some(#tag),
                            is_whole: false,
                        };
                        Ok((::std::option::Option::Some((true, __slots)), __asked))
                    }

                    fn open(
                        __slots: &mut Self::Slots,
                        __from: &#root::json::Reader<'__json>,
                        __last: ::std::option::Option<&'static str>,
                    ) -> ::std::result::Result<(), #root::json::Error> {
                        if __slots.is_none() {
                            let mut __near = __from.clone();
                            let __word = #root::json::derive::Steps(&mut __near).told(__last, #tag)?;
                            *__slots = ::std::option::Option::Some((false, #named));
                        }
                        match __slots {
                            ::std::option::Option::Some((_, __arm)) => match __arm {
                                #opens
                                #last => Ok(()),
                            },
                            ::std::option::Option::None => Ok(()),
                        }
                    }

                    fn find(__slots: &Self::Slots, __name: &str) -> ::std::option::Option<usize> {
                        if __name == #tag {
                            return ::std::option::Option::Some(0);
                        }
                        let (_, __arm) = __slots.as_ref()?;
                        match __arm {
                            #finds
                            #last => ::std::option::Option::None,
                        }
                    }

                    fn member(
                        __slots: &mut Self::Slots, __at: usize, __from: &mut #root::json::Reader<'__json>,
                    ) -> ::std::result::Result<&'static str, #root::json::Error> {
                        let ::std::option::Option::Some((__is_seen, __arm)) = __slots else {
                            return Err(__from.fail(#root::request::Invalid::Unknown));
                        };
                        if __at == 0 {
                            if *__is_seen {
                                return Err(__from.fail(#root::request::Invalid::Twice).of(#tag));
                            }
                            __from.validate().map_err(|error| error.of(#tag))?;
                            *__is_seen = true;
                            return Ok(#tag);
                        }
                        match __arm {
                            #members
                            #last => Err(__from.fail(#root::request::Invalid::Unknown)),
                        }
                    }

                    #[inline(always)]
                    fn take(
                        __slots: Self::Slots, __from: &#root::json::Reader<'__json>,
                    ) -> ::std::result::Result<Self, #root::json::Error> {
                        match __slots {
                            ::std::option::Option::Some((_, __arm)) => match __arm {
                                #takes
                                #last => Err(__from.fail(#root::request::Invalid::Unknown)),
                            },
                            ::std::option::Option::None => {
                                Err(__from.fail(#root::request::Invalid::Missing).of(#tag))
                            }
                        }
                    }
                }
            };
        }
    }
}
