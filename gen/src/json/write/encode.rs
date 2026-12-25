use crate::json::{self, field, rules, write::text};

fn value(field: &field::Field<'_>) -> proc_macro2::TokenStream {
    let (id, ty) = (field.id, field.ty);
    if field.is_word() {
        quote::quote!(&<#ty>::NEW)
    } else {
        quote::quote!(&self.#id)
    }
}

/// how long these are: the constant that none is under, what a value is not under, and about so much
fn sums(
    root: &proc_macro2::TokenStream,
    fields: &[field::Field<'_>],
) -> [proc_macro2::TokenStream; 3] {
    let mut sums = [quote::quote!(1), quote::quote!(1), quote::quote!(1)];
    for field in fields.iter().filter(|field| !field.is_omit()) {
        let (value, ty) = (value(field), field.ty);
        let more = if field.is_flat() {
            quote::quote!(.saturating_sub(1))
        } else {
            let name = text::quoted(&field.name).len() + 2;
            quote::quote!(+ #name)
        };
        let [constant, least, guess] = &mut sums;
        constant.extend(quote::quote!(+ <#ty as #root::Encode<_>>::LEAST #more));
        least.extend(quote::quote!(+ #root::Encode::least(#value) #more));
        guess.extend(quote::quote!(+ #root::Encode::guess(#value) #more));
    }
    sums
}

fn members(
    root: &proc_macro2::TokenStream,
    target: &proc_macro2::TokenStream,
    args: &syn::Generics,
    used: &proc_macro2::TokenStream,
    body: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let (head, _, tail) = args.split_for_impl();
    quote::quote! {
        impl #head #root::json::derive::Members for #target #tail {
            #[inline(always)]
            fn members<'__s, __P: #root::json::derive::Phrase>(
                &'__s self, __out: &mut #root::json::Writer<'_>, __head: __P, __comma: bool
            ) -> (impl #root::json::derive::Phrase + use<#used __P>, bool) {
                #body
            }
        }
    }
}

fn record(
    root: &proc_macro2::TokenStream,
    target: &proc_macro2::TokenStream,
    args: &syn::Generics,
    used: &proc_macro2::TokenStream,
    fields: &[field::Field<'_>],
    extra: &mut proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    use crate::json::write::text::Place;
    let values: Vec<_> = fields.iter().map(value).collect();
    let kinds = text::kinds(fields);
    let body = text::write(root, fields, &values, &kinds, String::new(), Place::Members);
    *extra = members(root, target, args, used, body);
    let place = Place::Inner;
    if fields.iter().any(|field| !field.is_sure()) {
        return text::write(root, fields, &values, &kinds, String::new(), place);
    }
    let mut shape = args.clone();
    shape.params.insert(0, syn::parse_quote!('__s));
    let mut types = Vec::new();
    let mut kinds = Vec::new();
    let mut paths = Vec::new();
    let mut slots = Vec::new();
    for i in 0..fields.len() {
        use quote::format_ident;
        let ty = format_ident!("__F{}", i);
        let kind = format_ident!("__M{}", i);
        shape
            .params
            .push(syn::parse_quote!(#ty: #root::Encode<#kind>));
        shape.params.push(syn::parse_quote!(#kind));
        paths.push(quote::quote!(#ty));
        types.push(ty);
        kinds.push(kind);
        let index = syn::Index::from(i);
        slots.push(quote::quote!(__fields.#index));
    }
    let (head, _, tail) = shape.split_for_impl();
    let open = text::open(fields);
    let names = fields
        .iter()
        .map(|field| text::quoted(&field.name).len() + 2);
    let names: usize = names.sum();
    let body = text::write(root, fields, &slots, &paths, String::new(), place);
    extra.extend(quote::quote! {
        impl #head #root::json::derive::Shape<(#(&'__s #types,)*), (#(#kinds,)*)> for #target #tail {
            const OPEN: &'static str = #open;
            const LEAST: usize = 1 + #names #(+ <#types as #root::Encode<#kinds>>::LEAST)*;

            #[inline(always)]
            fn field<__P: #root::json::derive::Phrase>(
                __fields: (#(&'__s #types,)*), __out: &mut #root::json::Writer<'_>, __head: __P
            ) -> impl #root::json::derive::Phrase + use<#used #(#types,)* #(#kinds,)* __P> {
                #body
            }
        }
    });
    quote::quote! {
        <Self as #root::json::derive::Shape<_, _>>::field((#(#values,)*), __out, __head)
    }
}

fn methods(
    root: &proc_macro2::TokenStream,
    used: &proc_macro2::TokenStream,
    open: proc_macro2::TokenStream,
    close: proc_macro2::TokenStream,
    [constant, least, guess]: [proc_macro2::TokenStream; 3],
    code: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    quote::quote! {
        const OPEN: &'static str = #open;
        const CLOSE: &'static str = #close;
        const LEAST: usize = #constant;

        #[inline(always)]
        fn least(&self) -> usize {
            #least
        }

        #[inline(always)]
        fn guess(&self) -> usize {
            #guess
        }

        #[inline(always)]
        fn encode(&self, __out: &mut #root::json::Writer<'_>) {
            let __run = #root::Encode::field(self, __out, #root::json::derive::Open::of(self));
            __out.run((__run, #root::json::derive::Close::of(self)));
        }

        #[inline(always)]
        fn field<'__s, __P: #root::json::derive::Phrase>(
            &'__s self, __out: &mut #root::json::Writer<'_>, __head: __P
        ) -> impl #root::json::derive::Phrase + use<#used __P> {
            #code
        }
    }
}

pub(in crate::json) fn write(
    item: &syn::DeriveInput,
    root: &proc_macro2::TokenStream,
    target: &proc_macro2::TokenStream,
    rules: &rules::Rules,
    shape: json::Shape<'_>,
    beside: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    use crate::json::bounds::used;
    let mut args = item.generics.clone();
    for ty in args.type_params_mut() {
        ty.bounds.push(syn::parse_quote!(#root::Encode));
    }
    let used = used(&item.generics);
    let mut extra = proc_macro2::TokenStream::new();
    let code = match shape {
        json::Shape::One(ty) => {
            let kind = quote::quote!(<#ty as #root::Encode<_>>);
            methods(
                root,
                &used,
                quote::quote!(#kind::OPEN),
                quote::quote!(#kind::CLOSE),
                [
                    quote::quote!(#kind::LEAST),
                    quote::quote!(#root::Encode::least(&self.0)),
                    quote::quote!(#root::Encode::guess(&self.0)),
                ],
                quote::quote!(#root::Encode::field(&self.0, __out, __head)),
            )
        }
        json::Shape::Record(fields) => {
            use crate::json::bounds::flattens;
            let group = quote::quote!(#root::json::derive::Members);
            flattens(&group, &fields, &item.generics, &mut args);
            let open = text::open(&fields);
            methods(
                root,
                &used,
                quote::quote!(#open),
                quote::quote!("}"),
                sums(root, &fields),
                record(root, target, &args, &used, &fields, &mut extra),
            )
        }
        json::Shape::Cases(cases) => {
            use crate::json::write::variants;
            if let Some(tag) = &rules.tag {
                let body = variants::members(root, tag, &cases);
                extra = members(root, target, &args, &used, body);
            }
            let code = variants::write(root, rules.tag.as_deref(), &cases);
            quote::quote! {
                fn encode(&self, __out: &mut #root::json::Writer<'_>) {
                    #code
                }
            }
        }
    };
    let own = answers(root, target, (&args, target));
    let mut lent = args.clone();
    lent.params.insert(0, syn::parse_quote!('__lent));
    let lent = answers(root, target, (&lent, &quote::quote!(&'__lent #target)));
    let (head, _, tail) = args.split_for_impl();
    quote::quote! {
        #beside
        #extra
        impl #head #root::Encode for #target #tail {
            #code
        }
        #own
        #lent
    }
}

/// a value of this type is a body and an answer, and so is a reference to one
fn answers(
    root: &proc_macro2::TokenStream,
    value: &proc_macro2::TokenStream,
    (args, target): (&syn::Generics, &proc_macro2::TokenStream),
) -> proc_macro2::TokenStream {
    let (head, _, tail) = args.split_for_impl();
    quote::quote! {
        impl #head #root::reply::Body for #target #tail {
            const MEDIA: &'static #root::reply::Media = &#root::reply::JSON;

            #[inline(always)]
            fn write(
                self, __out: &mut #root::reply::Sheet<'_>, __head: impl #root::json::derive::Phrase
            ) -> #root::Result<()> {
                let __value: &#value = &self;
                __out.json(__value, __head)
            }

            #[inline(always)]
            fn least(&self) -> usize {
                let __value: &#value = self;
                #root::Encode::least(__value)
            }

            #[inline(always)]
            fn guess(&self) -> usize {
                let __value: &#value = self;
                #root::Encode::guess(__value)
            }
        }
        impl #head #root::Response for #target #tail {
            fn send<__C: #root::reply::Carrier, __H: #root::reply::Headers>(
                self, __out: #root::reply::Out<'_, __C, __H>
            ) -> #root::reply::Sent {
                let __value: &#value = &self;
                __out.json(__value)
            }
        }
    }
}
