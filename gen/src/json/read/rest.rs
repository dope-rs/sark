use crate::json::read::part;

fn label(at: usize) -> syn::Lifetime {
    use proc_macro2::Span;
    syn::Lifetime::new(&format!("'__s{at}"), Span::call_site())
}

fn chain(
    steps: &[proc_macro2::TokenStream],
    end: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let doors = (0..=steps.len()).map(|at| {
        let door = label(at);
        quote::quote!(#at => break #door,)
    });
    let mut whole = quote::quote!(match __at { #(#doors)* _ => break '__odd });
    for (at, step) in steps.iter().enumerate() {
        let door = label(at);
        whole = quote::quote!(#door: { #whole } #step);
    }
    let last = label(steps.len());
    quote::quote! {
        '__odd: {
            #last: { #whole }
            #end
        }
    }
}

fn note(
    cause: &proc_macro2::TokenStream,
    at: usize,
    key: &str,
    flag: &syn::Ident,
) -> proc_macro2::TokenStream {
    quote::quote! {
        #at => {
            if #flag { return Err(__value.fail(#cause::Twice).of(#key)) }
            __value.validate().map_err(|error| error.of(#key))?;
            #flag = true;
        }
    }
}

pub(super) fn body(part: &part::Part<'_>) -> proc_macro2::TokenStream {
    use crate::json::read::tell::{is_plain, slots, tree};
    use quote::format_ident;
    let (root, rules, fields) = (part.root, part.rules, part.fields);
    let cause = quote::quote!(#root::request::Invalid);
    let slots = slots(fields.len());
    let mut locals = quote::quote!(let (#(mut #slots,)*) = __slots;);
    let mut cases = proc_macro2::TokenStream::new();
    let mut checks = proc_macro2::TokenStream::new();
    let names = fields.iter().map(|field| &field.name);
    let mut names: Vec<_> = names.chain(&rules.check).chain(&rules.tag).collect();
    if let Some(key) = &rules.tag {
        cases.extend(note(&cause, names.len() - 1, key, &format_ident!("__seen")));
    }
    for (i, key) in rules.check.iter().enumerate() {
        let flag = format_ident!("__check{}", i);
        cases.extend(note(&cause, fields.len() + i, key, &flag));
        locals.extend(quote::quote!(let mut #flag = false;));
        checks.extend(quote::quote! {
            if !#flag { return Err(__from.fail(#cause::Missing).of(#key)) }
        });
    }
    let mut steps = Vec::new();
    let count = names.len();
    let mut homes: Vec<_> = (0..count).collect();
    for (i, field) in fields.iter().enumerate() {
        for name in field.more() {
            names.push(name);
            homes.push(i);
        }
        let (slot, key) = (&slots[i], &field.name);
        let read = part.read(field, &quote::quote!(__value), "read");
        let take = quote::quote! {
            if #slot.is_some() { return Err(__value.fail(#cause::Twice).of(#key)) }
            #slot = Some(#read);
        };
        let next = i + 1;
        cases.extend(quote::quote!(#i => { #take __at = #next; }));
        let free = part.free(field);
        let texts = field.names().map(|name| format!(",\"{name}\":"));
        steps.push(quote::quote! {
            if false #(|| __obj.is_next(#key, #texts))* {
                let __value = &mut *__obj.value;
                #take
            } else if #slot.is_some() || !#free {
                break '__odd;
            }
        });
    }
    let build = part.build(&slots);
    let (other, plan) = if rules.strict {
        (
            quote::quote!(return Err(__value.fail(#cause::Unknown))),
            quote::quote!(every),
        )
    } else {
        (quote::quote!(__value.skip()?), quote::quote!(new))
    };
    let wants = quote::quote! {
        const { &#root::json::derive::Names::#plan(const { &#root::json::derive::Table::new([#(#names),*]) }) }
    };
    if names.is_empty() {
        return quote::quote! {
            #locals
            while let Some((_, __value)) = __obj.member(#wants)? { #other }
            let __value = #build;
        };
    }
    let plain = names
        .iter()
        .enumerate()
        .filter(|(_at, name)| is_plain(name));
    let leaves: Vec<_> = plain
        .map(|(at, name)| {
            use crate::json::read::tell::Leaf;
            let at = homes[at];
            let first = names[at];
            Leaf {
                text: format!("\"{name}\":"),
                code: quote::quote!(__obj.note(#first); break '__name #at;),
            }
        })
        .collect();
    let homes = homes.iter().enumerate().skip(count);
    let homes: proc_macro2::TokenStream = homes
        .map(|(at, home)| quote::quote!(#at => #home,))
        .collect();
    let tree = tree(
        &quote::quote!(#root::json::derive::Steps(&mut *__obj.value)),
        &leaves.iter().collect::<Vec<_>>(),
    );
    let chain = part.is_fast().then(|| {
        chain(
            &steps,
            &quote::quote!(if #root::json::derive::Steps(&mut *__obj.value).ends() {
                break '__all;
            }),
        )
    });
    quote::quote! {
        #locals
        '__all: loop {
            if !__obj.more()? { break '__all; }
            let __field = '__name: {
                #tree
                match __obj.find(#wants)? { #homes __found => __found }
            };
            if __field != usize::MAX {
                let __value = &mut *__obj.value;
                match __field {
                    #cases
                    _ => #other,
                }
            }
            #chain
        }
        #checks
        let __value = #build;
    }
}
