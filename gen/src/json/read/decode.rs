use crate::json::{self, rules};

pub(in crate::json) fn write(
    item: &syn::DeriveInput,
    root: &proc_macro2::TokenStream,
    target: &proc_macro2::TokenStream,
    rules: &rules::Rules,
    shape: json::Shape<'_>,
    mut beside: proc_macro2::TokenStream,
) -> syn::Result<proc_macro2::TokenStream> {
    use crate::json::{
        bounds::{defaults, reads},
        read::whole::Whole,
    };
    use syn::Error;
    let mut args = item.generics.clone();
    reads(root, &mut args);
    let mut extra = quote::quote!(
        const INLINE: bool = true;
    );
    let code = match shape {
        json::Shape::One(_) => quote::quote!(__from.read().map(Self)),
        json::Shape::Record(fields) => {
            use crate::json::{bounds::flattens, read::part::Part};
            use quote::format_ident;
            let id = &item.ident;
            defaults(&fields, &mut args);
            let group = quote::quote!(#root::json::derive::Group<'__json>);
            flattens(&group, &fields, &item.generics, &mut args);
            let whole = Whole {
                root,
                args: &args,
                target,
            };
            let part = Part {
                root,
                rules,
                id: &quote::quote!(#id),
                name: format_ident!("__rest"),
                fields: &fields,
            };
            let flat = fields.iter().any(|field| field.is_flat());
            if rules.check.is_empty() {
                use crate::json::read::group::Group;
                beside.extend(
                    Group {
                        part: &part,
                        whole: &whole,
                    }
                    .write(),
                );
            } else if flat {
                return Err(Error::new_spanned(
                    id,
                    "flatten and validate exclude each other",
                ));
            }
            if flat {
                quote::quote!(<Self as #root::json::derive::Group<'__json>>::record(__from))
            } else {
                let (rest, steps) = (part.rest(&whole), part.straight());
                quote::quote!(#rest #steps)
            }
        }
        json::Shape::Cases(cases) => {
            for case in &cases {
                use crate::json::case::Arm;
                if let Arm::Members(fields) = &case.arm {
                    if let Some(field) = fields.iter().find(|field| field.is_flat()) {
                        return Err(Error::new_spanned(
                            field.id,
                            "flatten in an arm is read from a record of its own, `Arm(Record)`",
                        ));
                    }
                    defaults(fields, &mut args);
                }
            }
            let whole = Whole {
                root,
                args: &args,
                target,
            };
            if let Some(tag) = &rules.tag {
                use crate::json::read::arms::Arms;
                let arms = Arms {
                    whole: &whole,
                    rules,
                    own: &item.generics,
                    seen: &item.vis,
                    tag,
                    cases: &cases,
                };
                extra = proc_macro2::TokenStream::new();
                beside = arms.write();
                whole.tagged(rules, tag, &cases)
            } else {
                whole.words(&cases)
            }
        }
    };
    let (head, _, tail) = args.split_for_impl();
    let inline = (!extra.is_empty()).then(|| quote::quote!(#[inline(always)]));
    Ok(quote::quote! {
        impl #head #root::Decode<'__json> for #target #tail {
            #extra

            #inline
            fn decode(__from: &mut #root::json::Reader<'__json>) -> ::std::result::Result<Self, #root::json::Error> {
                #code
            }
        }
        #beside
        impl #head #root::head::Fields<'__json> for #target #tail {
            type Slots = ();
            type Held = #root::head::Own<()>;
        }
        impl #head #root::request::Argument<'__json> for #target #tail {
            const BODY: ::std::option::Option<#root::request::Media> = Some(#root::request::Media::Json);
            fn take(__req: &#root::request::Request<'__json>, _: ()) -> ::std::result::Result<Self, #root::Refusal> {
                #root::json::Reader::parse(__req.body.get()).map_err(#root::Refusal::from)
            }
        }
    })
}
