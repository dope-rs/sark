use crate::json::{self, case, field};

fn record(
    root: &proc_macro2::TokenStream,
    id: &proc_macro2::TokenStream,
    fields: &[field::Field<'_>],
    head: proc_macro2::TokenStream,
    prefix: String,
    place: json::write::text::Place,
) -> proc_macro2::TokenStream {
    use crate::json::{
        read::tell::slots,
        write::text::{self, kinds},
    };
    let names = fields.iter().map(|field| field.id);
    let values = slots(fields.len());
    let slots: Vec<_> = values.iter().map(|value| quote::quote!(#value)).collect();
    let body = text::write(root, fields, &slots, &kinds(fields), prefix, place);
    quote::quote!(#id { #(#names: #values,)* } => {
        let __head = #head;
        let __run = { #body };
        __out.run(__run);
    })
}

pub(super) fn members(
    root: &proc_macro2::TokenStream,
    tag: &str,
    cases: &[case::Case<'_>],
) -> proc_macro2::TokenStream {
    let mut arms = proc_macro2::TokenStream::new();
    let key = format!("{}:", json::write::text::quoted(tag));
    for case in cases {
        let id = &case.id;
        let text = if matches!(case.arm, json::case::Arm::Other(Some(_))) {
            json::write::text::joined(root, None, &key, None)
        } else {
            let text = format!("{key}{}", json::write::text::quoted(&case.name));
            json::write::text::joined(root, None, &text, None)
        };
        let front = quote::quote!((__head, (__comma.then_some(","), #text)));
        arms.extend(match &case.arm {
            json::case::Arm::Other(Some(_)) => quote::quote!(#id(__word) => {
                __out.run(#front);
                __out.string(::std::convert::AsRef::<str>::as_ref(__word));
            }),
            json::case::Arm::Record(_) => quote::quote!(#id(__some) => {
                use #root::json::derive::Members;
                let (__run, _) = __some.members(__out, #front, true);
                __out.run(__run);
            }),
            json::case::Arm::Other(None) => quote::quote!(#id => __out.run(#front),),
            json::case::Arm::Members(fields) => record(
                root,
                id,
                fields,
                front,
                String::new(),
                json::write::text::Place::Arm,
            ),
        });
    }
    quote::quote!(match self { #arms } ("", true))
}

pub(super) fn write(
    root: &proc_macro2::TokenStream,
    tag: Option<&str>,
    cases: &[case::Case<'_>],
) -> proc_macro2::TokenStream {
    let mut arms = proc_macro2::TokenStream::new();
    for case in cases {
        let id = &case.id;
        let name = json::write::text::quoted(&case.name);
        if let json::case::Arm::Other(Some(_)) = &case.arm {
            let text = quote::quote!(::std::convert::AsRef::<str>::as_ref(__word));
            let code = if let Some(tag) = tag {
                let open = format!("{{{}:", json::write::text::quoted(tag));
                quote::quote!(__out.raw(#open); __out.string(#text); __out.raw("}"))
            } else {
                quote::quote!(__out.string(#text))
            };
            arms.extend(quote::quote!(#id(__word) => { #code }));
        } else if let Some(tag) = tag {
            let prefix = format!("{{{}:{name}", json::write::text::quoted(tag));
            let fields = match &case.arm {
                json::case::Arm::Members(fields) => fields.as_slice(),
                json::case::Arm::Record(_) => {
                    let text = json::write::text::joined(root, None, &prefix, None);
                    arms.extend(quote::quote! {
                        #id(__some) => {
                            use #root::json::derive::Members;
                            let (__run, _) = __some.members(__out, #text, true);
                            __out.run((__run, "}"));
                        }
                    });
                    continue;
                }
                json::case::Arm::Other(_) => &[],
            };
            let head = quote::quote!("");
            arms.extend(record(
                root,
                id,
                fields,
                head,
                prefix,
                json::write::text::Place::Whole,
            ));
        } else {
            arms.extend(quote::quote!(#id => __out.raw(#name),));
        }
    }
    quote::quote!(match self { #arms })
}
