use crate::json::field;
use std::mem;

pub(in crate::json) fn quoted(text: &str) -> String {
    use std::fmt::Write;
    let mut out = String::from("\"");
    for ch in text.chars() {
        match ch {
            '"' | '\\' => {
                out.push('\\');
                out.push(ch);
            }
            '\0'..='\x1f' => {
                let _ = write!(out, "\\u{:04x}", ch as u32);
            }
            _ => out.push(ch),
        }
    }
    out.push('"');
    out
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Place {
    Members,
    Inner,
    Arm,
    Whole,
}

struct Text<'a> {
    root: &'a proc_macro2::TokenStream,
    close: Option<&'a proc_macro2::TokenStream>,
    text: String,
}

impl Text<'_> {
    fn parts(&mut self, open: Option<&proc_macro2::TokenStream>) -> proc_macro2::TokenStream {
        let (close, text) = (self.close.take(), mem::take(&mut self.text));
        if close.is_none() && open.is_none() && text.is_empty() {
            return quote::quote!(__run);
        }
        let text = joined(self.root, close, &text, open);
        quote::quote!((__run, #text))
    }
}

pub(super) fn joined(
    root: &proc_macro2::TokenStream,
    close: Option<&proc_macro2::TokenStream>,
    text: &str,
    open: Option<&proc_macro2::TokenStream>,
) -> proc_macro2::TokenStream {
    const EDGES: usize = 128;
    const BLOCK: usize = 16;
    let spare = if close.is_none() && open.is_none() {
        1
    } else {
        EDGES
    };
    let size = (text.len() + spare).next_multiple_of(BLOCK);
    let [close, open] = [close, open].map(|kind| match kind {
        Some(kind) => quote::quote!(#kind, _),
        None => quote::quote!((), ()),
    });
    quote::quote! {{
        struct __Piece;
        impl #root::json::derive::Piece for __Piece {
            const TEXT: &'static str = #text;
        }
        #root::json::derive::Join::<__Piece, #close, #open>::text::<#size>()
    }}
}

fn is_led(field: &field::Field<'_>) -> bool {
    const PREFIX: usize = 96;
    !field.is_omit() && !field.is_flat() && field.name.len() <= PREFIX
}

pub(super) fn open(fields: &[field::Field<'_>]) -> String {
    match fields {
        [first, ..] if is_led(first) => format!("{{{}:", quoted(&first.name)),
        _ => "{".to_owned(),
    }
}

pub(super) fn kinds(fields: &[field::Field<'_>]) -> Vec<proc_macro2::TokenStream> {
    let kinds = fields.iter().map(|field| field.ty);
    kinds.map(|ty| quote::quote!(#ty)).collect()
}

fn known(comma: Option<bool>) -> proc_macro2::TokenStream {
    match comma {
        Some(comma) => quote::quote!(#comma),
        None => quote::quote!(__comma),
    }
}

pub(super) fn write<'a>(
    root: &'a proc_macro2::TokenStream,
    fields: &[field::Field<'_>],
    values: &[proc_macro2::TokenStream],
    kinds: &'a [proc_macro2::TokenStream],
    text: String,
    place: Place,
) -> proc_macro2::TokenStream {
    let mut code = quote::quote!(let __run = __head;);
    let mut comma = (place != Place::Members).then_some(place == Place::Arm || text.len() > 1);
    let mut told = place == Place::Inner && fields.first().is_some_and(is_led);
    let mut text = Text {
        root,
        close: None,
        text,
    };
    const RUNS: usize = 16;
    let mut runs = 0;
    for ((field, value), kind) in fields.iter().zip(values).zip(kinds) {
        let omit = field.is_omit();
        if omit || runs == RUNS {
            let parts = text.parts(None);
            code.extend(quote::quote!(__out.run(#parts); let __run = "";));
            runs = 0;
        }
        let before = known(comma);
        let after;
        let emit = if field.is_flat() {
            let parts = text.parts(None);
            after = None;
            quote::quote! {
                let (__run, __comma) = {
                    use #root::json::derive::Members;
                    (#value).members(__out, #parts, #before)
                };
            }
        } else {
            let key = format!("{}:", quoted(&field.name));
            after = Some(true);
            let open = (!omit).then_some(kind);
            let parts = if let Some(comma) = comma {
                if !mem::take(&mut told) {
                    if comma {
                        text.text.push(',');
                    }
                    text.text.push_str(&key);
                }
                text.parts(open)
            } else {
                let bare = joined(root, None, &key, open);
                let key = joined(root, None, &format!(",{key}"), open);
                quote::quote!((__run, (__comma.then_some(#key), (!__comma).then_some(#bare))))
            };
            if omit {
                quote::quote! {
                    let __head = (#parts, #root::json::derive::Open::of(__some));
                    let __run = #root::Encode::field(__some, __out, __head);
                    __out.run((__run, #root::json::derive::Close::of(__some)));
                }
            } else {
                text.close = Some(kind);
                quote::quote!(let __run = #root::Encode::field(#value, __out, #parts);)
            }
        };
        if omit {
            let after = known(after);
            code.extend(quote::quote! {
                let __comma = if let Some(__some) = #value {
                    #emit
                    #after
                } else {
                    #before
                };
            });
            comma = comma.filter(|comma| *comma);
        } else {
            code.extend(emit);
            comma = after;
            runs += 1;
        }
    }
    if place == Place::Whole {
        text.text.push('}');
    }
    let parts = text.parts(None);
    if place == Place::Members {
        let after = known(comma);
        code.extend(quote::quote!((#parts, #after)));
    } else {
        code.extend(parts);
    }
    code
}
