/// how the names of a type are spelled in JSON
#[derive(Clone, Copy, Default)]
pub(super) enum Style {
    #[default]
    Rust,
    Snake,
    Shout,
    Kebab,
    Train,
    Camel,
    Pascal,
    Lower,
    Upper,
}

impl Style {
    pub(super) fn read(text: &syn::LitStr) -> syn::Result<Self> {
        Ok(match text.value().as_str() {
            "snake_case" => Self::Snake,
            "SCREAMING_SNAKE_CASE" => Self::Shout,
            "kebab-case" => Self::Kebab,
            "SCREAMING-KEBAB-CASE" => Self::Train,
            "camelCase" => Self::Camel,
            "PascalCase" => Self::Pascal,
            "lowercase" => Self::Lower,
            "UPPERCASE" => Self::Upper,
            _ => {
                use syn::Error;
                return Err(Error::new_spanned(
                    text,
                    "expected \"snake_case\", \"camelCase\", \"kebab-case\", \"PascalCase\", \
                     \"lowercase\", \"UPPERCASE\", \"SCREAMING_SNAKE_CASE\" or \
                     \"SCREAMING-KEBAB-CASE\"",
                ));
            }
        })
    }

    pub(super) fn spell(self, id: &syn::Ident) -> String {
        use syn::ext::IdentExt as _;
        let text = id.unraw().to_string();
        match self {
            Self::Rust => text,
            Self::Lower => text.to_lowercase(),
            Self::Upper => text.to_uppercase(),
            Self::Snake => snake(&text),
            Self::Shout => snake(&text).to_uppercase(),
            Self::Kebab => snake(&text).replace('_', "-"),
            Self::Train => snake(&text).replace('_', "-").to_uppercase(),
            Self::Pascal => snake(&text).split('_').map(upper).collect(),
            Self::Camel => {
                let words = snake(&text);
                let (first, rest) = words.split_once('_').unwrap_or((&words, ""));
                let rest: String = rest.split('_').map(upper).collect();
                format!("{first}{rest}")
            }
        }
    }
}

fn upper(word: &str) -> String {
    let mut chars = word.chars();
    let first = chars.next();
    first
        .into_iter()
        .flat_map(char::to_uppercase)
        .chain(chars)
        .collect()
}

fn snake(text: &str) -> String {
    let mut result = String::new();
    let mut lower = false;
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch.is_uppercase()
            && !result.is_empty()
            && !result.ends_with('_')
            && (lower || chars.peek().is_some_and(|ch| ch.is_lowercase()))
        {
            result.push('_');
        }
        lower = !ch.is_uppercase();
        result.extend(ch.to_lowercase());
    }
    result
}
