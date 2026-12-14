use syn::parse::ParseStream;
use syn::{LitStr, Token};

/// `#[chronon::script(name = "...")]`
pub struct ScriptAttrs {
    pub name: String,
}

impl syn::parse::Parse for ScriptAttrs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut name: Option<String> = None;
        while !input.is_empty() {
            let key: syn::Ident = input.parse()?;
            if key == "name" {
                input.parse::<Token![=]>()?;
                let lit: LitStr = input.parse()?;
                if name.is_some() {
                    return Err(syn::Error::new(
                        key.span(),
                        "duplicate `name` in #[chronon::script]",
                    ));
                }
                name = Some(lit.value());
            } else {
                return Err(syn::Error::new(
                    key.span(),
                    "expected `name = \"...\"` in #[chronon::script]",
                ));
            }
            if input.is_empty() {
                break;
            }
            input.parse::<Token![,]>()?;
        }
        Ok(Self {
            name: name.ok_or_else(|| {
                syn::Error::new(
                    proc_macro2::Span::call_site(),
                    "missing `name = \"...\"` for #[chronon::script]",
                )
            })?,
        })
    }
}

/// One script parameter after the context, with its `#[bind("...")]` removed.
pub struct ScriptParam {
    /// The parameter as written, minus any `#[bind]` attribute.
    pub pat_type: syn::PatType,
    /// Run value name from `#[bind("...")]`, if any.
    pub bind: Option<String>,
}

/// Split `#[bind("name")]` off a script parameter.
///
/// `#[bind("run.attempt")] attempt: u32` fills `attempt` from the run's values unless the
/// job's params have an `attempt` key.
pub fn take_bind(pat_type: &syn::PatType) -> syn::Result<ScriptParam> {
    let mut stripped = pat_type.clone();
    let mut bind: Option<String> = None;
    let mut kept = Vec::with_capacity(stripped.attrs.len());
    for attr in stripped.attrs.drain(..) {
        if !attr.path().is_ident("bind") {
            kept.push(attr);
            continue;
        }
        let lit: LitStr = attr
            .parse_args()
            .map_err(|_| syn::Error::new_spanned(&attr, "expected #[bind(\"run.value.name\")]"))?;
        let name = lit.value();
        if name.is_empty() {
            return Err(syn::Error::new_spanned(
                &lit,
                "#[bind] needs a run value name such as \"run.attempt\"",
            ));
        }
        if bind.is_some() {
            return Err(syn::Error::new_spanned(
                &attr,
                "duplicate #[bind] on one parameter",
            ));
        }
        bind = Some(name);
    }
    stripped.attrs = kept;
    Ok(ScriptParam {
        pat_type: stripped,
        bind,
    })
}
