use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use syn::spanned::Spanned;
use syn::{Attribute, Expr, ExprLit, ItemFn, Lit, LitStr, Meta, Pat, PatType, Signature};

use crate::script_attrs::{take_bind, ScriptAttrs, ScriptParam};
use crate::script_validate::collect_script_params;

pub(crate) fn to_pascal_case(s: &str) -> String {
    s.split('_')
        .map(|word| {
            let mut chars = word.chars();
            match chars.next() {
                None => String::new(),
                Some(first) => first.to_uppercase().chain(chars).collect(),
            }
        })
        .collect()
}

pub(crate) fn expand_script(attrs: &ScriptAttrs, input: &ItemFn) -> syn::Result<TokenStream2> {
    let script_name = attrs.name.as_str();
    let fn_name = &input.sig.ident;
    let fn_vis = &input.vis;
    let fn_block = &input.block;
    let fn_attrs = &input.attrs;
    let params = collect_script_params(&input.sig)?
        .into_iter()
        .map(take_bind)
        .collect::<syn::Result<Vec<ScriptParam>>>()?;
    let fn_sig = &strip_binds(&input.sig, &params);
    let (signature_json, signature_hash) = build_signature_metadata(&params)?;

    let fn_name_pascal = to_pascal_case(&fn_name.to_string());
    let params_struct_name = syn::Ident::new(&format!("{fn_name_pascal}Params"), fn_name.span());
    let script_type_name_str = if fn_name_pascal.ends_with("Script") {
        fn_name_pascal
    } else {
        format!("{fn_name_pascal}Script")
    };
    let script_type_name = syn::Ident::new(&script_type_name_str, fn_name.span());
    let is_unit_struct = params.is_empty();

    let params_struct =
        generate_params_struct(fn_vis, &params_struct_name, &params, is_unit_struct);
    let handle_fn = generate_handle_function(fn_vis, fn_name, &params_struct_name, script_name);
    let script_type_api =
        generate_script_type_api(fn_vis, &script_type_name, &params_struct_name, script_name);
    let internal_sig = generate_internal_signature(fn_sig, fn_name);
    let internal_fn_name = &internal_sig.ident;
    let deserialize_code = generate_deserialization_code(&params_struct_name, is_unit_struct);
    let invoke_script = generate_invoke_script(internal_fn_name, &params, is_unit_struct)?;
    let signature_json_lit = LitStr::new(&signature_json, fn_name.span());
    let script_name_lit = LitStr::new(script_name, fn_name.span());
    let with_description = doc_description(fn_attrs).map(|description| {
        let description_lit = LitStr::new(&description, fn_name.span());
        quote! { .with_description(#description_lit) }
    });

    Ok(quote! {
        #params_struct

        #handle_fn

        #script_type_api

        #(#fn_attrs)*
        #fn_vis #internal_sig #fn_block

        ::quark::inventory::submit! {
            ::chronon_executor::ScriptDescriptor::with_signature(
                #script_name_lit,
                |ctx, params_json| {
                    ::std::boxed::Box::pin(async move {
                        #deserialize_code
                        #invoke_script
                    })
                },
                #signature_json_lit,
                #signature_hash,
            )
            #with_description
        }
    })
}

/// `sig` with every `#[bind]` attribute removed from its parameters.
fn strip_binds(sig: &Signature, params: &[ScriptParam]) -> Signature {
    let mut sig = sig.clone();
    for (arg, param) in sig.inputs.iter_mut().skip(1).zip(params) {
        *arg = syn::FnArg::Typed(param.pat_type.clone());
    }
    sig
}

/// First paragraph of the `///` doc comment as one trimmed line, or `None` when there is none.
fn doc_description(attrs: &[Attribute]) -> Option<String> {
    let mut lines: Vec<String> = Vec::new();
    for attr in attrs {
        let Meta::NameValue(nv) = &attr.meta else {
            continue;
        };
        if !nv.path.is_ident("doc") {
            continue;
        }
        let Expr::Lit(ExprLit {
            lit: Lit::Str(text),
            ..
        }) = &nv.value
        else {
            continue;
        };
        let line = text.value();
        let line = line.trim();
        if line.is_empty() {
            if lines.is_empty() {
                continue;
            }
            break;
        }
        lines.push(line.to_string());
    }
    if lines.is_empty() {
        None
    } else {
        Some(lines.join(" "))
    }
}

fn build_signature_metadata(params: &[ScriptParam]) -> syn::Result<(String, u64)> {
    let mut signature = BTreeMap::new();
    for param in params {
        let pat_type = &param.pat_type;
        let Pat::Ident(pat_ident) = pat_type.pat.as_ref() else {
            return Err(syn::Error::new(
                pat_type.pat.span(),
                "#[chronon::script] parameters after ScriptContext must be simple identifiers",
            ));
        };
        let name = pat_ident.ident.to_string();
        let ty_tokens = &pat_type.ty;
        let ty = quote! { #ty_tokens }.to_string();
        let entry = match &param.bind {
            None => serde_json::Value::String(ty),
            Some(bind) => serde_json::json!({ "type": ty, "bind": bind }),
        };
        signature.insert(name, entry);
    }
    let signature_json = serde_json::to_string(&signature).map_err(|e| {
        syn::Error::new(
            proc_macro2::Span::call_site(),
            format!("failed to build script signature metadata: {e}"),
        )
    })?;
    let mut hasher = DefaultHasher::new();
    signature_json.hash(&mut hasher);
    Ok((signature_json, hasher.finish()))
}

fn generate_params_struct(
    fn_vis: &syn::Visibility,
    params_struct_name: &syn::Ident,
    params: &[ScriptParam],
    is_unit_struct: bool,
) -> TokenStream2 {
    let fields = params.iter().map(|param| {
        let PatType { attrs, pat, ty, .. } = &param.pat_type;
        if param.bind.is_some() {
            // Filled from the run's values at dispatch unless the job's params set it.
            quote! {
                #(#attrs)*
                #[serde(default, skip_serializing_if = "Option::is_none")]
                #fn_vis #pat: ::std::option::Option<#ty>
            }
        } else {
            quote! { #(#attrs)* #fn_vis #pat: #ty }
        }
    });
    if is_unit_struct {
        quote! {
            #[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
            #fn_vis struct #params_struct_name;
        }
    } else {
        quote! {
            #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
            #fn_vis struct #params_struct_name {
                #(#fields),*
            }
        }
    }
}

fn generate_handle_function(
    fn_vis: &syn::Visibility,
    fn_name: &syn::Ident,
    params_struct_name: &syn::Ident,
    script_name: &str,
) -> TokenStream2 {
    quote! {
        #fn_vis fn #fn_name() -> ::chronon_core::ScriptHandle<#params_struct_name> {
            ::chronon_core::ScriptHandle::new(#script_name)
        }
    }
}

fn generate_script_type_api(
    fn_vis: &syn::Visibility,
    script_type_name: &syn::Ident,
    params_struct_name: &syn::Ident,
    script_name: &str,
) -> TokenStream2 {
    quote! {
        #fn_vis struct #script_type_name;

        impl #script_type_name {
            pub const NAME: &'static str = #script_name;

            pub fn handle() -> ::chronon_core::ScriptHandle<#params_struct_name> {
                ::chronon_core::ScriptHandle::new(Self::NAME)
            }
        }
    }
}

fn generate_internal_signature(fn_sig: &Signature, fn_name: &syn::Ident) -> Signature {
    let mut internal_sig = fn_sig.clone();
    internal_sig.ident = syn::Ident::new(&format!("__{fn_name}_impl"), fn_name.span());
    internal_sig
}

fn generate_deserialization_code(
    params_struct_name: &syn::Ident,
    is_unit_struct: bool,
) -> TokenStream2 {
    if is_unit_struct {
        quote! {
            let params: #params_struct_name =
                if params_json.is_object() && params_json.as_object().map(|o| o.is_empty()).unwrap_or(false) {
                    serde_json::from_value(serde_json::Value::Null)?
                } else {
                    serde_json::from_value(params_json)?
                };
        }
    } else {
        quote! {
            let params: #params_struct_name = serde_json::from_value(params_json)?;
        }
    }
}

fn generate_invoke_script(
    internal_fn_name: &syn::Ident,
    params: &[ScriptParam],
    is_unit_struct: bool,
) -> syn::Result<TokenStream2> {
    if is_unit_struct {
        return Ok(quote! {
            #internal_fn_name(ctx).await
        });
    }

    let param_accessors = param_accessors(params)?;
    // Evaluate every argument before `ctx` moves into the call: bound ones read `ctx.run()`.
    let locals: Vec<syn::Ident> = (0..params.len())
        .map(|i| quote::format_ident!("__chronon_arg_{i}"))
        .collect();
    Ok(quote! {
        #(let #locals = #param_accessors;)*
        #internal_fn_name(ctx, #(#locals),*).await
    })
}

/// Expression for each argument: the params field, or for a `#[bind]` parameter the field when
/// the job's params set it and the run value otherwise.
fn param_accessors(params: &[ScriptParam]) -> syn::Result<Vec<TokenStream2>> {
    params
        .iter()
        .map(|param| {
            let pat_type = &param.pat_type;
            if let Pat::Ident(pat_ident) = pat_type.pat.as_ref() {
                let ident = &pat_ident.ident;
                let Some(bind) = &param.bind else {
                    return Ok(quote! { params.#ident });
                };
                let ty = &pat_type.ty;
                let param_name = ident.to_string();
                Ok(quote! {
                    match params.#ident {
                        ::std::option::Option::Some(value) => value,
                        ::std::option::Option::None => ::chronon_core::template::bind::<#ty>(
                            ctx.run(),
                            #param_name,
                            #bind,
                        )?,
                    }
                })
            } else {
                Err(syn::Error::new(
                    pat_type.pat.span(),
                    "#[chronon::script] parameters after ScriptContext must be simple identifiers",
                ))
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::parse_quote;

    #[test]
    fn script_expand_produces_inventory_submit() {
        let attrs = ScriptAttrs {
            name: "daily_cleanup".into(),
        };
        let input: ItemFn = parse_quote! {
            pub async fn daily_cleanup(
                ctx: Box<dyn chronon_core::ScriptContext>,
                dry_run: bool,
            ) -> chronon_core::Result<()> {
                let _ = (ctx, dry_run);
                Ok(())
            }
        };
        let tokens = expand_script(&attrs, &input).expect("expand");
        let expanded = tokens.to_string();
        assert!(expanded.contains("ScriptDescriptor"));
        assert!(expanded.contains("inventory"));
        assert!(expanded.contains("DailyCleanupParams"));
        assert!(!expanded.contains("with_description"));
    }

    #[test]
    fn script_expand_uses_first_doc_paragraph_as_description() {
        let attrs = ScriptAttrs {
            name: "daily_cleanup".into(),
        };
        let input: ItemFn = parse_quote! {
            /// Removes stale rows
            /// older than a week.
            ///
            /// Second paragraph is not part of the description.
            pub async fn daily_cleanup(
                ctx: Box<dyn chronon_core::ScriptContext>,
            ) -> chronon_core::Result<()> {
                let _ = ctx;
                Ok(())
            }
        };
        let expanded = expand_script(&attrs, &input).expect("expand").to_string();
        assert!(expanded.contains("with_description (\"Removes stale rows older than a week.\")"));
        assert!(!expanded.contains("Second paragraph is not part of the description. \""));
        assert!(
            !expanded.contains("with_description (\"Removes stale rows older than a week. Second")
        );
    }

    #[test]
    fn script_expand_bind_fills_from_run_values() {
        let attrs = ScriptAttrs {
            name: "retrying".into(),
        };
        let input: ItemFn = parse_quote! {
            pub async fn retrying(
                ctx: Box<dyn chronon_core::ScriptContext>,
                #[bind("run.attempt")] attempt: u32,
                limit: u32,
            ) -> chronon_core::Result<()> {
                let _ = (ctx, attempt, limit);
                Ok(())
            }
        };
        let expanded = expand_script(&attrs, &input).expect("expand").to_string();
        assert!(!expanded.contains("# [bind"));
        assert!(expanded.contains("attempt : :: std :: option :: Option < u32 >"));
        assert!(expanded.contains("chronon_core :: template :: bind :: < u32 >"));
        assert!(expanded.contains("\"run.attempt\""));
        assert!(expanded.contains(r#"\"bind\":\"run.attempt\""#));
        assert!(expanded.contains("limit : u32"));
    }

    #[test]
    fn script_expand_rejects_malformed_bind() {
        let attrs = ScriptAttrs { name: "bad".into() };
        for input in [
            parse_quote! {
                async fn bad(ctx: Box<dyn chronon_core::ScriptContext>, #[bind] n: u32)
                    -> chronon_core::Result<()> { Ok(()) }
            },
            parse_quote! {
                async fn bad(ctx: Box<dyn chronon_core::ScriptContext>, #[bind("")] n: u32)
                    -> chronon_core::Result<()> { Ok(()) }
            },
            parse_quote! {
                async fn bad(
                    ctx: Box<dyn chronon_core::ScriptContext>,
                    #[bind("run.id")] #[bind("run.attempt")] n: u32,
                ) -> chronon_core::Result<()> { Ok(()) }
            },
        ] {
            let input: ItemFn = input;
            assert!(expand_script(&attrs, &input).is_err());
        }
    }

    #[test]
    fn signature_metadata_is_unchanged_without_binds() {
        let sig: Signature = parse_quote! {
            async fn s(ctx: Box<dyn chronon_core::ScriptContext>, n: u32) -> chronon_core::Result<()>
        };
        let params = collect_script_params(&sig)
            .unwrap()
            .into_iter()
            .map(take_bind)
            .collect::<syn::Result<Vec<_>>>()
            .unwrap();
        let (json, _) = build_signature_metadata(&params).unwrap();
        assert_eq!(json, r#"{"n":"u32"}"#);
    }
}
