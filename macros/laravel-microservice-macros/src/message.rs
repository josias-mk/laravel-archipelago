use proc_macro2::TokenStream;
use quote::quote;
use syn::{DeriveInput, LitInt, LitStr, Type};

const OPTIONS: &str = "`service = \"...\"`, `answer = Type`, `name = \"...\"` or `version = 2`";

pub(crate) fn expand(input: DeriveInput) -> syn::Result<TokenStream> {
    let ident = &input.ident;
    if !input.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(&input.generics, "a message can't be generic"));
    }

    let mut service: Option<LitStr> = None;
    let mut answer: Option<Type> = None;
    let mut name: Option<LitStr> = None;
    let mut version: Option<LitInt> = None;
    for attribute in input.attrs.iter().filter(|attribute| attribute.path().is_ident("rpc")) {
        attribute.parse_nested_meta(|meta| {
            if meta.path.is_ident("service") {
                service = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("answer") {
                answer = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("name") {
                name = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("version") {
                version = Some(meta.value()?.parse()?);
            } else {
                return Err(meta.error(format!("unknown rpc option: expected {OPTIONS}")));
            }

            Ok(())
        })?;
    }

    let service = service.ok_or_else(|| missing(&input, "service = \"iam\""))?;
    let answer = answer.ok_or_else(|| missing(&input, "answer = Vec<String>"))?;
    let name = name.map_or_else(|| kebab_case(&ident.to_string()), |name| name.value());
    let version = match version {
        Some(version) => version.base10_parse::<u32>()?,
        None => 1,
    };
    if version == 0 {
        return Err(syn::Error::new_spanned(ident, "a message's version starts at 1"));
    }

    Ok(quote! {
        impl ::laravel_microservice::rpc::Message for #ident {
            type Answer = #answer;

            const SERVICE: &'static str = #service;
            const NAME: &'static str = #name;
            const VERSION: u32 = #version;
        }
    })
}

fn missing(input: &DeriveInput, example: &str) -> syn::Error {
    syn::Error::new_spanned(
        &input.ident,
        format!("a message names its service and its answer, as in `#[rpc({example})]`"),
    )
}

// `FindUserByToken` gives `find-user-by-token`, `GrantsV2` gives `grants-v2`...
fn kebab_case(ident: &str) -> String {
    let characters: Vec<char> = ident.chars().collect();
    let mut name = String::with_capacity(ident.len() + 4);
    for (index, character) in characters.iter().enumerate() {
        if character.is_uppercase() && index > 0 {
            let previous = characters[index - 1];
            let next_is_lower = characters.get(index + 1).is_some_and(|next| next.is_lowercase());
            if previous.is_lowercase() || previous.is_ascii_digit() || (previous.is_uppercase() && next_is_lower) {
                name.push('-');
            }
        }
        name.extend(character.to_lowercase());
    }

    name
}

#[cfg(test)]
mod tests {
    use super::kebab_case;

    #[test]
    fn a_message_is_named_after_its_struct() {
        assert_eq!(kebab_case("Grants"), "grants");
        assert_eq!(kebab_case("GrantsV2"), "grants-v2");
        assert_eq!(kebab_case("FindUserByToken"), "find-user-by-token");
        assert_eq!(kebab_case("HTTPStatus"), "http-status");
    }
}
