use proc_macro2::TokenStream;
use quote::quote;
use syn::{DeriveInput, ExprPath, LitInt, LitStr};

const OPTIONS: &str = "`name = \"...\"`, `version = 2`, `upcast = function`, `stream = \"...\"` or `reliable_publish`";

pub(crate) fn expand(input: DeriveInput) -> syn::Result<TokenStream> {
    let ident = &input.ident;
    if !input.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(&input.generics, "an event can't be generic"));
    }

    let mut name: Option<LitStr> = None;
    let mut version: Option<LitInt> = None;
    let mut upcast: Option<ExprPath> = None;
    let mut stream: Option<LitStr> = None;
    let mut reliable_publish = false;
    for attribute in input
        .attrs
        .iter()
        .filter(|attribute| attribute.path().is_ident("event"))
    {
        attribute.parse_nested_meta(|meta| {
            if meta.path.is_ident("name") {
                name = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("version") {
                version = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("upcast") {
                upcast = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("stream") {
                stream = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("reliable_publish") {
                reliable_publish = true;
            } else {
                return Err(meta.error(format!("unknown event option: expected {OPTIONS}")));
            }

            Ok(())
        })?;
    }

    let name = name.ok_or_else(|| {
        syn::Error::new_spanned(
            ident,
            "an event names itself, as in `#[event(name = \"iam.user.registered\")]`",
        )
    })?;
    let version = match version {
        Some(version) => version.base10_parse::<u32>()?,
        None => 1,
    };
    if version == 0 {
        return Err(syn::Error::new_spanned(ident, "an event's version starts at 1"));
    }
    let stream = stream.map_or_else(|| "default".to_owned(), |stream| stream.value());
    let upcast = upcast.map(|upcast| {
        quote! {
            fn upcast(
                from: u32,
                value: ::laravel_microservice::__private::serde_json::Value,
            ) -> ::laravel_microservice::__private::serde_json::Value {
                #upcast(from, value)
            }
        }
    });

    Ok(quote! {
        impl ::laravel_microservice::stream::Event for #ident {
            const NAME: &'static str = #name;
            const VERSION: u32 = #version;
            const STREAM: &'static str = #stream;
            const RELIABLE_PUBLISH: bool = #reliable_publish;

            #upcast
        }
    })
}
