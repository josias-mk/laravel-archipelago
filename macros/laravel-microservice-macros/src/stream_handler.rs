use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{FnArg, ItemFn, Type};

const USAGE: &str = "`#[stream_handler]` goes on an async function that takes the event, then \
     `Inject<T>` services or `Section<T>` config sections, and returns `laravel::Result<()>`, as in \
     `async fn record_signup(event: UserRegistered)`";

pub(crate) fn expand(args: TokenStream, function: ItemFn) -> syn::Result<TokenStream> {
    if !args.is_empty() {
        return Err(syn::Error::new_spanned(
            args,
            "`#[stream_handler]` takes no options yet: `handle_once` and `queued` come later",
        ));
    }

    let signature = &function.sig;
    if signature.asyncness.is_none() || !signature.generics.params.is_empty() || signature.inputs.is_empty() {
        return Err(syn::Error::new_spanned(signature, USAGE));
    }
    let mut types = Vec::new();
    for input in &signature.inputs {
        match input {
            FnArg::Typed(argument) if !matches!(*argument.ty, Type::Reference(_)) => types.push(&*argument.ty),
            input => return Err(syn::Error::new_spanned(input, USAGE)),
        }
    }
    let event = types.remove(0);
    let services: Vec<_> = (0..types.len())
        .map(|index| format_ident!("__service_{index}"))
        .collect();
    let name = &signature.ident;

    Ok(quote! {
        #function

        ::laravel_microservice::__private::inventory::submit! {
            ::laravel_microservice::stream::__Handler {
                crate_name: ::core::env!("CARGO_CRATE_NAME"),
                event: <#event as ::laravel_microservice::stream::Event>::NAME,
                version: <#event as ::laravel_microservice::stream::Event>::VERSION,
                function: || ::std::any::type_name_of_val(&#name),
                handle: |payload, from| ::std::boxed::Box::pin(async move {
                    let event = ::laravel_microservice::stream::__event::<#event>(payload, from)?;

                    ::laravel_microservice::stream::__call(
                        move |#(#services: #types),*| #name(::std::clone::Clone::clone(&event), #(#services),*)
                    )
                    .await
                }),
            }
        }
    })
}
