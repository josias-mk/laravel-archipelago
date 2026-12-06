use proc_macro2::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Expr, FnArg, ItemFn, Meta, Token, Type};

const USAGE: &str = "`#[answers]` goes on an async function that takes the message and returns \
     `laravel::Result<Option<Answer>>`, as in `async fn grants(message: Grants)`";

pub(crate) struct Args {
    interceptors: Vec<Expr>,
}

impl Parse for Args {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut interceptors = Vec::new();
        for option in Punctuated::<Meta, Token![,]>::parse_terminated(input)? {
            match option {
                Meta::NameValue(option) if option.path.is_ident("interceptors") => match option.value {
                    Expr::Array(list) => interceptors.extend(list.elems),
                    value => {
                        return Err(syn::Error::new_spanned(
                            value,
                            "`interceptors` takes a list, as in `interceptors = [RejectReplays]`",
                        ));
                    }
                },
                option => {
                    return Err(syn::Error::new_spanned(
                        option,
                        "unknown answers option: expected `interceptors = [...]`",
                    ));
                }
            }
        }

        Ok(Self { interceptors })
    }
}

pub(crate) fn expand(args: Args, function: ItemFn) -> syn::Result<TokenStream> {
    let signature = &function.sig;
    if signature.asyncness.is_none() || !signature.generics.params.is_empty() || signature.inputs.len() != 1 {
        return Err(syn::Error::new_spanned(signature, USAGE));
    }
    let message = match signature.inputs.first() {
        Some(FnArg::Typed(argument)) => &*argument.ty,
        _ => return Err(syn::Error::new_spanned(&signature.inputs, USAGE)),
    };
    if matches!(message, Type::Reference(_)) {
        return Err(syn::Error::new_spanned(message, USAGE));
    }

    let name = &signature.ident;
    let interceptors = &args.interceptors;

    Ok(quote! {
        #function

        ::laravel_microservice::__private::inventory::submit! {
            ::laravel_microservice::rpc::__Answer {
                service: <#message as ::laravel_microservice::rpc::Message>::SERVICE,
                message: <#message as ::laravel_microservice::rpc::Message>::NAME,
                version: <#message as ::laravel_microservice::rpc::Message>::VERSION,
                function: || ::std::any::type_name_of_val(&#name),
                handle: |payload| ::std::boxed::Box::pin(
                    ::laravel_microservice::rpc::__answer::<#message, _, _>(payload, #name)
                ),
                interceptors: || ::std::vec![
                    #(::laravel_microservice::rpc::__interceptor(#interceptors)),*
                ],
            }
        }
    })
}
