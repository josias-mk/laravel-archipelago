use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Expr, FnArg, ItemFn, Meta, Token, Type};

const USAGE: &str = "`#[stream_handler]` goes on an async function that takes the event, then \
     `Inject<T>` services or `Section<T>` config sections, and returns `laravel::Result<()>`, as in \
     `async fn record_signup(event: UserRegistered)`";

const OPTIONS: &str = "unknown stream_handler option: expected `tries = 3`, `backoff = [10.seconds(), 1.minutes()]`, \
     `on_failure = block`, `skip` or `defer`, `handle_once`, or `interceptors = [...]`";

pub(crate) struct Args {
    tries: Option<Expr>,
    backoff: Option<Vec<Expr>>,
    on_failure: Option<TokenStream>,
    handle_once: bool,
    interceptors: Vec<Expr>,
}

impl Parse for Args {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut args = Self {
            tries: None,
            backoff: None,
            on_failure: None,
            handle_once: false,
            interceptors: Vec::new(),
        };
        for option in Punctuated::<Meta, Token![,]>::parse_terminated(input)? {
            match option {
                Meta::Path(path) if path.is_ident("handle_once") => args.handle_once = true,
                Meta::NameValue(option) if option.path.is_ident("interceptors") => match option.value {
                    Expr::Array(list) => args.interceptors.extend(list.elems),
                    value => {
                        return Err(syn::Error::new_spanned(
                            value,
                            "`interceptors` takes a list, as in `interceptors = [Timing]`",
                        ));
                    }
                },
                Meta::NameValue(option) if option.path.is_ident("tries") => args.tries = Some(option.value),
                Meta::NameValue(option) if option.path.is_ident("backoff") => {
                    args.backoff = Some(match option.value {
                        Expr::Array(list) => list.elems.into_iter().collect(),
                        wait => vec![wait],
                    });
                }
                Meta::NameValue(option) if option.path.is_ident("on_failure") => {
                    let rule = match &option.value {
                        Expr::Path(rule) if rule.path.is_ident("block") => quote!(Block),
                        Expr::Path(rule) if rule.path.is_ident("skip") => quote!(Skip),
                        Expr::Path(rule) if rule.path.is_ident("defer") => quote!(Defer),
                        value => {
                            return Err(syn::Error::new_spanned(
                                value,
                                "`on_failure` takes `block`, `skip` or `defer`",
                            ));
                        }
                    };
                    args.on_failure = Some(rule);
                }
                option => return Err(syn::Error::new_spanned(option, OPTIONS)),
            }
        }

        Ok(args)
    }
}

pub(crate) fn expand(args: Args, function: ItemFn) -> syn::Result<TokenStream> {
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

    let tries = match &args.tries {
        Some(tries) => quote!(::core::option::Option::Some(#tries)),
        None => quote!(::core::option::Option::None),
    };
    let backoff = match &args.backoff {
        Some(waits) => quote!(::core::option::Option::Some(::laravel_microservice::stream::__backoff([
            #(::laravel_microservice::__private::ExactDuration::from(#waits)),*
        ]))),
        None => quote!(::core::option::Option::None),
    };
    let on_failure = match &args.on_failure {
        Some(rule) => quote!(::core::option::Option::Some(::laravel_microservice::stream::OnHandleFailure::#rule)),
        None => quote!(::core::option::Option::None),
    };
    let handle_once = args.handle_once;
    let interceptors = &args.interceptors;

    Ok(quote! {
        #function

        ::laravel_microservice::__private::inventory::submit! {
            ::laravel_microservice::stream::__Handler {
                crate_name: ::core::env!("CARGO_CRATE_NAME"),
                event: <#event as ::laravel_microservice::stream::Event>::NAME,
                version: <#event as ::laravel_microservice::stream::Event>::VERSION,
                function: || ::std::any::type_name_of_val(&#name),
                options: || {
                    #[allow(unused_imports)]
                    use ::laravel_microservice::__private::ToSpan as _;

                    ::laravel_microservice::stream::HandlerOptions {
                        tries: #tries,
                        backoff: #backoff,
                        on_failure: #on_failure,
                        handle_once: #handle_once,
                    }
                },
                interceptors: || ::std::vec![
                    #(::laravel_microservice::stream::__interceptor(#interceptors)),*
                ],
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
