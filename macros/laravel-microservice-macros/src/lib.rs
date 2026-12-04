mod answers;
mod message;

use proc_macro::TokenStream;

#[proc_macro_derive(Message, attributes(rpc))]
pub fn message(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);

    message::expand(input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

#[proc_macro_attribute]
pub fn answers(args: TokenStream, input: TokenStream) -> TokenStream {
    let args = syn::parse_macro_input!(args as answers::Args);
    let function = syn::parse_macro_input!(input as syn::ItemFn);

    answers::expand(args, function)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
