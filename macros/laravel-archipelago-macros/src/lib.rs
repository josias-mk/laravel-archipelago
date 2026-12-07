mod answers;
mod event;
mod message;
mod shadow;
mod shadowed;
mod stream_handler;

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

#[proc_macro_derive(Event, attributes(event))]
pub fn event(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);

    event::expand(input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

#[proc_macro_attribute]
pub fn stream_handler(args: TokenStream, input: TokenStream) -> TokenStream {
    let args = syn::parse_macro_input!(args as stream_handler::Args);
    let function = syn::parse_macro_input!(input as syn::ItemFn);

    stream_handler::expand(args, function)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

#[proc_macro_attribute]
pub fn shadow(args: TokenStream, input: TokenStream) -> TokenStream {
    let args = syn::parse_macro_input!(args as shadow::Args);
    let copy = syn::parse_macro_input!(input as syn::ItemStruct);

    shadow::expand(args, copy)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

#[proc_macro_attribute]
pub fn shadowed(args: TokenStream, input: TokenStream) -> TokenStream {
    let copy = syn::parse_macro_input!(args as syn::Path);
    let model = syn::parse_macro_input!(input as syn::ItemStruct);

    shadowed::expand(copy, model)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
