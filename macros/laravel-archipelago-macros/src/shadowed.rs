use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{ItemStruct, Path};

// `#[shadowed(UserShadow)]` on the owner's model: every write that changes a column of the copy is announced, in
// the transaction that writes it
pub(crate) fn expand(copy: Path, model: ItemStruct) -> syn::Result<TokenStream> {
    let name = &model.ident;
    let module = format_ident!("__{}_shadowed", name.to_string().to_lowercase());

    Ok(quote! {
        #model

        #[doc(hidden)]
        #[allow(non_snake_case)]
        mod #module {
            use super::*;

            #[::laravel::event::listener(at_dispatch)]
            pub async fn created(event: ::laravel::event::Event<::laravel::model::Created<#name>>) -> ::laravel::Result<()> {
                ::laravel_archipelago::shadow::__announce::<#copy, #name>(&event.model, false).await
            }

            #[::laravel::event::listener(at_dispatch)]
            pub async fn updated(event: ::laravel::event::Event<::laravel::model::Updated<#name>>) -> ::laravel::Result<()> {
                if !::laravel_archipelago::shadow::__touches::<#copy>(event.changes.columns()) {
                    return ::core::result::Result::Ok(());
                }

                ::laravel_archipelago::shadow::__announce::<#copy, #name>(&event.model, false).await
            }

            #[::laravel::event::listener(at_dispatch)]
            pub async fn deleted(event: ::laravel::event::Event<::laravel::model::Deleted<#name>>) -> ::laravel::Result<()> {
                ::laravel_archipelago::shadow::__announce::<#copy, #name>(&event.model, true).await
            }

            ::laravel_archipelago::__private::inventory::submit! {
                ::laravel_archipelago::shadow::__Shadowed {
                    crate_name: ::core::env!("CARGO_CRATE_NAME"),
                    source: <#copy as ::laravel_archipelago::shadow::Shadow>::SOURCE,
                    stream: <#copy as ::laravel_archipelago::shadow::Shadow>::STREAM,
                    announce_all: |keepers| ::std::boxed::Box::pin(async move {
                        let pages = <#name>::query().chunk_by_id(::laravel_archipelago::shadow::__announce_size());

                        ::laravel_archipelago::shadow::__announce_all::<#copy, #name>(pages, keepers).await
                    }),
                    missing: || {
                        let columns: ::std::vec::Vec<&'static str> =
                            <#name as ::laravel::model::Model>::META.columns.iter().map(|column| column.name).collect();

                        <#copy as ::laravel_archipelago::shadow::Shadow>::COLUMNS
                            .iter()
                            .copied()
                            .filter(|column| !columns.contains(column))
                            .collect()
                    },
                }
            }
        }
    })
}
