use proc_macro2::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Attribute, Expr, ExprLit, Fields, ItemStruct, Lit, LitStr, Meta, Token, Type};

const USAGE: &str = "`#[shadow]` goes on a `#[model]` struct with an `id: i64` field, as in \
     `#[shadow(service = \"iam\", source = \"users\", migrations = \"src/iam/database/shadows/users\")]`";

pub(crate) struct Args {
    service: LitStr,
    source: LitStr,
    migrations: LitStr,
    stream: Option<LitStr>,
}

impl Parse for Args {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let (mut service, mut source, mut migrations, mut stream) = (None, None, None, None);
        for option in Punctuated::<Meta, Token![,]>::parse_terminated(input)? {
            let Meta::NameValue(option) = option else {
                return Err(syn::Error::new_spanned(option, USAGE));
            };
            let Expr::Lit(ExprLit { lit: Lit::Str(value), .. }) = &option.value else {
                return Err(syn::Error::new_spanned(&option.value, "expected a string"));
            };
            let value = Some(value.clone());
            match option.path.get_ident().map(ToString::to_string).as_deref() {
                Some("service") => service = value,
                Some("source") => source = value,
                Some("migrations") => migrations = value,
                Some("stream") => stream = value,
                _ => {
                    return Err(syn::Error::new_spanned(
                        &option.path,
                        "unknown shadow option: expected `service`, `source`, `migrations` or `stream`",
                    ));
                }
            }
        }
        let missing = |name: &str| syn::Error::new(proc_macro2::Span::call_site(), format!("`#[shadow]` needs `{name} = \"...\"`"));

        Ok(Self {
            service: service.ok_or_else(|| missing("service"))?,
            source: source.ok_or_else(|| missing("source"))?,
            migrations: migrations.ok_or_else(|| missing("migrations"))?,
            stream,
        })
    }
}

pub(crate) fn expand(args: Args, mut copy: ItemStruct) -> syn::Result<TokenStream> {
    let Fields::Named(fields) = &copy.fields else {
        return Err(syn::Error::new_spanned(&copy, USAGE));
    };
    let fields: Vec<_> = fields
        .named
        .iter()
        .map(|field| (field.ident.clone().expect("a named field"), field.ty.clone()))
        .collect();
    if !fields.iter().any(|(name, _)| name == "id") {
        return Err(syn::Error::new_spanned(&copy.ident, USAGE));
    }
    add_hooks(&mut copy.attrs)?;

    let name = &copy.ident;
    let (service, source, migrations) = (&args.service, &args.source, &args.migrations);
    let stream = args
        .stream
        .clone()
        .unwrap_or_else(|| LitStr::new("default", proc_macro2::Span::call_site()));
    let columns: Vec<String> = fields
        .iter()
        .map(|(field, _)| field.to_string())
        .filter(|field| field != "id")
        .collect();
    let all: Vec<_> = fields.iter().map(|(field, _)| field).collect();
    let others: Vec<_> = fields.iter().map(|(field, _)| field).filter(|field| *field != "id").collect();
    let updated_at = match fields.iter().find(|(field, _)| field == "updated_at") {
        Some((_, ty)) if is_option(ty) => quote!(self.updated_at),
        Some(_) => quote!(::core::option::Option::Some(self.updated_at)),
        None => quote!(::core::option::Option::None),
    };

    Ok(quote! {
        #copy

        impl ::laravel_microservice::shadow::Shadow for #name {
            const SERVICE: &'static str = #service;
            const SOURCE: &'static str = #source;
            const STREAM: &'static str = #stream;
            const COLUMNS: &'static [&'static str] = &[#(#columns),*];

            fn key(&self) -> i64 {
                self.id
            }

            fn updated_at(&self) -> ::core::option::Option<::laravel::time::Timestamp> {
                #updated_at
            }

            fn migrations() -> ::laravel::db::Migrations {
                ::laravel::db::migrations!(#migrations)
            }

            fn __find(key: i64) -> ::laravel_microservice::__private::BoxFuture<'static, ::laravel::Result<::core::option::Option<Self>>> {
                ::std::boxed::Box::pin(async move { <#name>::find(key).await.map_err(::core::convert::Into::into) })
            }

            fn __insert(self) -> ::laravel_microservice::__private::BoxFuture<'static, ::laravel::Result<()>> {
                ::std::boxed::Box::pin(async move {
                    ::laravel::model::create!(#name { #(#all: self.#all),* }).await?;

                    ::core::result::Result::Ok(())
                })
            }

            fn __replace(previous: Self, row: Self) -> ::laravel_microservice::__private::BoxFuture<'static, ::laravel::Result<()>> {
                ::std::boxed::Box::pin(async move {
                    let mut previous = previous;
                    ::laravel::model::update!(previous { #(#others: row.#others),* }).await?;

                    ::core::result::Result::Ok(())
                })
            }

            fn __delete(self) -> ::laravel_microservice::__private::BoxFuture<'static, ::laravel::Result<()>> {
                ::std::boxed::Box::pin(async move {
                    self.delete().await?;

                    ::core::result::Result::Ok(())
                })
            }
        }

        // the service never writes its copy: only the package does
        impl ::laravel::model::Hooks for #name {
            async fn creating(_draft: &mut ::laravel::model::Draft<Self>) -> ::laravel::Result<()> {
                ::laravel_microservice::shadow::__refuse_write(::core::stringify!(#name))
            }

            async fn updating(&mut self, _changes: &::laravel::model::Changes<Self>) -> ::laravel::Result<()> {
                ::laravel_microservice::shadow::__refuse_write(::core::stringify!(#name))
            }

            async fn deleting(&self) -> ::laravel::Result<()> {
                ::laravel_microservice::shadow::__refuse_write(::core::stringify!(#name))
            }
        }
    })
}

// `#[model(table = "iam_users")]` becomes `#[model(table = "iam_users", hooks)]`: the copy's hooks refuse the
// service's writes
// it also derives Deserialize, below `#[model]` so the model sees it: the package builds a copy from an announcement
fn add_hooks(attrs: &mut Vec<Attribute>) -> syn::Result<()> {
    let Some(index) = attrs.iter().position(|attr| attr.path().is_ident("model")) else {
        return Err(syn::Error::new(proc_macro2::Span::call_site(), "`#[shadow]` goes above `#[model]`"));
    };
    let model = &attrs[index];
    let options: Vec<Meta> = match &model.meta {
        Meta::Path(_) => Vec::new(),
        _ => model
            .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?
            .into_iter()
            .collect(),
    };
    attrs[index] = syn::parse_quote!(#[model(#(#options,)* hooks)]);
    attrs.insert(index + 1, syn::parse_quote!(#[derive(::laravel::model::__serde::Deserialize)]));

    Ok(())
}

fn is_option(ty: &Type) -> bool {
    matches!(ty, Type::Path(path) if path.path.segments.last().is_some_and(|segment| segment.ident == "Option"))
}
