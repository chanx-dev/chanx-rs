//! Procedural macros for chanx. Use them through the `chanx` crate.

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{ToTokens, quote};
use syn::meta::ParseNestedMeta;
use syn::punctuated::Punctuated;
use syn::{
    Attribute, Data, DeriveInput, Error, Expr, ExprLit, Fields, FnArg, GenericArgument, ImplItem, ImplItemFn,
    ItemImpl, Lit, LitStr, Meta, PathArguments, Result, Token, Type, parse_macro_input,
};

/// Derives `chanx::Message` for a struct with an optional `payload` field.
///
/// ```ignore
/// /// Send a chat message
/// #[derive(Message)]
/// #[message(action = "chat")]
/// struct ChatMessage {
///     payload: ChatPayload,
/// }
/// ```
///
/// Container attributes: `action = "..."` (required), `name = "..."` (the
/// AsyncAPI name, the type name by default) and `description = "..."` (the doc
/// comment by default), and `crate = "path"` when the `chanx` items are reached through
/// another crate that re-exports them, such as `chanx_client`. A unit struct has a null payload; an `Option<T>`
/// payload may be absent or null; `#[message(default)]` on the payload field
/// makes it optional, filled with `Default::default()`.
#[proc_macro_derive(Message, attributes(message))]
pub fn derive_message(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    expand_message(&input)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

/// Turns an `impl` block into a chanx consumer: methods marked `#[ws_handler]`
/// handle client messages, `#[event_handler]` methods handle layer events, and
/// hooks are marked `#[authenticate]`, `#[authentication_data]`,
/// `#[credentials]`, `#[groups]`, `#[on_connect]`, `#[on_disconnect]`,
/// `#[topics]`, `#[mixin]`, `#[on_validation_error]`, `#[on_handler_error]`
/// and `#[on_event_error]`.
///
/// Arguments: `name = "..."`, `passthrough(A, B)`, `emits(A, B)` and
/// `topics(T, U)` (topic types implementing `Default`).
#[proc_macro_attribute]
pub fn consumer(args: TokenStream, input: TokenStream) -> TokenStream {
    let item = parse_macro_input!(input as ItemImpl);
    expand_impl(args.into(), item, Kind::Consumer)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

/// Turns an `impl` block into a chanx topic. Handlers are marked as in
/// `#[consumer]`; topic hooks are `#[authorize]`, `#[on_subscribe]` and
/// `#[on_unsubscribe]`.
///
/// Arguments: `pattern = "room:{room_name}"` (required), `name = "..."` (the
/// group namespace, the type name by default), `description = "..."`,
/// `layer = "..."`, `ordered`, `passthrough(A, B)` and `emits(A, B)`.
#[proc_macro_attribute]
pub fn topic(args: TokenStream, input: TokenStream) -> TokenStream {
    let item = parse_macro_input!(input as ItemImpl);
    expand_impl(args.into(), item, Kind::Topic)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

fn doc_of(attrs: &[Attribute]) -> Option<String> {
    let lines: Vec<String> = attrs
        .iter()
        .filter(|a| a.path().is_ident("doc"))
        .filter_map(|a| match &a.meta {
            Meta::NameValue(nv) => match &nv.value {
                Expr::Lit(ExprLit { lit: Lit::Str(s), .. }) => Some(s.value()),
                _ => None,
            },
            _ => None,
        })
        .map(|line| line.strip_prefix(' ').unwrap_or(&line).trim_end().to_string())
        .collect();
    let doc = lines.join("\n").trim().to_string();
    (!doc.is_empty()).then_some(doc)
}

fn optional(value: &Option<String>) -> TokenStream2 {
    match value {
        Some(text) => quote!(::core::option::Option::Some(#text)),
        None => quote!(::core::option::Option::None),
    }
}

fn string(meta: &ParseNestedMeta) -> Result<String> {
    Ok(meta.value()?.parse::<LitStr>()?.value())
}

fn type_list(meta: &ParseNestedMeta) -> Result<Vec<Type>> {
    let content;
    syn::parenthesized!(content in meta.input);
    Ok(Punctuated::<Type, Token![,]>::parse_terminated(&content)?
        .into_iter()
        .collect())
}

/// The `T` of an `Option<T>`.
fn option_inner(ty: &Type) -> Option<&Type> {
    let Type::Path(path) = ty else { return None };
    let last = path.path.segments.last()?;
    if last.ident != "Option" {
        return None;
    }
    let PathArguments::AngleBracketed(args) = &last.arguments else {
        return None;
    };
    match args.args.first()? {
        GenericArgument::Type(inner) => Some(inner),
        _ => None,
    }
}

fn expand_message(input: &DeriveInput) -> Result<TokenStream2> {
    let ident = &input.ident;
    if !input.generics.params.is_empty() {
        return Err(Error::new_spanned(
            &input.generics,
            "a chanx message cannot be generic",
        ));
    }
    let mut action = None;
    let mut name = ident.to_string();
    let mut description = doc_of(&input.attrs);
    let mut krate: syn::Path = syn::parse_quote!(::chanx);
    for attr in input.attrs.iter().filter(|a| a.path().is_ident("message")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("action") {
                action = Some(string(&meta)?);
            } else if meta.path.is_ident("name") {
                name = string(&meta)?;
            } else if meta.path.is_ident("description") {
                description = Some(string(&meta)?);
            } else if meta.path.is_ident("crate") {
                krate = meta.value()?.parse::<LitStr>()?.parse()?;
            } else {
                return Err(meta.error("expected `action`, `name`, `description` or `crate`"));
            }
            Ok(())
        })?;
    }
    let action = action
        .ok_or_else(|| Error::new_spanned(ident, "a chanx message needs `#[message(action = \"...\")]`"))?;
    let Data::Struct(data) = &input.data else {
        return Err(Error::new_spanned(ident, "a chanx message must be a struct"));
    };
    let field = match &data.fields {
        Fields::Unit => None,
        Fields::Named(fields) if fields.named.is_empty() => None,
        Fields::Named(fields) if fields.named.len() == 1 => {
            let field = &fields.named[0];
            if field.ident.as_ref().is_some_and(|i| i != "payload") {
                return Err(Error::new_spanned(
                    field,
                    "the only field of a chanx message is `payload`",
                ));
            }
            Some((field, quote!(payload)))
        }
        Fields::Unnamed(fields) if fields.unnamed.len() == 1 => Some((&fields.unnamed[0], quote!(0))),
        other => {
            return Err(Error::new_spanned(
                other,
                "a chanx message has one `payload` field, or none for a null payload",
            ));
        }
    };
    let description = optional(&description);
    let info = quote!(#krate::MessageInfo::new::<Self>(#action, #name, #description));

    let Some((field, member)) = field else {
        let construct = match &data.fields {
            Fields::Unit => quote!(Self),
            _ => quote!(Self {}),
        };
        return Ok(quote! {
            impl #krate::Message for #ident {
                const ACTION: &'static str = #action;
                fn info() -> #krate::MessageInfo {
                    #info
                }
                fn payload_value(&self) -> ::core::result::Result<#krate::__private::serde_json::Value, #krate::__private::serde_json::Error> {
                    ::core::result::Result::Ok(#krate::__private::serde_json::Value::Null)
                }
                fn from_payload(_: ::core::option::Option<#krate::__private::serde_json::Value>) -> ::core::result::Result<Self, #krate::__private::serde_json::Error> {
                    ::core::result::Result::Ok(#construct)
                }
            }
        });
    };

    let mut defaulted = false;
    for attr in field.attrs.iter().filter(|a| a.path().is_ident("message")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("default") {
                defaulted = true;
                Ok(())
            } else {
                Err(meta.error("expected `default`"))
            }
        })?;
    }
    let ty = &field.ty;
    let (schema_ty, required, nullable, absent) = match option_inner(ty) {
        Some(inner) => (inner, false, true, quote!(::core::option::Option::None)),
        None if defaulted => (ty, false, false, quote!(::core::default::Default::default())),
        None => (
            ty,
            true,
            false,
            quote!(#krate::__private::decode_payload(::core::option::Option::None)?),
        ),
    };
    let declare = if defaulted && option_inner(ty).is_none() {
        quote!(#info.with_default_payload::<#schema_ty>())
    } else {
        quote!(#info.with_payload::<#schema_ty>(#required, #nullable))
    };
    Ok(quote! {
        impl #krate::Message for #ident {
            const ACTION: &'static str = #action;
            fn info() -> #krate::MessageInfo {
                #declare
            }
            fn payload_value(&self) -> ::core::result::Result<#krate::__private::serde_json::Value, #krate::__private::serde_json::Error> {
                #krate::__private::serde_json::to_value(&self.#member)
            }
            fn from_payload(payload: ::core::option::Option<#krate::__private::serde_json::Value>) -> ::core::result::Result<Self, #krate::__private::serde_json::Error> {
                ::core::result::Result::Ok(Self {
                    #member: match payload {
                        ::core::option::Option::Some(value) => #krate::__private::serde_json::from_value(value)?,
                        ::core::option::Option::None => #absent,
                    },
                })
            }
        }
    })
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Consumer,
    Topic,
}

#[derive(Default)]
struct ImplArgs {
    name: Option<String>,
    pattern: Option<String>,
    description: Option<String>,
    layer: Option<String>,
    ordered: bool,
    passthrough: Vec<Type>,
    emits: Vec<Type>,
    topics: Vec<Type>,
}

#[derive(Default)]
struct HandlerArgs {
    name: Option<String>,
    summary: Option<String>,
    description: Option<String>,
    tags: Vec<String>,
    replies: Vec<Type>,
}

const HANDLERS: [&str; 2] = ["ws_handler", "event_handler"];
const CONSUMER_HOOKS: [&str; 8] = [
    "authenticate",
    "authentication_data",
    "credentials",
    "groups",
    "on_connect",
    "on_disconnect",
    "topics",
    "mixin",
];
const TOPIC_HOOKS: [&str; 3] = ["authorize", "on_subscribe", "on_unsubscribe"];
const SHARED_HOOKS: [&str; 3] = ["on_validation_error", "on_handler_error", "on_event_error"];

fn marker(attr: &Attribute) -> Option<String> {
    let ident = attr.path().get_ident()?.to_string();
    let known = HANDLERS
        .iter()
        .chain(&CONSUMER_HOOKS)
        .chain(&TOPIC_HOOKS)
        .chain(&SHARED_HOOKS)
        .any(|k| *k == ident);
    known.then_some(ident)
}

fn handler_args(attr: &Attribute) -> Result<HandlerArgs> {
    let mut args = HandlerArgs::default();
    if matches!(attr.meta, Meta::Path(_)) {
        return Ok(args);
    }
    attr.parse_nested_meta(|meta| {
        if meta.path.is_ident("name") {
            args.name = Some(string(&meta)?);
        } else if meta.path.is_ident("summary") {
            args.summary = Some(string(&meta)?);
        } else if meta.path.is_ident("description") {
            args.description = Some(string(&meta)?);
        } else if meta.path.is_ident("tags") {
            let content;
            syn::parenthesized!(content in meta.input);
            let tags = Punctuated::<LitStr, Token![,]>::parse_terminated(&content)?;
            args.tags = tags.iter().map(LitStr::value).collect();
        } else if meta.path.is_ident("replies") {
            args.replies = type_list(&meta)?;
        } else {
            return Err(
                meta.error("expected `name`, `summary`, `description`, `tags(...)` or `replies(...)`")
            );
        }
        Ok(())
    })?;
    Ok(args)
}

/// The type of a method's nth argument after `&self`.
fn arg_type(method: &ImplItemFn, index: usize) -> Result<&Type> {
    match method
        .sig
        .inputs
        .iter()
        .filter(|a| matches!(a, FnArg::Typed(_)))
        .nth(index)
    {
        Some(FnArg::Typed(arg)) => Ok(&arg.ty),
        _ => Err(Error::new_spanned(
            &method.sig,
            "a handler takes `&self`, the context and the message",
        )),
    }
}

fn expand_impl(args: TokenStream2, mut item: ItemImpl, kind: Kind) -> Result<TokenStream2> {
    let mut config = ImplArgs::default();
    let parser = syn::meta::parser(|meta| {
        if meta.path.is_ident("name") {
            config.name = Some(string(&meta)?);
        } else if meta.path.is_ident("passthrough") {
            config.passthrough = type_list(&meta)?;
        } else if meta.path.is_ident("emits") {
            config.emits = type_list(&meta)?;
        } else if kind == Kind::Consumer && meta.path.is_ident("topics") {
            config.topics = type_list(&meta)?;
        } else if kind == Kind::Topic && meta.path.is_ident("pattern") {
            config.pattern = Some(string(&meta)?);
        } else if kind == Kind::Topic && meta.path.is_ident("description") {
            config.description = Some(string(&meta)?);
        } else if kind == Kind::Topic && meta.path.is_ident("layer") {
            config.layer = Some(string(&meta)?);
        } else if kind == Kind::Topic && meta.path.is_ident("ordered") {
            config.ordered = true;
        } else {
            return Err(meta.error("unknown argument"));
        }
        Ok(())
    });
    syn::parse::Parser::parse2(parser, args)?;

    if let Some((_, path, _)) = &item.trait_ {
        return Err(Error::new_spanned(
            path,
            "use this attribute on an inherent `impl` block",
        ));
    }
    let self_ty = item.self_ty.clone();
    let type_name = match &*self_ty {
        Type::Path(path) => path.path.segments.last().map(|s| s.ident.to_string()),
        _ => None,
    }
    .ok_or_else(|| Error::new_spanned(&self_ty, "expected a named type"))?;

    let mut calls = Vec::new();
    for member in &mut item.items {
        let ImplItem::Fn(method) = member else { continue };
        let found: Vec<(usize, String)> = method
            .attrs
            .iter()
            .enumerate()
            .filter_map(|(i, a)| marker(a).map(|m| (i, m)))
            .collect();
        let Some((index, mark)) = found.first().cloned() else {
            continue;
        };
        if found.len() > 1 {
            return Err(Error::new_spanned(
                &method.sig,
                "a method takes one chanx attribute",
            ));
        }
        let attr = method.attrs.remove(index);
        calls.push(expand_method(method, &attr, &mark, kind)?);
    }

    let passthrough = &config.passthrough;
    let emits = &config.emits;
    let topics = &config.topics;
    let declared = quote! {
        #(let builder = builder.passthrough::<#passthrough>();)*
        #(let builder = builder.emits::<#emits>();)*
        #(let builder = builder.topic(<#topics as ::core::default::Default>::default());)*
    };
    let (impl_generics, _, where_clause) = item.generics.split_for_impl();

    let trait_impl = match kind {
        Kind::Consumer => {
            let name = config.name.unwrap_or(type_name);
            quote! {
                impl #impl_generics ::chanx::Consumer for #self_ty #where_clause {
                    fn consumer(self: ::std::sync::Arc<Self>) -> ::chanx::ConsumerBuilder {
                        let builder = ::chanx::ConsumerBuilder::new(#name);
                        #declared
                        #(#calls)*
                        builder
                    }
                }
            }
        }
        Kind::Topic => {
            let pattern = config
                .pattern
                .ok_or_else(|| Error::new(Span::call_site(), "a chanx topic needs `pattern = \"...\"`"))?;
            let namespace = config.name.unwrap_or_else(|| type_name.clone());
            let layer = optional(&config.layer);
            let description = config.description.or_else(|| doc_of(&item.attrs));
            let describe = description.map(|d| quote!(let builder = builder.description(#d);));
            let on_layer = config
                .layer
                .as_ref()
                .map(|l| quote!(let builder = builder.layer(#l);));
            let ordered = config.ordered;
            quote! {
                impl #impl_generics ::chanx::Topic for #self_ty #where_clause {
                    const PATTERN: &'static str = #pattern;
                    const NAMESPACE: &'static str = #namespace;
                    const LAYER: ::core::option::Option<&'static str> = #layer;

                    fn topic(self: ::std::sync::Arc<Self>) -> ::chanx::TopicBuilder {
                        let builder = ::chanx::TopicBuilder::new(#type_name, #pattern)
                            .namespace(#namespace)
                            .ordered(#ordered);
                        #describe
                        #on_layer
                        #declared
                        #(#calls)*
                        builder
                    }
                }
            }
        }
    };
    Ok(quote! {
        #item
        #trait_impl
    })
}

fn expand_method(method: &ImplItemFn, attr: &Attribute, mark: &str, kind: Kind) -> Result<TokenStream2> {
    let name = &method.sig.ident;
    let wait = method.sig.asyncness.map(|_| quote!(.await));
    let wrong_place = |allowed: &[&str]| {
        if allowed.contains(&mark) {
            Ok(())
        } else {
            let place = if kind == Kind::Consumer {
                "consumer"
            } else {
                "topic"
            };
            Err(Error::new_spanned(
                attr,
                format!("`#[{mark}]` is not a {place} attribute"),
            ))
        }
    };
    let sync_only = || match method.sig.asyncness {
        Some(token) => Err(Error::new_spanned(
            token,
            format!("a `#[{mark}]` method cannot be async"),
        )),
        None => Ok(()),
    };

    if HANDLERS.contains(&mark) {
        let message = arg_type(method, 1)?;
        let args = handler_args(attr)?;
        let op_name = args.name.unwrap_or_else(|| name.to_string());
        let summary = args.summary.map(|s| quote!(.summary(#s)));
        let description = args
            .description
            .or_else(|| doc_of(&method.attrs))
            .map(|d| quote!(.description(#d)));
        let tags = args.tags;
        let replies = args.replies;
        let register = if mark == "ws_handler" {
            quote!(on_with)
        } else {
            quote!(on_event_with)
        };
        return Ok(quote! {
            let this = ::std::sync::Arc::clone(&self);
            let builder = builder.#register(
                ::chanx::Operation::new().name(#op_name) #summary #description
                    #(.tag(#tags))* #(.reply::<#replies>())*,
                move |ctx: ::chanx::Context, message: #message| {
                    let this = ::std::sync::Arc::clone(&this);
                    async move { this.#name(&ctx, message) #wait }
                },
            );
        });
    }

    match kind {
        Kind::Consumer => wrong_place(&[CONSUMER_HOOKS.as_slice(), SHARED_HOOKS.as_slice()].concat())?,
        Kind::Topic => wrong_place(&[TOPIC_HOOKS.as_slice(), SHARED_HOOKS.as_slice()].concat())?,
    }
    let this = quote!(let this = ::std::sync::Arc::clone(&self););
    let again = quote!(let this = ::std::sync::Arc::clone(&this););
    Ok(match mark {
        "authenticate" => quote! {
            #this
            let builder = builder.authenticate(move |ctx: ::chanx::Context, request: ::std::sync::Arc<::chanx::Request>| {
                #again
                async move { this.#name(&ctx, &request) #wait }
            });
        },
        "authentication_data" => {
            sync_only()?;
            quote! {
                #this
                let builder = builder.authentication_data(move |ctx: &::chanx::Context, user: &::chanx::User| this.#name(ctx, user));
            }
        }
        "credentials" => {
            sync_only()?;
            quote!(let builder = builder.credentials(self.#name());)
        }
        "groups" => {
            sync_only()?;
            quote! {
                #this
                let builder = builder.groups(move |conn: &::chanx::Conn| this.#name(conn));
            }
        }
        "topics" => {
            sync_only()?;
            quote! {
                let mut builder = builder;
                for topic in self.#name() {
                    builder = builder.topic(topic);
                }
            }
        }
        "mixin" => {
            sync_only()?;
            quote!(let builder = builder.mixin(self.#name());)
        }
        "on_connect" | "on_disconnect" | "on_subscribe" | "on_unsubscribe" => {
            let register = syn::Ident::new(mark, Span::call_site());
            quote! {
                #this
                let builder = builder.#register(move |ctx: ::chanx::Context| {
                    #again
                    async move { this.#name(&ctx) #wait }
                });
            }
        }
        "authorize" => quote! {
            #this
            let builder = builder.authorize(move |ctx: ::chanx::Context, params: ::chanx::Params| {
                #again
                async move { this.#name(&ctx, &params) #wait }
            });
        },
        "on_validation_error" => quote! {
            #this
            let builder = builder.on_validation_error(move |ctx: ::chanx::Context, issues: ::std::vec::Vec<::chanx::Issue>| {
                #again
                async move { this.#name(&ctx, issues) #wait }
            });
        },
        "on_handler_error" | "on_event_error" => {
            let register = syn::Ident::new(mark, Span::call_site());
            quote! {
                #this
                let builder = builder.#register(move |ctx: ::chanx::Context, action: ::std::string::String, error: ::chanx::BoxError| {
                    #again
                    async move { this.#name(&ctx, &action, error) #wait }
                });
            }
        }
        other => {
            return Err(Error::new_spanned(
                attr.to_token_stream(),
                format!("unknown chanx attribute `{other}`"),
            ));
        }
    })
}
