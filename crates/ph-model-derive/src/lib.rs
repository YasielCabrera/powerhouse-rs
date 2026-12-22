use proc_macro::TokenStream;
use quote::quote;
use serde_rename_rule::RenameRule;
use syn::{
    Attribute, Data, DeriveInput, Expr, Fields, Lit, Meta, Token, parse_macro_input,
    punctuated::Punctuated,
};

#[proc_macro_derive(ModelType, attributes(ph, serde))]
pub fn derive_model_type(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    expand(input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

fn attrs(attributes: &[Attribute], ns: &str) -> syn::Result<Vec<Meta>> {
    attributes
        .iter()
        .filter(|a| a.path().is_ident(ns))
        .map(|a| a.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated))
        .try_fold(Vec::new(), |mut v, x| {
            v.extend(x?);
            Ok(v)
        })
}

fn attr(attrs: &[Meta], key: &str) -> syn::Result<Option<String>> {
    let Some(meta) = attrs.iter().find(|m| m.path().is_ident(key)) else {
        return Ok(None);
    };
    if let Meta::NameValue(pair) = meta
        && let Expr::Lit(val) = &pair.value
        && let Lit::Str(s) = &val.lit
    {
        return Ok(Some(s.value()));
    }
    Err(syn::Error::new_spanned(
        meta,
        "expected a single wire name string",
    ))
}

fn optional_text(attrs: &[Meta], key: &str) -> syn::Result<proc_macro2::TokenStream> {
    Ok(match attr(attrs, key)? {
        None => quote! { ::core::option::Option::<&'static str>::None },
        Some(value) => quote! { ::core::option::Option::Some(#value) },
    })
}

fn check_options(options: &[Meta], allowed: &[&str]) -> syn::Result<()> {
    for (index, option) in options.iter().enumerate() {
        if !allowed.iter().any(|key| option.path().is_ident(key)) {
            return Err(syn::Error::new_spanned(
                option,
                format!("expected one of {}", allowed.join(", ")),
            ));
        }
        if options[..index]
            .iter()
            .any(|other| other.path().get_ident() == option.path().get_ident())
        {
            return Err(syn::Error::new_spanned(option, "duplicate ph attribute"));
        }
    }
    Ok(())
}

fn primitive_default(options: &[Meta]) -> syn::Result<Option<&Expr>> {
    let Some(option) = options.iter().find(|opt| opt.path().is_ident("default")) else {
        return Ok(None);
    };
    if let Meta::NameValue(pair) = option {
        match &pair.value {
            Expr::Lit(literal)
                if matches!(
                    literal.lit,
                    Lit::Bool(_) | Lit::Int(_) | Lit::Float(_) | Lit::Str(_)
                ) =>
            {
                return Ok(Some(&pair.value));
            }
            Expr::Unary(negative)
                if matches!(negative.op, syn::UnOp::Neg(_))
                    && matches!(negative.expr.as_ref(),Expr::Lit(literal) if matches!(literal.lit,Lit::Int(_)|Lit::Float(_))) =>
            {
                return Ok(Some(&pair.value));
            }
            _ => {}
        }
    }
    Err(syn::Error::new_spanned(
        option,
        "expected a string, boolean or numeric input default",
    ))
}

fn rename(
    original: String,
    properties: &[Meta],
    case: Option<&str>,
    variant: bool,
) -> syn::Result<String> {
    if let Some(n) = attr(properties, "rename")? {
        return Ok(n);
    }
    let base = original.trim_start_matches("r#");
    let Some(case) = case else {
        return Ok(base.to_owned());
    };
    if !base.is_ascii() || base.trim_matches('_').is_empty() {
        return Err(syn::Error::new(
            proc_macro2::Span::call_site(),
            "provide an ASCII GraphQL wire name using serde(rename)",
        ));
    }
    let rule = RenameRule::from_rename_all_str(case)
        .map_err(|e| syn::Error::new(proc_macro2::Span::call_site(), e.to_string()))?;
    Ok(if variant {
        rule.apply_to_variant(base)
    } else {
        rule.apply_to_field(base)
    })
}

fn expand(input: DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    if !input.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            &input.generics,
            "derive ModelType on a concrete model type",
        ));
    }
    let ident = input.ident;
    let options = attrs(&input.attrs, "ph")?;
    let serde = attrs(&input.attrs, "serde")?;
    let name = attr(&options, "name")?.unwrap_or_else(|| ident.to_string());
    let rename_all = attr(&serde, "rename_all")?;
    let description = optional_text(&options, "description")?;
    match input.data {
        Data::Struct(data) => {
            let Fields::Named(fields) = data.fields else {
                return Err(syn::Error::new_spanned(ident, "expected named fields"));
            };
            check_options(
                &options,
                &["name", "description", "interface", "implements"],
            )?;
            let interface = options
                .iter()
                .any(|option| option.path().is_ident("interface"));
            let mut interfaces = Vec::new();
            for option in &options {
                if let Meta::List(list) = option
                    && list.path.is_ident("implements")
                {
                    interfaces.extend(
                        list.parse_args_with(Punctuated::<syn::Type, Token![,]>::parse_terminated)?,
                    );
                } else if option.path().is_ident("implements") {
                    return Err(syn::Error::new_spanned(
                        option,
                        "expected ph(implements(InterfaceType))",
                    ));
                }
            }
            let mut entries = Vec::new();
            let mut apply_defaults = Vec::new();
            for field in &fields.named {
                let serde = attrs(&field.attrs, "serde")?;
                if serde.iter().any(|a| a.path().is_ident("skip")) {
                    continue;
                }
                if serde.iter().any(|a| {
                    ["flatten", "skip_serializing", "skip_deserializing"]
                        .iter()
                        .any(|key| a.path().is_ident(key))
                }) {
                    return Err(syn::Error::new_spanned(
                        field,
                        "flattened and asymmetric wire fields require an explicit ModelType",
                    ));
                }
                let key = rename(
                    field.ident.as_ref().unwrap().to_string(),
                    &serde,
                    rename_all.as_deref(),
                    false,
                )?;
                let ty = &field.ty;
                let options = attrs(&field.attrs, "ph")?;
                check_options(
                    &options,
                    &["scalar", "description", "deprecated", "default"],
                )?;
                let field_description = optional_text(&options, "description")?;
                let deprecated = optional_text(&options, "deprecated")?;
                let scalar = attr(&options, "scalar")?;
                let field_default = primitive_default(&options)?.map(|value| {
                    apply_defaults.push(quote! {
                        object.entry(#key).or_insert_with(||::ph_model::json!(#value));
                    });
                    quote! {
                        if usage == ::ph_model::Usage::Input {
                            item["defaultValue"]=::ph_model::json!(#value);
                        }
                    }
                });
                if scalar.is_none() {
                    apply_defaults.push(quote! {
                        if let Some(field)=object.get_mut(#key){
                            <#ty as ::ph_model::ModelType>::input_defaults(field);
                        }
                    });
                }
                let reference = if let Some(scalar) = scalar {
                    quote! {<#ty as ::ph_model::ModelType>::as_scalar(#scalar)}
                } else {
                    quote! {<#ty as ::ph_model::ModelType>::reference(types,usage)}
                };
                entries.push(quote! {{
                    let mut item=::ph_model::TypeSet::field(#key,#reference);
                    item["description"]=::ph_model::json!(#field_description);
                    item["deprecated"]=::ph_model::json!(#deprecated);
                    #field_default
                    item
                }});
            }
            Ok(quote! {
                impl ::ph_model::Record for #ident {
                    const INTERFACE:bool=#interface;
                    fn interfaces(types:&mut ::ph_model::TypeSet)->Vec<::ph_model::Value>{
                        vec![#(<#interfaces as ::ph_model::ModelType>::reference(types,::ph_model::Usage::State)),*]
                    }
                    fn fields(types:&mut ::ph_model::TypeSet,usage: ::ph_model::Usage)->Vec<::ph_model::Value>{
                        vec![#(#entries),*]
                    }
                }
                impl ::ph_model::ModelType for #ident {
                    const DESCRIPTION: ::core::option::Option<&'static str>=#description;
                    fn input_defaults(value:&mut ::ph_model::Value){
                        if let Some(object)=value.as_object_mut(){
                            #(#apply_defaults)*
                        }
                    }
                    fn reference(types:&mut ::ph_model::TypeSet,usage: ::ph_model::Usage)->::ph_model::Value{
                        types.record::<Self>(#name,usage)
                    }
                }
            })
        }
        Data::Enum(data) => {
            check_options(&options, &["name", "description"])?;
            if serde
                .iter()
                .any(|option| option.path().is_ident("untagged"))
                || (attr(&serde, "tag")?.as_deref() == Some("__typename")
                    && !serde.iter().any(|option| option.path().is_ident("content")))
            {
                let mut members = Vec::new();
                for variant in data.variants {
                    if let Fields::Unnamed(fields) = &variant.fields
                        && fields.unnamed.len() == 1
                    {
                        members.push(fields.unnamed[0].ty.clone());
                    } else {
                        return Err(syn::Error::new_spanned(
                            variant,
                            "Powerhouse union variants each need one object record",
                        ));
                    }
                }
                return Ok(quote! {
                    impl ::ph_model::ModelType for #ident {
                        const DESCRIPTION: ::core::option::Option<&'static str>=#description;
                        fn reference(types:&mut ::ph_model::TypeSet,_: ::ph_model::Usage)->::ph_model::Value{
                            types.union::<Self>(#name,|types|vec![#(<#members as ::ph_model::ModelType>::reference(types,::ph_model::Usage::State)),*])
                        }
                    }
                });
            }
            if serde
                .iter()
                .any(|a| a.path().is_ident("tag") || a.path().is_ident("untagged"))
            {
                return Err(syn::Error::new_spanned(
                    ident,
                    "enum field values must serialize as strings",
                ));
            }
            let mut values = vec![];
            for variant in data.variants {
                if !matches!(variant.fields, Fields::Unit) {
                    return Err(syn::Error::new_spanned(
                        variant,
                        "expected a unit enum variant",
                    ));
                }
                let props = attrs(&variant.attrs, "serde")?;
                let key = rename(
                    variant.ident.to_string(),
                    &props,
                    rename_all.as_deref(),
                    true,
                )?;
                let properties = attrs(&variant.attrs, "ph")?;
                check_options(&properties, &["description", "deprecated"])?;
                let variant_description = optional_text(&properties, "description")?;
                let deprecated = optional_text(&properties, "deprecated")?;
                values.push(quote! { (#key,#variant_description,#deprecated) });
            }
            Ok(quote! {
                impl ::ph_model::ModelType for #ident {
                    const DESCRIPTION: ::core::option::Option<&'static str>=#description;
                    fn reference(types:&mut ::ph_model::TypeSet,_: ::ph_model::Usage)->::ph_model::Value{
                        types.enum_values::<Self>(#name,&[#(#values),*])
                    }
                }
            })
        }
        Data::Union(_) => Err(syn::Error::new_spanned(
            ident,
            "use an explicit Powerhouse union descriptor",
        )),
    }
}
