use super::{Names, array, field};
use anyhow::{Context, Result, bail};
use heck::{ToSnakeCase, ToUpperCamelCase};
use ph_model::Value;
use proc_macro2::{Ident, TokenStream};
use quote::quote;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) struct Types<'a> {
    names: BTreeMap<&'a str, Ident>,
    nodes: BTreeMap<&'a str, &'a Value>,
    scalars: BTreeMap<&'a str, &'a str>,
}
impl<'a> Types<'a> {
    pub fn new(spec: &'a Value) -> Result<Self> {
        let mut pool = Names::default();
        let mut names = BTreeMap::new();
        let mut nodes = BTreeMap::new();
        for ty in array(spec, "types")? {
            let name = field(ty, "name")?;
            names.insert(name, pool.allocate(name.to_upper_camel_case()));
            nodes.insert(name, ty);
        }
        let mut scalars = BTreeMap::new();
        for scalar in array(spec, "scalars")? {
            if let Some(repr) = scalar["definition"]["representation"].as_str() {
                scalars.insert(field(scalar, "name")?, repr);
            }
        }
        Ok(Self {
            names,
            nodes,
            scalars,
        })
    }

    fn named(&self, name: &str) -> Result<&Ident> {
        self.names
            .get(name)
            .with_context(|| format!("unresolved type {name}"))
    }

    fn scalar(&self, name: &str) -> TokenStream {
        match name {
            "Boolean" => quote!(bool),
            // The code-first validator accepts any JSON number for Int.
            // A model can impose a narrower domain in its reducer.
            "Int" => quote!(::serde_json::Number),
            "Float" | "Amount_Money" | "Amount_Percentage" | "Amount_Tokens" => quote!(f64),
            "String" | "ID" | "PHID" | "OID" | "OLabel" | "Currency" | "AttachmentRef"
            | "EthereumAddress" | "Address" | "Date" | "DateTime" | "EmailAddress" | "URL" => {
                quote!(::std::string::String)
            }
            _ => match self.scalars.get(name).copied() {
                Some("string") => quote!(::std::string::String),
                Some("boolean") => quote!(bool),
                Some("number") => quote!(::serde_json::Number),
                Some("json-object") => {
                    quote!(::serde_json::Map<::std::string::String,::serde_json::Value>)
                }
                _ => quote!(::serde_json::Value),
            },
        }
    }

    /// The types of the values, for a type that becomes an enum tagged by
    /// `__typename`. An interface lists none of them, so each object names the
    /// interfaces that it implements. One that no object implements is a record.
    fn variants(&self, ty: &'a Value) -> Result<Option<Vec<&'a str>>> {
        let names: Vec<_> = match field(ty, "kind")? {
            "union" => array(ty, "members")?
                .iter()
                .map(|name| name.as_str().context("invalid union member"))
                .collect::<Result<_>>()?,
            "interface" => {
                let implements = |object: &Value| {
                    let names = object["implements"].as_array();
                    object["kind"] == "object" && names.is_some_and(|n| n.contains(&ty["name"]))
                };
                let objects = self.nodes.iter().filter(|(_, ty)| implements(ty));
                objects.map(|(name, _)| *name).collect()
            }
            _ => return Ok(None),
        };
        Ok((!names.is_empty()).then_some(names))
    }

    /// Each member with the fields that no other member has. They tell the type
    /// of a value without `__typename`, as `__resolveType` in TypeScript does.
    fn own_fields(&self, members: &[&str]) -> Result<Vec<TokenStream>> {
        let keys = |name: &str| -> Result<BTreeSet<&str>> {
            let ty = self
                .nodes
                .get(name)
                .with_context(|| format!("unresolved type {name}"))?;
            array(ty, "fields")?
                .iter()
                .map(|f| field(f, "key"))
                .collect()
        };
        let fields: Vec<_> = members.iter().map(|m| keys(m)).collect::<Result<_>>()?;
        let own = |i: usize| {
            let others = |key: &&&str| {
                let mut others = fields.iter().enumerate().filter(|(j, _)| *j != i);
                others.all(|(_, other)| !other.contains(*key))
            };
            fields[i].iter().filter(others).copied().collect::<Vec<_>>()
        };
        let own = members.iter().enumerate().map(|(i, name)| {
            let fields = own(i);
            quote!((#name, &[#(#fields),*]))
        });
        Ok(own.collect())
    }

    // A list or a boxed variant already provides indirection. Only box direct
    // record edges that can lead back to the containing record.
    fn reaches(&self, from: &str, to: &str, visited: &mut BTreeSet<String>) -> bool {
        if from == to {
            return true;
        }
        if !visited.insert(from.to_owned()) {
            return false;
        }
        self.nodes
            .get(from)
            .filter(|ty| !matches!(self.variants(ty), Ok(Some(_))))
            .and_then(|ty| ty["fields"].as_array())
            .is_some_and(|fields| {
                fields.iter().any(|f| {
                    let r = &f["type"];
                    r["kind"] == "named"
                        && r["name"]
                            .as_str()
                            .is_some_and(|n| self.reaches(n, to, visited))
                })
            })
    }

    fn value(&self, r: &Value, container: Option<&str>) -> Result<TokenStream> {
        Ok(match field(r, "kind")? {
            "scalar" => self.scalar(field(r, "name")?),
            "list" => {
                let item = &r["item"];
                let value = self.value(item, None)?;
                if item["required"] == true {
                    quote!(::std::vec::Vec<#value>)
                } else {
                    quote!(::std::vec::Vec<::core::option::Option<#value>>)
                }
            }
            "named" => {
                let name = field(r, "name")?;
                let ident = self.named(name)?;
                if container.is_some_and(|c| self.reaches(name, c, &mut BTreeSet::new())) {
                    quote!(::std::boxed::Box<super::types::#ident>)
                } else {
                    quote!(super::types::#ident)
                }
            }
            _ => bail!("unsupported field type {r}"),
        })
    }

    pub fn state(&self, scope: &Value) -> Result<TokenStream> {
        if scope["root"].is_null() {
            return Ok(quote!(::serde_json::Value));
        }
        let name = self.named(field(&scope["root"], "name")?)?;
        Ok(quote!(types::#name))
    }

    pub fn record(&self, ty: &Value, ident: &Ident, nested: bool) -> Result<TokenStream> {
        let input = ty["kind"] == "input";
        let mut names = Names::default();
        let mut fields = Vec::new();
        for f in array(ty, "fields")? {
            let raw = field(f, "key")?;
            let key = names.allocate(raw.to_snake_case());
            let r = &f["type"];
            let dt = self.value(r, if nested { ty["name"].as_str() } else { None })?;
            let optional = r["required"] != true;
            let member = if optional && input {
                quote!(
                    #[serde(default,skip_serializing_if="::ph_sdk::Field::is_missing")]
                    pub #key: ::ph_sdk::Field<#dt>
                )
            } else if optional || (input && f.get("defaultValue").is_some()) {
                quote!(
                    #[serde(default,skip_serializing_if="::core::option::Option::is_none")]
                    pub #key: ::core::option::Option<#dt>
                )
            } else {
                quote!(pub #key: #dt)
            };
            fields.push(quote!(#[serde(rename=#raw)] #member,));
        }
        Ok(quote!(
            #[derive(Clone,Debug,PartialEq,::serde::Serialize,::serde::Deserialize)]
            pub struct #ident{#(#fields)*}
        ))
    }

    pub fn definitions(&self, model: &str) -> Result<TokenStream> {
        let mut declarations = TokenStream::new();
        for (name, ty) in &self.nodes {
            let ident = self.named(name)?;
            let mut pool = Names::default();
            let mut variants = Vec::new();
            if let Some(names) = self.variants(ty)? {
                for raw in &names {
                    let key = pool.allocate(raw.to_upper_camel_case());
                    let dt = self.named(raw)?;
                    variants.push(quote!(#[serde(rename=#raw)] #key(::std::boxed::Box<#dt>),));
                }
                let own = self.own_fields(&names)?;
                // `remote="Self"` makes the derived code functions of the
                // enum, which the implementations below can then call.
                declarations.extend(quote!(
                    #[derive(Clone,Debug,PartialEq,::serde::Serialize,::serde::Deserialize)]
                    #[serde(tag="__typename",remote="Self")]
                    pub enum #ident {#(#variants)*}
                    impl ::serde::Serialize for #ident {
                        fn serialize<S: ::serde::Serializer>(&self, serializer: S) -> ::core::result::Result<S::Ok, S::Error> {
                            Self::serialize(self, serializer)
                        }
                    }
                    impl<'de> ::serde::Deserialize<'de> for #ident {
                        fn deserialize<D: ::serde::Deserializer<'de>>(deserializer: D) -> ::core::result::Result<Self, D::Error> {
                            let value = ::ph_sdk::with_typename(deserializer, #model, #name, &[#(#own),*])?;
                            Self::deserialize(value).map_err(::serde::de::Error::custom)
                        }
                    }
                ));
                continue;
            }
            match field(ty, "kind")? {
                "object" | "input" | "interface" => {
                    declarations.extend(self.record(ty, ident, true)?);
                    continue;
                }
                "enum" => {
                    for item in array(ty, "values")? {
                        let raw = field(item, "name")?;
                        let key = pool.allocate(raw.to_upper_camel_case());
                        variants.push(quote!(#[serde(rename=#raw)] #key,));
                    }
                }
                kind => bail!("unsupported declaration {kind}"),
            }
            declarations.extend(quote!(
                #[derive(Clone,Debug,PartialEq,::serde::Serialize,::serde::Deserialize)]
                pub enum #ident {#(#variants)*}
            ));
        }
        Ok(declarations)
    }
}
