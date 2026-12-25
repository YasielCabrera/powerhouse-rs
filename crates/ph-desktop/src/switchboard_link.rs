//! The address of a document in the GraphQL page of its server, as
//! `packages/reactor-browser/src/utils/switchboard.ts` in Connect builds it.
use ph_sdk::DocumentKey;
use serde_json::{Value, json};
use std::collections::HashMap;

const CHANNEL: &str = "/graphql/r";
/// What Connect asks for a document without a model.
const ANY_DOCUMENT: &str = "\
query GetDocumentWithOperations($idOrSlug: String!, $view: ViewFilterInput, $operationsFilter: DocumentOperationsFilterInput, $operationsPaging: PagingInput) {
  document(idOrSlug: $idOrSlug, view: $view) {
    document {
      id
      slug
      name
      documentType
      meta
      protocolVersions
      state
      revisionsList {
        scope
        revision
      }
      createdAtUtcIso
      lastModifiedAtUtcIso
      operations(filter: $operationsFilter, paging: $operationsPaging) {
        items {
          index
          timestampUtcMs
          hash
          skip
          error
          deniedReason
          id
          action {
            id
            type
            timestampUtcMs
            input
            scope
          }
        }
        hasNextPage
        hasPreviousPage
        cursor
      }
    }
    childIds
  }
}";

/// The page of this document on the server with this channel address. `model`
/// is the definition of its model, and `token` signs the person in.
pub(crate) fn address(
    channel: &str,
    key: &DocumentKey,
    model: Option<&Value>,
    token: Option<&str>,
) -> String {
    let base = match channel.strip_suffix(CHANNEL) {
        Some(base) => base.to_owned(),
        None => url::Url::parse(channel)
            .map(|url| url.origin().ascii_serialization())
            .unwrap_or_default(),
    };
    let query = model.and_then(query);
    let variables = format!(
        "{{\n  \"idOrSlug\": {}\n}}",
        Value::from(key.document_id.as_str())
    );
    let mut payload = json!({
        "document": query.as_deref().unwrap_or(ANY_DOCUMENT),
        "variables": variables,
    });
    if let Some(token) = token {
        let headers = json!({"Authorization": format!("Bearer {token}")});
        payload["headers"] = headers.to_string().into();
    }
    let state = compress(&payload.to_string());
    format!("{base}/explorer?explorerURLState={state}")
}
/// A query for the fields of this model. None if GraphQL needs more than their
/// names, for example for a union.
fn query(definition: &Value) -> Option<String> {
    let name = definition["model"]["graphQLName"].as_str()?;
    let spec = definition["specifications"].as_array()?.last()?;
    let fields = |scope: &str| {
        let root = spec["state"][scope]["root"]["name"].as_str()?;
        selection(&spec["types"], root, 0)
    };
    let global = fields("global")?;
    let local = fields("local").map(|fields| format!("local {{ {fields} }}"));
    let local = local.as_deref().unwrap_or("local");
    Some(format!(
        "\
query GetDocument($idOrSlug: String!) {{
  {name} {{
    document(idOrSlug: $idOrSlug) {{
      document {{
        id
        name
        documentType
        state {{
          auth
          document {{ version hash {{ algorithm encoding }} isDeleted deletedAtUtcIso deletedBy deletionReason }}
          global {{ {global} }}
          {local}
        }}
      }}
      childIds
    }}
  }}
}}"
    ))
}
/// The fields of an object type, with the ones of the objects inside it.
fn selection(types: &Value, name: &str, depth: usize) -> Option<String> {
    // A type can contain itself.
    if depth > 16 {
        return None;
    }
    let find = |name: &str| types.as_array()?.iter().find(|ty| ty["name"] == name);
    let object = find(name)?;
    let fields = object["fields"].as_array().filter(|f| !f.is_empty())?;
    let mut parts = vec![];
    for field in fields {
        let key = field["key"].as_str()?;
        let mut ty = &field["type"];
        if ty["kind"] == "list" {
            ty = &ty["item"];
        }
        if ty["kind"] == "list" {
            return None;
        }
        let inner = ty["name"].as_str().filter(|name| find(name).is_some());
        let leaf = |name| find(name).is_some_and(|ty| ty["kind"] == "enum");
        match inner.filter(|name| !leaf(name)) {
            Some(inner) => {
                let inner = selection(types, inner, depth + 1)?;
                parts.push(format!("{key} {{ {inner} }}"));
            }
            None => parts.push(key.into()),
        }
    }
    Some(parts.join(" "))
}

/// `compressToEncodedURIComponent` of lz-string, which the page reads.
fn compress(text: &str) -> String {
    const LETTERS: &[u8; 65] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+-$";
    #[derive(Default)]
    struct Bits {
        text: String,
        value: usize,
        count: usize,
    }
    impl Bits {
        /// The lowest bit comes first.
        fn push(&mut self, value: usize, bits: u32) {
            for bit in 0..bits {
                self.value = self.value << 1 | (value >> bit & 1);
                self.count += 1;
                if self.count == 6 {
                    self.text.push(LETTERS[self.value] as char);
                    (self.value, self.count) = (0, 0);
                }
            }
        }
    }
    /// The first 3 codes have a special meaning.
    struct Codes {
        bits: Bits,
        next: usize,
        width: u32,
        /// How many codes still have this width.
        left: usize,
        /// Letters that the reader does not know yet.
        new: HashMap<usize, u16>,
    }
    impl Codes {
        fn grow(&mut self) {
            self.left -= 1;
            if self.left == 0 {
                self.left = 1 << self.width;
                self.width += 1;
            }
        }
        fn write(&mut self, code: usize) {
            if let Some(letter) = self.new.remove(&code) {
                let size = if letter < 256 { 8 } else { 16 };
                self.bits.push(usize::from(size == 16), self.width);
                self.bits.push(letter.into(), size);
                self.grow();
            } else {
                self.bits.push(code, self.width);
            }
            self.grow();
        }
    }
    let mut codes = Codes {
        bits: Bits::default(),
        next: 3,
        width: 2,
        left: 2,
        new: HashMap::new(),
    };
    let mut letters = HashMap::new();
    let mut words = HashMap::new();
    let mut word = None;
    for letter in text.encode_utf16() {
        let own = *letters.entry(letter).or_insert_with(|| {
            codes.new.insert(codes.next, letter);
            codes.next += 1;
            codes.next - 1
        });
        let Some(before) = word else {
            word = Some(own);
            continue;
        };
        if let Some(longer) = words.get(&(before, letter)) {
            word = Some(*longer);
            continue;
        }
        codes.write(before);
        words.insert((before, letter), codes.next);
        codes.next += 1;
        word = Some(own);
    }
    if let Some(word) = word {
        codes.write(word);
    }
    codes.bits.push(2, codes.width);
    // The last letter always has space for the end.
    codes.bits.push(0, 6 - codes.bits.count as u32);
    codes.bits.text
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The values come from lz-string 1.5.0.
    #[test]
    fn the_text_is_the_one_of_lz_string() {
        for (text, expected) in VECTORS {
            assert_eq!(compress(text), expected, "{text}");
        }
        let long: String = (0..2000).map(|i| format!("{},", i * 7919 % 1000)).collect();
        assert_eq!(ph_packages::sha256(compress(&long).as_bytes()), LONG);
    }
    const VECTORS: [(&str, &str); 6] = [
        ("", "Q"),
        ("a", "IZA"),
        ("aaaa", "IY5A"),
        ("hello hello hello", "BYUwNmD2AEoTcpA"),
        (
            "{\"document\":\"query { a }\",\"variables\":\"{\\n  \\\"idOrSlug\\\": \\\"x\\\"\\n}\"}",
            "N4IgJg9gxgrgtgUwHYBcQC4QEcYIE4CeABMEQIZEC+IANCAG5l4CWZARgDYIDOGIwAHSREiAkMzAB5PAGUOMAOZj0okAA8xQ6pSA",
        ),
        (
            "Größe ✓ 🚀 ✓ 日本語日本語",
            "OIJwbw+wpgBIyOQ0LwbgAvfjQp6aBpzQeVFe0A",
        ),
    ];
    const LONG: &str = "5861f7671d779249dcb83dacfe555bcdf3047d16a88ad9b8f6044b7ca91f49ec";

    #[test]
    fn the_query_names_the_fields_of_the_model() {
        let registry = ph_examples::registry().unwrap();
        let sprint = registry.iter().find(|m| m.id() == ph_examples::SPRINT);
        let sprint = sprint.unwrap();
        let query = query(sprint.definition()).unwrap();
        assert!(query.contains("\n  Sprint {\n"), "{query}");
        assert!(
            query.contains("global { name goal tasks { id title done } }"),
            "{query}"
        );
        assert!(query.contains("\n          local\n"), "{query}");
        let types = json!([
            {"name":"A","kind":"object","fields":[{"key":"a","type":{"kind":"named","name":"A"}}]},
            {"name":"U","kind":"union","members":["A"]},
            {"name":"B","kind":"object","fields":[{"key":"u","type":{"kind":"named","name":"U"}}]},
        ]);
        assert_eq!(selection(&types, "A", 0), None);
        assert_eq!(selection(&types, "B", 0), None);
    }
    #[test]
    fn the_address_keeps_the_path_of_a_proxy() {
        let key = DocumentKey::new("a", "main");
        for (channel, base) in [
            (
                "https://x.test/api/reactor/graphql/r",
                "https://x.test/api/reactor/explorer?",
            ),
            (
                "http://127.0.0.1:4001/graphql",
                "http://127.0.0.1:4001/explorer?",
            ),
        ] {
            let plain = address(channel, &key, None, None);
            assert!(plain.starts_with(base), "{plain}");
            assert!(address(channel, &key, None, Some("t")).len() > plain.len());
        }
    }
}
