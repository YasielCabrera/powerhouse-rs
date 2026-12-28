//! The files of the server in the R2 bucket of the platform. Only the bytes
//! that the server itself moves come through here, for example the ones of a
//! peer. The Worker in front does the rest.
use anyhow::{Result, anyhow, ensure};
use bytes::Bytes;
use futures::StreamExt;
use js_sys::{Array, Reflect, Uint8Array};
use ph_attachments::{Blobs, Listed, Opened, Writer};
use ph_packages::{PackageFiles, StoredFiles};
use ph_store::{StoreError, segments};
use send_wrapper::SendWrapper;
use std::ops::Range;
use wasm_bindgen::prelude::*;
use web_sys::ReadableStream;

#[wasm_bindgen]
extern "C" {
    /// `Files` of js/files.mjs.
    pub type Files;
    #[wasm_bindgen(method, catch)]
    fn begin(this: &Files, name: &str, size: Option<f64>) -> Result<Upload, JsValue>;
    #[wasm_bindgen(method, catch)]
    async fn open(
        this: &Files,
        name: &str,
        offset: Option<f64>,
        length: Option<f64>,
    ) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, catch)]
    async fn size(this: &Files, name: &str) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, catch)]
    async fn remove(this: &Files, name: &str) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, catch)]
    async fn list(this: &Files, cursor: Option<&str>) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, catch)]
    async fn put(this: &Files, sha256: &str, bytes: Uint8Array) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, catch, js_name = put)]
    async fn put_as(
        this: &Files,
        sha256: &str,
        bytes: Uint8Array,
        name: &str,
    ) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, catch, js_name = read)]
    async fn read_part(
        this: &Files,
        name: &str,
        offset: f64,
        length: f64,
    ) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, catch)]
    async fn names(this: &Files, beginning: &str) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, catch)]
    async fn read(this: &Files, name: &str) -> Result<JsValue, JsValue>;

    type Upload;
    #[wasm_bindgen(method, catch)]
    async fn write(this: &Upload, block: Uint8Array) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, catch)]
    async fn end(this: &Upload) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, catch)]
    async fn abort(this: &Upload) -> Result<JsValue, JsValue>;
}

fn failed(error: JsValue) -> anyhow::Error {
    let text = error.dyn_ref::<js_sys::Error>().map(|e| e.message());
    let text = text.map_or_else(|| format!("{error:?}"), String::from);
    anyhow!("the bucket failed: {text}")
}
fn field(value: &JsValue, name: &str) -> Result<JsValue> {
    Reflect::get(value, &name.into()).map_err(failed)
}

pub struct Bucket(SendWrapper<Files>);
impl Bucket {
    pub fn new(files: Files) -> Self {
        Self(SendWrapper::new(files))
    }
}
#[async_trait::async_trait]
impl Blobs for Bucket {
    async fn begin(&self, size: Option<u64>) -> Result<Box<dyn Writer>> {
        let name = uuid::Uuid::new_v4().to_string();
        let upload = self.0.begin(&name, size.map(|size| size as f64));
        Ok(Box::new(Part {
            upload: SendWrapper::new(upload.map_err(failed)?),
            name,
        }))
    }
    async fn open(&self, name: &str, range: Option<Range<u64>>) -> Result<Option<Opened>> {
        let offset = range.as_ref().map(|range| range.start as f64);
        let length = range.map(|range| (range.end - range.start) as f64);
        let found = SendWrapper::new(self.0.open(name, offset, length)).await;
        let found = found.map_err(failed)?;
        if found.is_null() {
            return Ok(None);
        }
        let size = field(&found, "size")?.as_f64().unwrap_or_default() as u64;
        let body: ReadableStream = field(&found, "body")?.unchecked_into();
        let blocks = wasm_streams::ReadableStream::from_raw(body).into_stream();
        let blocks = blocks.map(|block| {
            let block = block.and_then(|block| block.dyn_into::<Uint8Array>());
            Ok(Bytes::from(block.map_err(failed)?.to_vec()))
        });
        Ok(Some(Opened::new(size, SendWrapper::new(blocks))))
    }
    async fn size(&self, name: &str) -> Result<Option<u64>> {
        let size = SendWrapper::new(self.0.size(name)).await;
        Ok(size.map_err(failed)?.as_f64().map(|size| size as u64))
    }
    async fn delete(&self, name: &str) -> Result<()> {
        let done = SendWrapper::new(self.0.remove(name)).await;
        done.map(drop).map_err(failed)
    }
    async fn list(&self, after: Option<String>) -> Result<Listed> {
        let page = SendWrapper::new(self.0.list(after.as_deref())).await;
        let page = SendWrapper::new(page.map_err(failed)?);
        let files = Array::from(&field(&page, "files")?);
        let files = files.iter().map(|file| {
            let file = Array::from(&file);
            let (name, time) = (file.get(0).as_string(), file.get(1).as_f64());
            Some((name?, time? as u64))
        });
        let files: Option<Vec<_>> = files.collect();
        Ok(Listed {
            files: files.ok_or_else(|| anyhow!("the bucket has a strange list"))?,
            after: field(&page, "cursor")?.as_string(),
        })
    }
}

struct Part {
    upload: SendWrapper<Upload>,
    name: String,
}
#[async_trait::async_trait]
impl Writer for Part {
    async fn append(&mut self, block: Bytes) -> Result<()> {
        let block = Uint8Array::from(&block[..]);
        let done = SendWrapper::new(self.upload.write(block)).await;
        done.map(drop).map_err(failed)
    }
    /// The service checked the digest of the blocks. The length is right too,
    /// or R2 refuses the file.
    async fn finish(self: Box<Self>, _hash: &str) -> Result<String> {
        let done = SendWrapper::new(self.upload.end()).await;
        if let Err(error) = done {
            self.abort().await;
            return Err(failed(error));
        }
        Ok(self.name)
    }
    async fn abort(self: Box<Self>) {
        let _ = SendWrapper::new(self.upload.abort()).await;
    }
}

/// The files of the packages, in another folder of the bucket.
pub struct Uploads {
    files: Bucket,
    /// Whether the folder belongs to another object, which has the uploads.
    borrowed: bool,
}
impl Uploads {
    pub fn new(files: Files, borrowed: bool) -> Self {
        let files = Bucket::new(files);
        Self { files, borrowed }
    }
}
#[async_trait::async_trait]
impl PackageFiles for Uploads {
    async fn read(&self, sha256: &str) -> Result<Option<Vec<u8>>> {
        let found = SendWrapper::new(self.files.0.read(sha256)).await;
        let found = found.map_err(failed)?;
        Ok(found.dyn_ref::<Uint8Array>().map(Uint8Array::to_vec))
    }
    async fn write(&self, sha256: &str, bytes: Vec<u8>) -> Result<()> {
        ensure!(!self.borrowed, "the first object takes the packages");
        let bytes = Uint8Array::from(&bytes[..]);
        let done = SendWrapper::new(self.files.0.put(sha256, bytes)).await;
        done.map(drop).map_err(failed)
    }
    /// The first object also removes what nobody uses any more.
    async fn remove(&self, sha256: &str) -> Result<()> {
        match self.borrowed {
            true => Ok(()),
            false => self.files.delete(sha256).await,
        }
    }
    async fn list(&self, after: Option<String>) -> Result<StoredFiles> {
        if self.borrowed {
            return Ok(StoredFiles {
                files: vec![],
                after: None,
            });
        }
        let Listed { files, after } = Blobs::list(&self.files, after).await?;
        Ok(StoredFiles { files, after })
    }
}

/// The old operations, in a folder that no request reaches.
pub struct Segments(Bucket);
impl Segments {
    pub fn new(files: Files) -> Self {
        Self(Bucket::new(files))
    }
}
/// The caller tries again later.
fn temporary(error: anyhow::Error) -> StoreError {
    StoreError::Backend(format!("{error:#}"))
}
#[async_trait::async_trait]
impl segments::Files for Segments {
    async fn write(&self, name: &str, bytes: Vec<u8>) -> ph_store::Result<()> {
        // The digest is the end of the name.
        let digest = name.rsplit('-').next().unwrap_or_default();
        let bytes = Uint8Array::from(&bytes[..]);
        let done = SendWrapper::new(self.0.0.put_as(digest, bytes, name)).await;
        done.map(drop).map_err(|e| temporary(failed(e)))
    }
    async fn read(&self, name: &str, part: Range<u64>) -> ph_store::Result<Option<Vec<u8>>> {
        let (offset, length) = (part.start as f64, (part.end - part.start) as f64);
        let found = SendWrapper::new(self.0.0.read_part(name, offset, length)).await;
        let found = found.map_err(|e| temporary(failed(e)))?;
        Ok(found.dyn_ref::<Uint8Array>().map(Uint8Array::to_vec))
    }
    async fn remove(&self, name: &str) -> ph_store::Result<()> {
        self.0.delete(name).await.map_err(temporary)
    }
    async fn list(&self, prefix: &str) -> ph_store::Result<Vec<String>> {
        let names = SendWrapper::new(self.0.0.names(prefix)).await;
        let names = Array::from(&names.map_err(|e| temporary(failed(e)))?);
        Ok(names.iter().filter_map(|name| name.as_string()).collect())
    }
}
