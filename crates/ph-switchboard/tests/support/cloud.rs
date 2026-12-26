//! What stands around a server on a serverless platform: a proxy that refuses
//! large bodies, and a bucket.
use anyhow::Result;
use axum::{
    Router,
    body::{Body, Bytes, to_bytes},
    extract::{Request, State},
    http::{Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::net::TcpListener;

async fn serve(router: Router) -> Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, router).await });
    Ok(url)
}

/// The largest bodies in bytes that went through a [`Front`].
#[derive(Clone, Copy, Debug, Default)]
pub struct Sizes {
    pub request: usize,
    /// Of the answers with a length.
    pub answer: usize,
    /// All answers together.
    pub answers: usize,
    /// Requests and answers that the platform did not let through.
    pub refused: usize,
}
#[derive(Default)]
struct Passed {
    target: String,
    sizes: Sizes,
}
/// The address of a server, which can have the limits of Vercel.
#[derive(Clone)]
pub struct Front {
    pub url: String,
    most: usize,
    passed: Arc<Mutex<Passed>>,
    client: reqwest::Client,
}
impl Front {
    pub async fn open(most: usize) -> Result<Self> {
        let mut front = Self {
            url: String::new(),
            most,
            passed: Arc::default(),
            client: reqwest::Client::new(),
        };
        front.url = serve(Router::new().fallback(pass).with_state(front.clone())).await?;
        Ok(front)
    }
    pub fn leads_to(&self, server: String) {
        self.passed.lock().unwrap().target = server;
    }
    pub fn sizes(&self) -> Sizes {
        self.passed.lock().unwrap().sizes
    }
    fn refuse(&self, status: StatusCode, code: &'static str) -> Response {
        self.passed.lock().unwrap().sizes.refused += 1;
        println!("the platform refuses: {code}");
        (status, code).into_response()
    }
}
async fn pass(State(front): State<Front>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    // It reads all of it, or the client could miss the answer.
    let body = to_bytes(body, usize::MAX).await.unwrap_or_default();
    if body.len() > front.most {
        let code = "FUNCTION_PAYLOAD_TOO_LARGE";
        return front.refuse(StatusCode::PAYLOAD_TOO_LARGE, code);
    }
    let url = {
        let mut passed = front.passed.lock().unwrap();
        passed.sizes.request = passed.sizes.request.max(body.len());
        format!("{}{}", passed.target, parts.uri)
    };
    let mut headers = parts.headers;
    headers.remove(header::HOST);
    let sent = front.client.request(parts.method.clone(), url);
    let sent = sent.headers(headers).body(body).send().await;
    let answer = match sent {
        Ok(answer) => answer,
        Err(error) => return (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    };
    let length = answer.headers().get(header::CONTENT_LENGTH);
    let length = length.and_then(|n| n.to_str().ok()?.parse().ok());
    if let Some(length) = length.filter(|_| parts.method != Method::HEAD) {
        if length > front.most {
            let code = "FUNCTION_RESPONSE_PAYLOAD_TOO_LARGE";
            return front.refuse(StatusCode::INTERNAL_SERVER_ERROR, code);
        }
        let mut passed = front.passed.lock().unwrap();
        passed.sizes.answer = passed.sizes.answer.max(length);
    }
    let mut reply = Response::builder().status(answer.status());
    *reply.headers_mut().unwrap() = answer.headers().clone();
    let passed = front.passed.clone();
    let blocks = futures::StreamExt::map(answer.bytes_stream(), move |block| {
        if let Ok(block) = &block {
            passed.lock().unwrap().sizes.answers += block.len();
        }
        block
    });
    reply.body(Body::from_stream(blocks)).unwrap()
}

/// One bucket in memory, with the calls of S3 that a server and its clients
/// make. It checks no signature.
#[derive(Clone, Default)]
pub struct Bucket {
    objects: Arc<Mutex<BTreeMap<String, Bytes>>>,
    uploads: Arc<Mutex<BTreeMap<String, BTreeMap<u32, Bytes>>>>,
    pub url: String,
}
impl Bucket {
    pub async fn open() -> Result<Self> {
        let mut bucket = Self::default();
        bucket.url = serve(Router::new().fallback(call).with_state(bucket.clone())).await?;
        Ok(bucket)
    }
}
async fn call(State(bucket): State<Bucket>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, usize::MAX).await.unwrap();
    let query = parts.uri.query().unwrap_or("");
    let query: BTreeMap<_, _> = url::form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect();
    // The first part of the path is the name of the bucket.
    let path = parts.uri.path().trim_start_matches('/');
    let key = path.split_once('/').map_or("", |(_, key)| key).to_owned();
    let xml = |text: String| ([(header::CONTENT_TYPE, "application/xml")], text).into_response();
    let stored = |size: usize| {
        let date = "Sat, 26 Dec 2026 12:00:00 GMT";
        [
            (header::ETAG, format!("\"{size}\"")),
            (header::LAST_MODIFIED, date.to_owned()),
        ]
    };
    let mut objects = bucket.objects.lock().unwrap();
    let mut uploads = bucket.uploads.lock().unwrap();
    match (parts.method, query.get("uploadId")) {
        (Method::POST, Some(id)) => {
            let blocks = uploads.remove(id).unwrap_or_default();
            objects.insert(
                key,
                blocks.into_values().collect::<Vec<_>>().concat().into(),
            );
            xml(
                "<CompleteMultipartUploadResult><ETag>\"1\"</ETag></CompleteMultipartUploadResult>"
                    .into(),
            )
        }
        (Method::POST, None) if query.contains_key("uploads") => {
            let id = uuid::Uuid::new_v4().to_string();
            uploads.insert(id.clone(), BTreeMap::new());
            xml(format!(
                "<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
            ))
        }
        (Method::POST, None) => {
            let text = String::from_utf8_lossy(&body);
            let keys = text.split("<Key>").skip(1);
            let removed = keys.map(|item| {
                let key = item.split('<').next().unwrap();
                objects.remove(key);
                format!("<Deleted><Key>{key}</Key></Deleted>")
            });
            let removed: String = removed.collect();
            xml(format!("<DeleteResult>{removed}</DeleteResult>"))
        }
        (Method::PUT, Some(id)) => {
            let part = query["partNumber"].parse().unwrap();
            let size = body.len();
            uploads.get_mut(id).unwrap().insert(part, body);
            stored(size).into_response()
        }
        (Method::PUT, None) => {
            let from = parts.headers.get("x-amz-copy-source");
            let Some(from) = from.map(|from| from.to_str().unwrap().trim_start_matches('/')) else {
                let size = body.len();
                objects.insert(key, body);
                return stored(size).into_response();
            };
            let Some(data) = objects.get(from.split_once('/').unwrap().1).cloned() else {
                return StatusCode::NOT_FOUND.into_response();
            };
            objects.insert(key, data);
            xml("<CopyObjectResult><ETag>\"1\"</ETag></CopyObjectResult>".into())
        }
        (Method::DELETE, _) => {
            objects.remove(&key);
            StatusCode::NO_CONTENT.into_response()
        }
        (Method::GET, _) if key.is_empty() => {
            let prefix = query.get("prefix").map_or("", String::as_str);
            let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
            let found = found.map(|(key, data)| {
                let size = data.len();
                format!("<Contents><Key>{key}</Key><Size>{size}</Size><LastModified>2026-12-26T12:00:00.000Z</LastModified><ETag>\"{size}\"</ETag></Contents>")
            });
            let found: String = found.collect();
            xml(format!(
                "<ListBucketResult><IsTruncated>false</IsTruncated>{found}</ListBucketResult>"
            ))
        }
        // Without its body, hyper keeps the length for HEAD.
        (Method::GET | Method::HEAD, _) => match objects.get(&key).cloned() {
            Some(data) => (stored(data.len()), data).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        },
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}
