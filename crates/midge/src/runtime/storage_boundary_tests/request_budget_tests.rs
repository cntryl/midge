//! Request budgets over each provider's native upload paths, against a small in-process object store.

use base64::Engine as _;
use cntryl_midge_core::common::OperationDeadline;
use cntryl_midge_storage::cloud::native_http::{NativeHttpServer, Request, Response};
use cntryl_midge_storage::cloud::CloudStorage;
use cntryl_midge_storage::config::{S3CompatibleConfig, S3CredentialSource};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// The wire protocol the in-process store speaks.
#[derive(Clone, Copy, Debug)]
enum Dialect {
    S3,
    Azure,
    GcsXml,
}

impl Dialect {
    fn backend(self, endpoint: String) -> Arc<dyn cntryl_midge_storage::cloud::CloudBackend> {
        match self {
            Self::S3 => {
                let config = S3CompatibleConfig::new(
                    "bucket",
                    "us-east-1",
                    endpoint,
                    S3CredentialSource::access_key("access", "secret"),
                )
                .with_checksum_receipts(true);
                cntryl_midge_storage::providers::resolve_s3_for_test(&config.into())
                    .unwrap()
                    .unwrap()
            }
            Self::Azure => cntryl_midge_storage::providers::azure_contract_backend(endpoint),
            Self::GcsXml => cntryl_midge_storage::providers::gcs_xml_contract_backend(endpoint),
        }
    }

    fn path(self, key: &str) -> String {
        match self {
            Self::S3 | Self::GcsXml => format!("/bucket/db/{key}"),
            Self::Azure => format!("/account/container/db/{key}"),
        }
    }

    fn precondition_fails(self, request: &Request, version: Option<usize>) -> bool {
        let header = |name: &str| header(request, name);
        match self {
            Self::S3 | Self::Azure => {
                let etag = version.map(|version| format!("\"{version}\""));
                header("if-match").is_some_and(|expected| Some(expected) != etag.as_deref())
                    || (header("if-none-match") == Some("*") && version.is_some())
            }
            Self::GcsXml => header("x-goog-if-generation-match")
                .is_some_and(|expected| expected.parse::<usize>().unwrap() != version.unwrap_or(0)),
        }
    }

    fn precondition_failed(self) -> Response {
        let mut response = Response::new(
            412,
            b"<Error><Code>PreconditionFailed</Code></Error>".to_vec(),
        );
        if matches!(self, Self::Azure) {
            response
                .headers
                .push(("x-ms-error-code".into(), "ConditionNotMet".into()));
        }
        response
    }

    fn put_status(self) -> u16 {
        match self {
            Self::S3 | Self::GcsXml => 200,
            Self::Azure => 201,
        }
    }

    fn identify(self, response: Response, version: usize) -> Response {
        let mut response = response.with_etag(version);
        if matches!(self, Self::GcsXml) {
            response
                .headers
                .push(("x-goog-generation".into(), version.to_string()));
        }
        response
    }

    /// The integrity header an upload sent, checked against its body.
    fn sent_checksum(self, request: &Request) -> Option<String> {
        let encode = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
        let (sent, expected) = match self {
            Self::S3 => (
                header(request, "x-amz-checksum-crc32c")?,
                encode(&crc32c::crc32c(&request.body).to_be_bytes()),
            ),
            Self::Azure => {
                use md5::Digest as _;
                (
                    header(request, "content-md5")?,
                    encode(&md5::Md5::digest(&request.body)),
                )
            }
            Self::GcsXml => (
                header(request, "x-goog-hash")?,
                format!(
                    "crc32c={}",
                    encode(&crc32c::crc32c(&request.body).to_be_bytes())
                ),
            ),
        };
        assert_eq!(sent, expected, "{self:?} upload integrity header");
        Some(sent.to_string())
    }

    /// The checksum header a confirmed upload answers with. GCS reports the
    /// hash of what it stored; S3 and Azure echo the hash they validated.
    fn receipt(self, sent: String, stored: &[u8], corrupt: bool) -> (String, String) {
        let corrupt_hash = || "AAAAAA==".to_string();
        match self {
            Self::S3 => (
                "x-amz-checksum-crc32c".into(),
                if corrupt { corrupt_hash() } else { sent },
            ),
            Self::Azure => (
                "Content-MD5".into(),
                if corrupt { corrupt_hash() } else { sent },
            ),
            Self::GcsXml => (
                "x-goog-hash".into(),
                format!(
                    "crc32c={}",
                    base64::engine::general_purpose::STANDARD
                        .encode(crc32c::crc32c(stored).to_be_bytes())
                ),
            ),
        }
    }
}

fn header<'a>(request: &'a Request, name: &str) -> Option<&'a str> {
    request
        .headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

struct State {
    dialect: Dialect,
    objects: HashMap<String, (Vec<u8>, usize)>,
    requests: Vec<(String, String)>,
    version_id: Option<&'static str>,
    /// Name each stored version, as a versioned bucket or container does.
    versioned: bool,
    omit_receipts: bool,
    corrupt_upload: bool,
    range_trace: Option<RangeTrace>,
}

#[derive(Default)]
struct RangeTrace {
    transfers: Vec<RangeTransfer>,
    reject_next: bool,
    replace_after: Option<(String, u64)>,
    before_reply: Option<Box<dyn FnOnce() + Send>>,
}

struct RangeTransfer {
    path: String,
    start: u64,
    requested_bytes: u64,
    bytes: u64,
    failed: bool,
}

impl State {
    fn list(&self, request: &Request) -> Option<Response> {
        if request.method != "GET" {
            return None;
        }
        let url = reqwest::Url::parse(&format!("http://fixture.invalid{}", request.path)).ok()?;
        let container = match self.dialect {
            Dialect::S3 | Dialect::GcsXml => "/bucket",
            Dialect::Azure => "/account/container",
        };
        if url.path().trim_end_matches('/') != container {
            return None;
        }
        let prefix = url
            .query_pairs()
            .find_map(|(name, value)| (name == "prefix").then_some(value))
            .unwrap_or_default();
        let container_path = format!("{container}/");
        let mut keys: Vec<_> = self
            .objects
            .keys()
            .filter_map(|path| path.strip_prefix(container_path.as_str()))
            .filter(|key| key.starts_with(prefix.as_ref()))
            .collect();
        keys.sort_unstable();
        let (open, item_open, item_close, close) = match self.dialect {
            Dialect::S3 | Dialect::GcsXml => (
                "<ListBucketResult>",
                "<Contents><Key>",
                "</Key></Contents>",
                "<IsTruncated>false</IsTruncated></ListBucketResult>",
            ),
            Dialect::Azure => (
                "<EnumerationResults><Blobs>",
                "<Blob><Name>",
                "</Name></Blob>",
                "</Blobs><NextMarker></NextMarker></EnumerationResults>",
            ),
        };
        let mut body = String::from(open);
        for key in keys {
            body.push_str(item_open);
            body.push_str(key);
            body.push_str(item_close);
        }
        body.push_str(close);
        Some(Response::new(200, body.into_bytes()))
    }

    fn name_version(&self, mut response: Response, version: usize) -> Response {
        let generated = self
            .versioned
            .then(|| format!("2026-06-01T17:01:{version:02}.0000000Z"));
        let name = match self.dialect {
            Dialect::S3 => "x-amz-version-id",
            Dialect::Azure => "x-ms-version-id",
            Dialect::GcsXml => return response,
        };
        if let Some(id) = self.version_id.map(str::to_owned).or(generated) {
            response.headers.push((name.into(), id));
        }
        response
    }
}

fn respond(state: &mut State, request: Request) -> Response {
    state
        .requests
        .push((request.method.clone(), request.path.clone()));
    // The trace is about tables. Cleanup and lease checks read other objects
    // in the background, whenever they are due.
    let tables = state.dialect.path("sst/");
    let range = header(&request, "range")
        .filter(|_| request.method == "GET" && request.path.starts_with(&tables));
    let (Some(trace), Some(range)) = (&mut state.range_trace, range) else {
        return respond_to_object(state, request);
    };
    let (start, end) = range
        .strip_prefix("bytes=")
        .unwrap()
        .split_once('-')
        .unwrap();
    let (start, end): (u64, u64) = (start.parse().unwrap(), end.parse().unwrap());
    let path = request.path.clone();
    let reject = std::mem::take(&mut trace.reject_next);
    let before_reply = trace.before_reply.take();
    let response = if reject {
        state.dialect.precondition_failed()
    } else {
        respond_to_object(state, request)
    };
    let failed = response.status != 206;
    let trace = state.range_trace.as_mut().unwrap();
    if !failed
        && trace
            .replace_after
            .as_ref()
            .is_some_and(|(key, offset)| key == &path && *offset == start)
    {
        trace.replace_after = None;
        state.objects.get_mut(&path).unwrap().1 += 1;
    }
    trace.transfers.push(RangeTransfer {
        path,
        start,
        requested_bytes: end - start + 1,
        bytes: if failed {
            0
        } else {
            response.body.len() as u64
        },
        failed,
    });
    if let Some(before_reply) = before_reply {
        before_reply();
    }
    response
}

fn respond_to_object(state: &mut State, request: Request) -> Response {
    let dialect = state.dialect;
    if let Some(response) = state.list(&request) {
        return response;
    }
    let existing = state.objects.get(&request.path);
    if dialect.precondition_fails(&request, existing.map(|(_, version)| *version)) {
        return dialect.precondition_failed();
    }
    if request.method == "PUT" {
        return put(state, request);
    }
    let Some((bytes, version)) = existing else {
        return Response::new(404, Vec::new());
    };
    let identify = |response| state.name_version(dialect.identify(response, *version), *version);
    if let Some(range) = header(&request, "range") {
        let (start, end) = range
            .strip_prefix("bytes=")
            .unwrap()
            .split_once('-')
            .unwrap();
        let start: usize = start.parse().unwrap();
        let end: usize = end.parse().unwrap();
        let mut response = identify(Response::new(206, bytes[start..=end].to_vec()));
        response.headers.push((
            "Content-Range".into(),
            format!("bytes {start}-{end}/{}", bytes.len()),
        ));
        return response;
    }
    identify(Response::new(200, bytes.clone()))
}

fn put(state: &mut State, request: Request) -> Response {
    let dialect = state.dialect;
    let sent = dialect.sent_checksum(&request);
    let version = state
        .objects
        .get(&request.path)
        .map_or(1, |(_, version)| version + 1);
    let corrupt = state.corrupt_upload && request.path.contains("/wal/");
    let body = if corrupt {
        b"corrupted".to_vec()
    } else {
        request.body
    };
    let mut response = dialect.identify(Response::new(dialect.put_status(), Vec::new()), version);
    if let Some(sent) = sent.filter(|_| !state.omit_receipts) {
        response.headers.push(dialect.receipt(sent, &body, corrupt));
    }
    state.objects.insert(request.path, (body, version));
    state.name_version(response, version)
}

struct Fixture {
    dialect: Dialect,
    server: NativeHttpServer,
    state: Arc<Mutex<State>>,
    directory: tempfile::TempDir,
}

impl Fixture {
    fn new(dialect: Dialect) -> Self {
        let state = Arc::new(Mutex::new(State {
            dialect,
            objects: HashMap::new(),
            requests: Vec::new(),
            version_id: None,
            versioned: false,
            omit_receipts: false,
            corrupt_upload: false,
            range_trace: None,
        }));
        let served = Arc::clone(&state);
        Self {
            dialect,
            server: NativeHttpServer::start(move |_, request| {
                let mut state = served.lock().unwrap();
                Some(respond(&mut state, request))
            }),
            state,
            directory: tempfile::tempdir().unwrap(),
        }
    }

    fn object(&self, key: &str) -> (Vec<u8>, usize) {
        self.state.lock().unwrap().objects[&self.dialect.path(key)].clone()
    }

    fn backend(&self) -> Arc<dyn cntryl_midge_storage::cloud::CloudBackend> {
        self.dialect.backend(self.server.endpoint.clone())
    }
}

mod selected_tables;
