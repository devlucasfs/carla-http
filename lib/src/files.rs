//! Files as responses: type, cache (ETag) and pieces (Range).

use std::{
    fs::File,
    io::{Seek, SeekFrom},
    path::{Component, Path, PathBuf},
    time::UNIX_EPOCH,
};

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Response, StatusCode, header};
use percent_encoding::{NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};

use crate::reply::Reply;

pub struct Opened {
    file: File,
    size: u64,
    etag: String,
    kind: &'static str,
}

fn kind(path: &Path) -> &'static str {
    let extension = path.extension().and_then(|text| text.to_str()).unwrap_or("");
    match extension.to_ascii_lowercase().as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "json" | "map" => "application/json",
        "txt" | "log" => "text/plain; charset=utf-8",
        "md" => "text/markdown; charset=utf-8",
        "csv" => "text/csv; charset=utf-8",
        "xml" => "application/xml",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "avif" => "image/avif",
        "ico" => "image/x-icon",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        "mp3" => "audio/mpeg",
        "ogg" => "audio/ogg",
        "wav" => "audio/wav",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "pdf" => "application/pdf",
        "zip" => "application/zip",
        "gz" => "application/gzip",
        "wasm" => "application/wasm",
        _ => "application/octet-stream",
    }
}

impl Opened {
    /// Only a regular file: opening a pipe would wait for who writes to it.
    pub fn open(path: &Path) -> Option<Self> {
        if !std::fs::metadata(path).ok()?.is_file() { return None; }
        let file = File::open(path).ok()?;
        let data = file.metadata().ok()?;
        let changed = data.modified().ok()?.duration_since(UNIX_EPOCH).ok()?.as_nanos();
        let etag = format!("\"{changed:x}-{:x}\"", data.len());
        Some(Self { file, size: data.len(), etag, kind: kind(path) })
    }

    /// `response` has the status and the headers that the service chose.
    pub fn respond(
        mut self, method: &Method, request: &HeaderMap, response: Response<()>,
    ) -> Response<Reply> {
        let (mut parts, ()) = response.into_parts();
        let mut start = 0;
        let mut size = self.size;

        let headers = &mut parts.headers;
        headers.entry(header::CONTENT_TYPE).or_insert(HeaderValue::from_static(self.kind));
        headers.entry(header::X_CONTENT_TYPE_OPTIONS).or_insert(HeaderValue::from_static("nosniff"));

        if parts.status == StatusCode::OK && matches!(*method, Method::GET | Method::HEAD) {
            headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            if let Ok(etag) = HeaderValue::from_str(&self.etag) { headers.insert(header::ETAG, etag); }

            let get = |name| request.get(name).and_then(|value| value.to_str().ok());
            let known = get(header::IF_NONE_MATCH).is_some_and(|list| list.split(',')
                .map(|etag| etag.trim().trim_start_matches("W/"))
                .any(|etag| etag == "*" || etag == self.etag));
            if known {
                headers.remove(header::CONTENT_TYPE);
                parts.status = StatusCode::NOT_MODIFIED;
                return Response::from_parts(parts, Reply::Full(Bytes::new()));
            }

            // A piece of another version of the file would be joined with the wrong one
            let same = get(header::IF_RANGE).is_none_or(|etag| etag == self.etag);
            let range = get(header::RANGE)
                .filter(|_| same && method == Method::GET)
                .map_or(Range::All, |range| Range::parse(range, self.size));
            match range {
                Range::All => {}
                Range::Piece(first, last) => {
                    start = first;
                    size = last - first + 1;
                    parts.status = StatusCode::PARTIAL_CONTENT;
                    if let Ok(range) = format!("bytes {first}-{last}/{}", self.size).parse() {
                        headers.insert(header::CONTENT_RANGE, range);
                    }
                }
                Range::Outside => {
                    parts.status = StatusCode::RANGE_NOT_SATISFIABLE;
                    if let Ok(range) = format!("bytes */{}", self.size).parse() {
                        headers.insert(header::CONTENT_RANGE, range);
                    }
                    return Response::from_parts(parts, Reply::Full(Bytes::new()));
                }
            }
        }

        if start > 0 && self.file.seek(SeekFrom::Start(start)).is_err() {
            parts.status = StatusCode::INTERNAL_SERVER_ERROR;
            return Response::from_parts(parts, Reply::Full(Bytes::new()));
        }
        let file = tokio::fs::File::from_std(self.file);
        Response::from_parts(parts, Reply::File { file, left: size })
    }
}

#[derive(Debug, PartialEq)]
enum Range { All, Piece(u64, u64), Outside }

impl Range {
    /* What isn't understood, and several pieces at once, get the whole file, as the RFC allows */
    fn parse(text: &str, size: u64) -> Self {
        let Some((first, last)) = text.strip_prefix("bytes=").and_then(|range| range.split_once('-'))
        else { return Self::All };
        match (first.trim().parse::<u64>(), last.trim().parse::<u64>()) {
            (Ok(first), Ok(last)) if last < first => Self::All,
            (Ok(first), _) if first >= size => Self::Outside,
            (Ok(first), Ok(last)) => Self::Piece(first, last.min(size - 1)),
            (Ok(first), Err(_)) if last.trim().is_empty() => Self::Piece(first, size - 1),
            (Err(_), Ok(count)) if first.trim().is_empty() => {
                if count == 0 || size == 0 { Self::Outside }
                else { Self::Piece(size.saturating_sub(count), size - 1) }
            }
            _ => Self::All,
        }
    }
}

/// The header that makes a browser save the response with a name.
pub fn attachment(name: &str) -> Option<HeaderValue> {
    let simple: String = name.chars()
        .map(|c| if c.is_ascii_graphic() && !"\"\\/".contains(c) || c == ' ' { c } else { '_' })
        .collect();
    let full = utf8_percent_encode(name, NON_ALPHANUMERIC);
    HeaderValue::from_str(&format!("attachment; filename=\"{simple}\"; filename*=UTF-8''{full}")).ok()
}

/// A folder, served as it is.
#[derive(Clone)]
pub struct Folder(PathBuf);

impl Folder {
    pub fn new(path: &str) -> Option<Self> {
        let path = std::fs::canonicalize(path).ok()?;
        path.is_dir().then_some(Self(path))
    }

    /// `rest` is what comes in the URL after the prefix. It blocks.
    pub fn respond(&self, method: &Method, path: &str, rest: &str, request: &HeaderMap) -> Response<Reply> {
        let answer = |status| {
            let mut response = Response::new(Reply::Full(Bytes::new()));
            *response.status_mut() = status;
            response
        };
        if !matches!(*method, Method::GET | Method::HEAD) {
            let mut response = answer(StatusCode::METHOD_NOT_ALLOWED);
            response.headers_mut().insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
            return response;
        }

        let Some(mut found) = self.find(rest) else { return answer(StatusCode::NOT_FOUND) };
        if found.is_dir() {
            // Without the `/`, the relative links of the page would be wrong
            if !path.ends_with('/') {
                let mut response = answer(StatusCode::PERMANENT_REDIRECT);
                // `//host/` would be another site
                let path = format!("/{}/", path.trim_start_matches('/'));
                if let Ok(path) = HeaderValue::from_str(&path) {
                    response.headers_mut().insert(header::LOCATION, path);
                }
                return response;
            }
            match self.find(&format!("{rest}/index.html")) {
                Some(index) => found = index,
                None => return answer(StatusCode::NOT_FOUND),
            }
        }
        match Opened::open(&found) {
            Some(file) => file.respond(method, request, Response::new(())),
            None => answer(StatusCode::NOT_FOUND),
        }
    }

    /* Nothing hidden (`.env`, `.git`) and nothing outside, not even through a link */
    fn find(&self, rest: &str) -> Option<PathBuf> {
        let rest = percent_decode_str(rest).decode_utf8().ok()?;
        let mut path = self.0.clone();
        for part in Path::new(rest.trim_start_matches('/')).components() {
            match part {
                Component::Normal(name) if !name.as_encoded_bytes().starts_with(b".") => path.push(name),
                _ => return None,
            }
        }
        std::fs::canonicalize(path).ok().filter(|path| path.starts_with(&self.0))
    }
}

#[test]
fn ranges() {
    let parse = |text| Range::parse(text, 10);
    assert_eq!(parse("bytes=2-4"), Range::Piece(2, 4));
    assert_eq!(parse("bytes=2-"), Range::Piece(2, 9));
    assert_eq!(parse("bytes=-3"), Range::Piece(7, 9));
    assert_eq!(parse("bytes=-30"), Range::Piece(0, 9));
    assert_eq!(parse("bytes=0-99"), Range::Piece(0, 9));
    for outside in ["bytes=10-", "bytes=10-12", "bytes=-0"] { assert_eq!(parse(outside), Range::Outside); }
    for all in ["bytes=4-2", "bytes=0-1,3-4", "lines=1-2", "bytes=", "bytes=-", "bytes=a-b"] {
        assert_eq!(parse(all), Range::All);
    }
    assert_eq!(Range::parse("bytes=0-", 0), Range::Outside);
}
