//! Direct, whole-object storage. File names never contain user input. A
//! reader opens the file while publication is excluded, then keeps that
//! inode through the entire send, even across rename or unlink.

use crate::config::CacheOnlyConfig;
use crate::http::{Connection, Framing, RequestHead, Response, split_path};
use crate::log;
use crate::node_engine::{NodeEngine, SharedNode};
use crate::protocol::{self, Forward, NodeAnswer};
use crate::server::{cacheable, error, local_response};
use crate::zero_copy;
use base64::prelude::*;
use bytes::Bytes;
use s3_accelerator_core::Time;
use s3_accelerator_core::cache_only::{Cache, Refused, Value};
use s3_accelerator_core::s3::{Answer, ETag, ObjectKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::fd::AsFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{OnceCell, RwLock};
use tokio::task::spawn_blocking;
use xxhash_rust::xxh3::xxh3_64;

/// Do not acknowledge S3 write options we cannot honor, such as encryption,
/// object locks, tags, append offsets or conditional deletes.
fn write_headers(head: &RequestHead) -> bool {
    let put = head.method == "PUT";
    head.headers.iter().all(|(name, value)| {
        let name = name.to_ascii_lowercase();
        match name.as_str() {
            "if-match"
            | "if-none-match"
            | "if-modified-since"
            | "if-unmodified-since"
            | "content-md5"
            | "content-range" => false,
            "content-encoding" => !value
                .split(',')
                .any(|s| s.trim().eq_ignore_ascii_case("aws-chunked")),
            "x-amz-content-sha256" => {
                value == crate::sigv4::UNSIGNED_PAYLOAD
                    || (value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()))
            }
            "x-amz-date" | "x-amz-security-token" | "x-amz-user-agent" => true,
            "x-amz-sdk-checksum-algorithm" => {
                put && value.eq_ignore_ascii_case("CRC32")
                    && head.header("x-amz-checksum-crc32").is_some()
            }
            "x-amz-checksum-crc32" => put,
            _ => !name.starts_with("x-amz-") || (put && name.starts_with("x-amz-meta-")),
        }
    })
}

pub(crate) fn supported(head: &RequestHead, key: &str, len: u64) -> bool {
    if key.is_empty() || head.header("x-amz-copy-source").is_some() {
        return false;
    }
    let plain = head
        .query
        .split('&')
        .all(|p| p.is_empty() || p.starts_with("x-id="));
    match head.method.as_str() {
        "GET" | "HEAD" => len == 0,
        "DELETE" => plain && len == 0 && write_headers(head),
        "PUT" => plain && write_headers(head),
        _ => false,
    }
}

fn now() -> Time {
    Time(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64,
    )
}

fn path(dir: &Path, key: &ObjectKey) -> PathBuf {
    let mut hash = Sha256::new();
    hash.update((key.bucket.len() as u64).to_le_bytes());
    hash.update(&key.bucket);
    hash.update(&key.key);
    dir.join(format!("{}.value", hex::encode(hash.finalize())))
}

pub(crate) struct Storage {
    dir: PathBuf,
    config: CacheOnlyConfig,
    index: RefCell<Cache>,
    /// First readers of a recovered file share one digest check. A new
    /// publication detaches it, even when the content has the same ETag.
    unverified: RefCell<BTreeMap<ObjectKey, Arc<OnceCell<bool>>>>,
    next: Cell<u64>,
    /// Serialize directory changes with opens, never with streaming bodies.
    files: Arc<RwLock<()>>,
}

/// The file contains body, JSON, JSON checksum and JSON length. Only a
/// successful full-body write can move a staging file into this namespace.
#[derive(Serialize, Deserialize)]
struct Record {
    bucket: String,
    key: String,
    size: u64,
    digest: String,
    headers: Vec<(String, String)>,
    expires: Option<u64>,
}

impl Record {
    fn key(&self) -> ObjectKey {
        ObjectKey {
            bucket: self.bucket.clone(),
            key: self.key.clone(),
        }
    }

    fn value(self) -> Value {
        Value {
            size: self.size,
            etag: ETag(format!("\"{}\"", self.digest)),
            headers: self.headers,
            expires: self.expires.map(Time),
        }
    }

    fn write(&self, file: &mut File) -> io::Result<()> {
        let metadata = serde_json::to_vec(self)?;
        file.write_all(&metadata)?;
        file.write_all(&xxh3_64(&metadata).to_le_bytes())?;
        file.write_all(&(metadata.len() as u64).to_le_bytes())
    }

    fn recover(path: &Path) -> io::Result<Record> {
        let mut file = File::open(path)?;
        let end = file.seek(SeekFrom::End(-16))?;
        let mut footer = [0; 16];
        file.read_exact(&mut footer)?;
        let length = u64::from_le_bytes(footer[8..].try_into().unwrap());
        if length > end || length > 1 << 20 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        file.seek(SeekFrom::Start(end - length))?;
        let mut metadata = vec![0; length as usize];
        file.read_exact(&mut metadata)?;
        if xxh3_64(&metadata).to_le_bytes() != footer[..8] {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let record: Record = serde_json::from_slice(&metadata)?;
        if record.size != end - length {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(record)
    }

    fn verify(file: File, etag: &ETag, size: u64) -> io::Result<bool> {
        let mut digest = Sha256::new();
        let mut body = file.take(size);
        let mut buffer = vec![0; 256 << 10];
        loop {
            let read = body.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            digest.update(&buffer[..read]);
        }
        Ok(body.limit() == 0 && hex::encode(digest.finalize()) == etag.0.trim_matches('"'))
    }
}

fn discard(dir: &Path, keys: Vec<ObjectKey>) {
    for key in keys {
        if let Err(error) = fs::remove_file(path(dir, &key))
            && error.kind() != io::ErrorKind::NotFound
        {
            log!(Warn, "removing a cache-only file failed", error = error);
        }
    }
}

impl Storage {
    /// Runs once on a startup worker, before handing the index to its owner.
    pub(crate) fn open(dir: PathBuf, config: CacheOnlyConfig) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        let mut index = Cache::new(config.capacity_bytes, config.max_objects);
        let mut unverified = BTreeMap::new();
        for item in fs::read_dir(&dir)? {
            let item = item?;
            if !item.file_type()?.is_file() {
                continue;
            }
            let file = item.path();
            match file.extension().and_then(|s| s.to_str()) {
                Some("upload") => fs::remove_file(file)?,
                Some("value") => {
                    if let Ok(record) = Record::recover(&file)
                        && config.buckets.contains_key(&record.bucket)
                        && record.size <= config.capacity_bytes
                        && path(&dir, &record.key()) == file
                    {
                        let key = record.key();
                        unverified.insert(key.clone(), Arc::new(OnceCell::new()));
                        let at = now();
                        let mut pending = Some((key, record.value()));
                        while let Some((key, value)) = pending {
                            let batch = index.publish(at, key, value);
                            for victim in &batch.discarded {
                                unverified.remove(victim);
                            }
                            discard(&dir, batch.discarded);
                            pending = batch.pending;
                        }
                    } else {
                        fs::remove_file(file)?;
                    }
                }
                _ => {}
            }
        }
        Ok(Self {
            dir,
            config,
            index: RefCell::new(index),
            unverified: RefCell::new(unverified),
            next: Cell::new(0),
            files: Arc::default(),
        })
    }

    pub(crate) fn idle(&self) -> bool {
        self.index.borrow().idle()
    }

    pub(crate) fn tick(&self) {
        let Ok(guard) = self.files.clone().try_write_owned() else {
            return;
        };
        let expired = self.index.borrow_mut().expire(now());
        if !expired.is_empty() {
            for key in &expired {
                self.unverified.borrow_mut().remove(key);
            }
            let dir = self.dir.clone();
            spawn_blocking(move || {
                discard(&dir, expired);
                drop(guard);
            });
        }
    }

    async fn read(&self, head: &RequestHead, key: ObjectKey) -> io::Result<Reply> {
        let Some(mut request) = cacheable(head, &key.bucket, &key.key) else {
            return Ok(unsupported());
        };
        request.range = request.range.filter(|range| range.is_valid());
        let guard = self.files.read().await;
        let answer = self.index.borrow_mut().read(now(), &request);
        let (answer, first) = match answer {
            Answer::Head(answer) => return Ok((local_response(&answer, head), None)),
            Answer::Body { head, first, .. } => (head, first),
        };
        let response = local_response(&answer, head);
        if response.status >= 400 {
            return Ok((response, None));
        }
        let missing = || {
            (
                error(404, "NoSuchKey", "The specified key does not exist."),
                None,
            )
        };
        let file = path(&self.dir, &key);
        let file = match spawn_blocking(move || File::open(file)).await? {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.index.borrow_mut().delete(&key);
                self.unverified.borrow_mut().remove(&key);
                return Ok(missing());
            }
            Err(e) => return Err(e),
        };
        let check = self.unverified.borrow().get(&key).cloned();
        drop(guard);
        if let Some(check) = check {
            // The open descriptor pins this version. Never hold up a PUT
            // (even to this key) while reading a large recovered body.
            let valid = check
                .get_or_try_init(|| async {
                    let size = answer
                        .content_range
                        .map_or(answer.content_length, |r| r.size);
                    let tag = answer.etag.expect("a cached body has an ETag");
                    let reader = file.try_clone()?;
                    spawn_blocking(move || Record::verify(reader, &tag, size)).await?
                })
                .await?;
            let _guard = self.files.write().await;
            if self
                .unverified
                .borrow()
                .get(&key)
                .is_some_and(|c| Arc::ptr_eq(c, &check))
            {
                self.unverified.borrow_mut().remove(&key);
                if !valid {
                    self.remove(&key).await?;
                }
            }
            if !valid {
                return Ok(missing());
            }
        }
        Ok((response, Some((file, first))))
    }

    /// The caller holds the publication lock.
    async fn remove(&self, key: &ObjectKey) -> io::Result<()> {
        self.index.borrow_mut().delete(key);
        self.unverified.borrow_mut().remove(key);
        let file = path(&self.dir, key);
        if let Err(e) = spawn_blocking(move || fs::remove_file(file)).await?
            && e.kind() != io::ErrorKind::NotFound
        {
            return Err(e);
        }
        Ok(())
    }

    async fn delete(&self, key: ObjectKey) -> io::Result<Reply> {
        let _guard = self.files.write().await;
        self.remove(&key).await?;
        Ok((empty(204, Vec::new()), None))
    }

    async fn put(
        &self,
        engine: &SharedNode,
        connection: &mut Connection,
        head: &RequestHead,
        key: ObjectKey,
        size: u64,
    ) -> io::Result<Reply> {
        if let Err(reason) = self.index.borrow_mut().reserve(size) {
            let response = match reason {
                Refused::TooLarge => {
                    error(413, "EntityTooLarge", "The value exceeds cache capacity.")
                }
                Refused::Busy => error(503, "SlowDown", "The upload budget is in use."),
            };
            return Ok((response, None));
        }
        let upload = self.next.get();
        self.next.set(upload + 1);
        let staging = self.dir.join(format!("{upload}.upload"));
        let result = self
            .stage(engine, connection, head, &key, size, staging.clone())
            .await;
        self.index.borrow_mut().release(size);
        if !matches!(&result, Ok((response, _)) if response.status == 200) {
            let _ = spawn_blocking(move || fs::remove_file(staging)).await;
        }
        result
    }

    async fn stage(
        &self,
        engine: &SharedNode,
        connection: &mut Connection,
        head: &RequestHead,
        key: &ObjectKey,
        size: u64,
        staging: PathBuf,
    ) -> io::Result<Reply> {
        let temp = staging.clone();
        let mut file = spawn_blocking(move || File::create_new(temp)).await??;
        let mut digest = Sha256::new();
        let mut crc = crc32fast::Hasher::new();
        let mut remaining = size;
        while remaining > 0 {
            let len = remaining.min(1 << 20);
            let bytes = tokio::time::timeout(zero_copy::IDLE, connection.read_body(len))
                .await
                .map_err(|_| io::ErrorKind::TimedOut)??;
            (file, digest, crc) = spawn_blocking(move || {
                digest.update(&bytes);
                crc.update(&bytes);
                file.write_all(&bytes)?;
                Ok::<_, io::Error>((file, digest, crc))
            })
            .await??;
            remaining -= len;
        }
        let crc = BASE64_STANDARD.encode(crc.finalize().to_be_bytes());
        if head
            .header("x-amz-checksum-crc32")
            .is_some_and(|given| given != crc)
        {
            return Ok((error(400, "BadDigest", "The CRC32 does not match."), None));
        }
        let mut headers: Vec<_> = head
            .headers
            .iter()
            .filter(|(name, _)| {
                name.starts_with("x-amz-meta-")
                    || matches!(
                        name.as_str(),
                        "content-type"
                            | "content-disposition"
                            | "content-encoding"
                            | "content-language"
                            | "cache-control"
                            | "expires"
                    )
            })
            .cloned()
            .collect();
        headers.push(("x-amz-checksum-crc32".into(), crc.clone()));
        let _guard = self.files.write().await;
        if !NodeEngine::owns(engine, key) {
            return Ok(unavailable());
        }
        let expires = self.config.buckets[&key.bucket]
            .ttl_ms
            .map(|ttl| now().0.saturating_add(ttl));
        let record = Record {
            bucket: key.bucket.clone(),
            key: key.key.clone(),
            size,
            expires,
            digest: hex::encode(digest.finalize()),
            headers,
        };
        let dest = path(&self.dir, key);
        let record = spawn_blocking(move || {
            record.write(&mut file)?;
            fs::rename(staging, dest)?;
            Ok::<_, io::Error>(record)
        })
        .await??;
        let value = record.value();
        let headers = vec![
            ("etag".into(), value.etag.0.clone()),
            ("x-amz-checksum-crc32".into(), crc),
        ];
        self.unverified.borrow_mut().remove(key);
        // Keep the write guard across batches. A reader must never pair
        // the old index entry with the file we just renamed. Release the
        // RefCell between steps so other uploads can reserve staging space.
        let at = now();
        let mut pending = Some((key.clone(), value));
        while let Some((key, value)) = pending {
            let batch = self.index.borrow_mut().publish(at, key, value);
            if !batch.discarded.is_empty() {
                for victim in &batch.discarded {
                    self.unverified.borrow_mut().remove(victim);
                }
                let dir = self.dir.clone();
                spawn_blocking(move || discard(&dir, batch.discarded)).await?;
            }
            pending = batch.pending;
            if pending.is_some() {
                tokio::task::yield_now().await;
            }
        }
        Ok((empty(200, headers), None))
    }
}

type Reply = (Response, Option<(File, u64)>);

fn unsupported() -> Reply {
    (
        error(501, "NotImplemented", "unsupported cache-only operation"),
        None,
    )
}

fn unavailable() -> Reply {
    (
        error(503, "ServiceUnavailable", "The cache owner is unavailable."),
        None,
    )
}

fn empty(status: u16, headers: Vec<(String, String)>) -> Response {
    Response {
        status,
        headers,
        content_length: 0,
        body: Bytes::new(),
    }
}

pub(crate) async fn serve(
    connection: &mut Connection,
    engine: &SharedNode,
    forward: Forward,
    keep_alive: bool,
) -> io::Result<bool> {
    let (bucket, key) = split_path(&forward.path);
    let key = ObjectKey { bucket, key };
    let head = RequestHead {
        method: forward.method,
        path: forward.path,
        query: forward.query,
        headers: forward.headers,
        keep_alive,
    };
    let storage = engine.borrow().cache_only.clone();
    let result = match storage {
        Some(storage)
            if storage.config.buckets.contains_key(&key.bucket)
                && NodeEngine::owns(engine, &key) =>
        {
            match head.method.as_str() {
                "GET" | "HEAD" => storage.read(&head, key).await,
                "DELETE" => storage.delete(key).await,
                "PUT" => {
                    storage
                        .put(engine, connection, &head, key, forward.len)
                        .await
                }
                _ => Ok(unsupported()),
            }
        }
        _ => Ok(unavailable()),
    };
    let (mut response, body) = result.unwrap_or_else(|e| {
        log!(Warn, "cache-only storage failed", error = e);
        unavailable()
    });
    if head.method == "HEAD" && !response.body.is_empty() {
        response.body = Bytes::new();
        response.content_length = 0;
    }
    let keep_alive = keep_alive && (forward.len == 0 || response.status == 200);
    let answer = NodeAnswer::Forwarded {
        status: response.status,
        headers: response.headers,
        length: Some(response.content_length),
    };
    let (status, headers) = protocol::encode_answer(&answer, NodeEngine::versions(engine));
    match body {
        Some((file, offset)) => {
            let len = response.content_length;
            connection
                .write_response_head_more(status, &headers, Framing::Length(len), keep_alive)
                .await?;
            let socket = connection.stream().as_fd().try_clone_to_owned()?;
            spawn_blocking(move || zero_copy::send_file(&socket, &file, offset, len)).await??;
        }
        None => {
            let framing = Framing::Length(response.body.len() as u64);
            connection
                .write_head_and_body(status, &headers, framing, keep_alive, &response.body)
                .await?;
        }
    }
    if !keep_alive && forward.len > 0 {
        connection.linger().await;
    }
    Ok(keep_alive)
}
