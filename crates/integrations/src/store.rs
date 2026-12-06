//! Content-addressed asset storage on a local volume.
//!
//! `put` writes a temporary file, fsyncs it, verifies the checksum and renames
//! it into place, so a key is only ever returned for a finalized object. An
//! S3-compatible store implements the same `AssetStore` port.

use std::io::{self, ErrorKind};
use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use async_trait::async_trait;
use domain::ports::{AssetReader, AssetStore, StagedAsset};
use futures_util::{Stream, stream};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, ReadBuf};

const CHUNK: usize = 64 * 1024;

struct StagedPath(PathBuf);

impl Drop for StagedPath {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

struct StagedFile {
    tmp: StagedPath,
    dest: PathBuf,
    key: String,
    size: u64,
}

#[async_trait]
impl StagedAsset for StagedFile {
    async fn publish(self: Box<Self>) -> io::Result<(String, u64)> {
        let Self { tmp, dest, key, size } = *self;
        let dir = dest.parent().expect("key has a parent");
        tokio::fs::create_dir_all(dir).await?;
        tokio::fs::rename(&tmp.0, &dest).await?;
        // Sync bottom-up: the file entry, the shard entry, then the sha256 entry.
        // Another publisher may have created a directory without syncing it yet.
        for dir in dir.ancestors().take(3) {
            let dir = if dir.as_os_str().is_empty() { std::path::Path::new(".") } else { dir };
            tokio::fs::File::open(dir).await?.sync_all().await?;
        }
        Ok((key, size))
    }
}

/// Bridge HTTP body chunks into the storage port without collecting the body.
pub fn body_reader<S, B, E>(stream: S) -> impl AsyncRead + Unpin + Send
where
    S: Stream<Item = Result<B, E>> + Unpin + Send,
    B: AsRef<[u8]> + Unpin + Send,
{
    struct Reader<S, B> {
        stream: S,
        chunk: Option<B>,
        offset: usize,
    }
    impl<S, B, E> AsyncRead for Reader<S, B>
    where
        S: Stream<Item = Result<B, E>> + Unpin,
        B: AsRef<[u8]> + Unpin,
    {
        fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            if buf.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }
            loop {
                if let Some(chunk) = &this.chunk {
                    let remaining = &chunk.as_ref()[this.offset..];
                    if !remaining.is_empty() {
                        let n = remaining.len().min(buf.remaining());
                        buf.put_slice(&remaining[..n]);
                        this.offset += n;
                        return Poll::Ready(Ok(()));
                    }
                }
                this.chunk = match ready!(Pin::new(&mut this.stream).poll_next(cx)) {
                    Some(Ok(chunk)) => Some(chunk),
                    Some(Err(_)) => return Poll::Ready(Err(io::Error::new(ErrorKind::InvalidInput, "could not read artifact body"))),
                    None => return Poll::Ready(Ok(())),
                };
                this.offset = 0;
            }
        }
    }
    Reader { stream, chunk: None, offset: 0 }
}

pub fn asset_stream(reader: AssetReader) -> impl Stream<Item = io::Result<Vec<u8>>> + Send {
    stream::try_unfold(reader, |mut reader| async move {
        let mut chunk = Vec::with_capacity(CHUNK);
        let n = (&mut reader).take(CHUNK as u64).read_buf(&mut chunk).await?;
        Ok((n != 0).then_some((chunk, reader)))
    })
}

#[derive(Debug, Clone)]
pub struct LocalAssetStore {
    root: PathBuf,
}

impl LocalAssetStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    fn path(&self, key: &str) -> std::io::Result<PathBuf> {
        // Keys are `sha256/<2>/<64 hex>`; refuse anything else (no traversal).
        let bytes = key.as_bytes();
        let ok = bytes.len() == 74
            && bytes.starts_with(b"sha256/")
            && bytes[7..9] == bytes[10..12]
            && bytes[9] == b'/'
            && bytes[10..].iter().all(u8::is_ascii_hexdigit);
        if !ok {
            return Err(io::Error::new(ErrorKind::InvalidInput, "invalid asset key"));
        }
        Ok(self.root.join(key))
    }
}

#[async_trait]
impl AssetStore for LocalAssetStore {
    async fn put(&self, sha256: &str, bytes: &[u8]) -> std::io::Result<String> {
        self.stage_reader(sha256, &mut &*bytes, u64::MAX).await?.publish().await.map(|(key, _)| key)
    }

    async fn stage_reader(&self, sha256: &str, body: &mut (dyn AsyncRead + Unpin + Send), limit: u64) -> io::Result<Box<dyn StagedAsset>> {
        if sha256.len() != 64 || !sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(io::Error::new(ErrorKind::InvalidInput, "invalid asset digest"));
        }
        let key = format!("sha256/{}/{}", &sha256[..2], sha256);
        let dest = self.path(&key)?;
        let tmp_dir = self.root.join("tmp");
        tokio::fs::create_dir_all(&tmp_dir).await?;
        let path = tmp_dir.join(uuid::Uuid::new_v4().to_string());
        let (tmp, file) = tokio::task::spawn_blocking(move || {
            let file = std::fs::OpenOptions::new().write(true).create_new(true).open(&path)?;
            Ok::<_, io::Error>((StagedPath(path), file))
        })
        .await??;
        let mut f = tokio::fs::File::from_std(file);
        let mut digest = Sha256::new();
        let mut size = 0;
        let mut chunk = vec![0; CHUNK];
        loop {
            let n = body.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            size += n as u64;
            if size > limit {
                return Err(io::Error::new(ErrorKind::FileTooLarge, "artifact exceeds upload limit"));
            }
            digest.update(&chunk[..n]);
            f.write_all(&chunk[..n]).await?;
        }
        let actual = hex::encode(digest.finalize());
        if actual != sha256 {
            return Err(io::Error::new(ErrorKind::InvalidData, format!("uploaded bytes hash to {actual}, not {sha256}")));
        }
        f.flush().await?;
        f.sync_all().await?;
        drop(f);
        Ok(Box::new(StagedFile { tmp, dest, key, size }))
    }

    async fn get(&self, key: &str) -> std::io::Result<Vec<u8>> {
        tokio::fs::read(self.path(key)?).await
    }

    async fn open_verified(&self, key: &str, sha256: &str) -> io::Result<AssetReader> {
        let mut file = tokio::fs::File::open(self.path(key)?).await?;
        let mut digest = Sha256::new();
        let mut chunk = vec![0; CHUNK];
        loop {
            let n = file.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            digest.update(&chunk[..n]);
        }
        if hex::encode(digest.finalize()) != sha256 {
            return Err(io::Error::new(ErrorKind::InvalidData, "asset checksum mismatch"));
        }
        file.rewind().await?;
        Ok(Box::new(file))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn staged_stream_stops_at_the_limit_and_discards_failed_objects() {
        let dir = std::env::temp_dir().join(format!("ihub-store-{}", uuid::Uuid::new_v4()));
        let store = LocalAssetStore::new(&dir);
        let mut bytes = vec![b'a'; CHUNK];
        bytes.push(b'b');
        let sha = hex::encode(Sha256::digest(&bytes));
        let parts = || stream::iter([Ok::<_, io::Error>(&bytes[..0]), Ok(&bytes[..])]);
        let err = store.stage_reader(&sha, &mut body_reader(parts()), CHUNK as u64).await.err().expect("upload limit");
        assert_eq!(err.kind(), ErrorKind::FileTooLarge);
        assert!(tokio::fs::read_dir(dir.join("tmp")).await.unwrap().next_entry().await.unwrap().is_none());
        let staged = store.stage_reader(&sha, &mut body_reader(parts()), bytes.len() as u64).await.unwrap();
        let expected_key = format!("sha256/{}/{sha}", &sha[..2]);
        assert_eq!(store.get(&expected_key).await.unwrap_err().kind(), ErrorKind::NotFound);
        drop(staged);
        assert!(tokio::fs::read_dir(dir.join("tmp")).await.unwrap().next_entry().await.unwrap().is_none());
        assert_eq!(store.get(&expected_key).await.unwrap_err().kind(), ErrorKind::NotFound);
        let staged = store.stage_reader(&sha, &mut body_reader(parts()), bytes.len() as u64).await.unwrap();
        let (key, size) = staged.publish().await.unwrap();
        assert_eq!(size, bytes.len() as u64);
        let mut verified = store.open_verified(&key, &sha).await.unwrap();
        let mut received = Vec::new();
        verified.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, bytes);
        tokio::fs::remove_dir_all(dir).await.unwrap();
    }

    #[tokio::test]
    async fn put_is_content_addressed_and_rejects_bad_keys() {
        let dir = std::env::temp_dir().join(format!("ihub-store-{}", uuid::Uuid::new_v4()));
        let s = LocalAssetStore::new(&dir);
        let sha = hex::encode(Sha256::digest(b"hello"));
        let key = s.put(&sha, b"hello").await.unwrap();
        assert_eq!(s.put(&sha, b"hello").await.unwrap(), key);
        assert_eq!(s.get(&key).await.unwrap(), b"hello");
        assert!(s.put(&sha, b"other").await.is_err());
        assert!(s.get("../../etc/passwd").await.is_err());
        let _ = std::fs::remove_dir_all(dir);
    }
}
