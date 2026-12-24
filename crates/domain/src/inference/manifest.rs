//! Compile the complete Atlas-style file inventory, not just the first model shard.
use crate::{DResult, hash, invalid};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FilePin {
    pub repo: String,
    pub rev: String,
    pub file: String,
    #[serde(alias = "sizeBytes")]
    pub size_bytes: u64,
    pub sha256: String,
}

impl FilePin {
    fn basename(&self) -> &str {
        self.file.rsplit_once('/').map_or(&self.file, |(_, name)| name)
    }

    fn is_projector(&self) -> bool {
        let name = self.basename();
        name.starts_with("mmproj") && name.ends_with(".gguf")
    }

    // GGUF and safetensors convention: name-00001-of-00012.ext.
    fn shard_parts(&self) -> Option<(&str, &str)> {
        self.file.rsplit_once("-of-").filter(|(_, tail)| tail.as_bytes().first().is_some_and(u8::is_ascii_digit))
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub files: Vec<FilePin>,
    /// Supplied by the model/adapter recipe, independently of the resolved pins.
    pub required_files: BTreeSet<String>,
    pub license_accepted: bool,
    pub allowed_regions: BTreeSet<String>,
    pub backend_image_digest: String,
    #[serde(alias = "ctxSize")]
    pub ctx_size: u32,
    pub vram_mib: u32,
    pub quantization: String,
}

fn hex(value: &str, len: usize) -> bool {
    value.len() == len && value.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
fn component(s: &str) -> bool {
    !matches!(s, "" | "." | "..") && s.bytes().all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
}
impl Manifest {
    pub(super) fn has_model(&self, revision: &str, projector: Option<&str>, vision: bool) -> bool {
        let model = self.files.iter().any(|pin| {
            let name = pin.basename();
            pin.rev == revision
                && Some(pin.sha256.as_str()) != projector
                && !pin.is_projector()
                && (!vision || name.ends_with(".gguf") || name.ends_with(".safetensors"))
        });
        if !vision || !model {
            return model;
        }
        // The pin must identify one complete projector, not a shard or a copy
        // of another file under a projector name.
        let mut matches = self.files.iter().filter(|pin| Some(pin.sha256.as_str()) == projector);
        matches.next().is_some_and(|pin| pin.is_projector() && pin.shard_parts().is_none()) && matches.next().is_none()
    }

    pub fn compile(&mut self) -> DResult<String> {
        let bad = || invalid("invalid_manifest", "incomplete inventory, mutable reference or invalid serving policy");
        if !self.license_accepted
            || self.allowed_regions.is_empty()
            || self.allowed_regions.iter().any(|r| !component(r))
            || self.ctx_size == 0
            || self.quantization.trim().is_empty()
            || self.files.is_empty()
            || !self.backend_image_digest.strip_prefix("sha256:").is_some_and(|s| hex(s, 64))
        {
            return Err(bad());
        }
        self.files.sort_by(|a, b| a.file.cmp(&b.file));
        if !self.files.iter().map(|pin| &pin.file).eq(&self.required_files) {
            return Err(bad());
        }
        let mut shards = BTreeMap::new();
        for p in &self.files {
            if !hex(&p.rev, 40)
                || !hex(&p.sha256, 64)
                || p.size_bytes == 0
                || p.file.split('/').next() == Some("COMPLETE.json")
                || p.file.match_indices('/').any(|(i, _)| self.required_files.contains(&p.file[..i]))
                || !p.file.split('/').all(component)
                || !p.repo.split_once('/').is_some_and(|(owner, name)| component(owner) && component(name) && name != "main")
            {
                return Err(bad());
            }
            if let Some((head, tail)) = p.shard_parts() {
                let (prefix, n) = head.rsplit_once('-').ok_or_else(bad)?;
                let (count, ext) = tail.split_once('.').ok_or_else(bad)?;
                let n = n.parse::<usize>().map_err(|_| bad())?;
                let count = count.parse::<usize>().map_err(|_| bad())?;
                let (total, seen) = shards.entry((prefix, ext, &p.repo, &p.rev)).or_insert_with(|| (count, BTreeSet::new()));
                if *total != count || n == 0 || n > count || !seen.insert(n) {
                    return Err(bad());
                }
            }
        }
        if shards.values().any(|(total, seen)| seen.len() != *total) {
            return Err(bad());
        }
        let json = serde_json::to_value(self).map_err(|_| bad())?;
        Ok(hash::sha256_hex(hash::canonical_json(&json).as_bytes()))
    }
}
