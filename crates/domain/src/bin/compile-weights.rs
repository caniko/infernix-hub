//! Read a JSON recipe on stdin and emit a canonical, digest-addressed manifest.
use hub_domain::inference::manifest::Manifest;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut manifest: Manifest = serde_json::from_reader(std::io::stdin().lock())?;
    let digest = manifest.compile()?;
    serde_json::to_writer(std::io::stdout().lock(), &serde_json::json!({"digest":digest,"manifest":manifest}))?;
    Ok(())
}
