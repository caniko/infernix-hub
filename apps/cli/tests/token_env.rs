use std::{
    io::Write,
    process::{Command, Stdio},
};

#[test]
fn sanitize_omp_ignores_invalid_credential_env_vars() {
    let input = serde_json::json!({
        "generatedAt": 1_780_000_000_001_i64,
        "reports": [{
            "provider": "openai-codex",
            "fetchedAt": 1_780_000_000_000_i64,
            "metadata": {"accountId": "acct-1", "email": "a***b@example.test", "planType": "pro"},
            "limits": [{
                "id": "openai-codex:primary",
                "scope": {"provider": "openai-codex", "shared": true},
                "window": {"durationMs": 604_800_000_i64, "resetsAt": 1_780_604_800_000_i64},
                "amount": {"unit": "percent", "used": 40.0, "remaining": 60.0},
                "status": "ok"
            }]
        }]
    })
    .to_string();

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_hubctl"));
    cmd.args(["providers", "sanitize-omp", "--input", "-"])
        .env("HUB_TOKEN_FILE", "")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        cmd.env("HUB_TOKEN", std::ffi::OsStr::from_bytes(b"\xff"));
    }

    let mut child = cmd.spawn().expect("spawn hubctl");
    child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("\"version\":1"), "stdout: {stdout}");
    assert!(!stdout.contains("a***b@example.test"));
    assert!(!stdout.contains("maskedEmail"));
}

#[test]
fn explicit_hub_token_reaches_http_when_token_file_env_is_empty() {
    let out = Command::new(env!("CARGO_BIN_EXE_hubctl"))
        .args(["--url", "http://127.0.0.1:0", "status"])
        .env("HUB_TOKEN", "fixture")
        .env("HUB_TOKEN_FILE", "")
        .output()
        .expect("run hubctl");

    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!stderr.contains("--token-file"), "Clap rejected HUB_TOKEN_FILE: {stderr}");
    assert!(!stderr.contains("HUB_TOKEN_FILE"), "token_file env defeated HUB_TOKEN: {stderr}");
    assert!(!stderr.contains("Hub token required"), "token missing unexpectedly: {stderr}");
}
