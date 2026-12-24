use contracts::{
    Role,
    providers::{InferenceCapabilities, InferenceCapability},
};
use domain::{inference::manifest::Manifest, sqlx};
use fleetix_hubd::bootstrap::{self, Settings};
use serde_json::{Value, json};
use uuid::Uuid;

fn recipe() -> Value {
    let files: Vec<_> = ["b", "d"]
        .into_iter()
        .enumerate()
        .map(|(i, hash)| {
            json!({
                "repo":"test/model","rev":"a".repeat(40),"file":format!("model-{:05}-of-00002.gguf", i+1),
                "sizeBytes":3,"sha256":hash.repeat(64)
            })
        })
        .collect();
    json!({"required_files":[files[0]["file"],files[1]["file"]],"files":files,"license_accepted":true,"allowed_regions":["eu"],"backend_image_digest":format!("sha256:{}","c".repeat(64)),"ctxSize":2048,"vram_mib":128,"quantization":"Q4"})
}
fn caps() -> Value {
    json!({"revision":"a".repeat(40),"gpu_feature":"gpu-amd","backend_kind":"llama-server","quantization":"Q4","modalities":["chat","vision","embeddings","rerank"]})
}
#[test]
fn inventory_and_modalities_are_independent() {
    let mut m: Manifest = serde_json::from_value(recipe()).unwrap();
    let digest = m.compile().unwrap();
    m.files.reverse();
    assert_eq!(m.compile().unwrap(), digest);
    m.files.pop();
    m.required_files.pop_last();
    assert!(m.compile().is_err());
    for bad in ["main", "/main", "v1.0"] {
        let mut r = recipe();
        r["files"][0]["rev"] = json!(bad);
        assert!(serde_json::from_value::<Manifest>(r).unwrap().compile().is_err());
    }
    for bad in ["a".repeat(63), "A".repeat(64), "z".repeat(64)] {
        let mut r = recipe();
        r["files"][0]["sha256"] = json!(bad);
        assert!(serde_json::from_value::<Manifest>(r).unwrap().compile().is_err());
    }
    for files in [["a", "a/b"], ["a", "COMPLETE.json/shard"]] {
        let mut r = recipe();
        r["files"][0]["file"] = json!(files[0]);
        r["files"][1]["file"] = json!(files[1]);
        r["required_files"] = json!(files);
        assert!(serde_json::from_value::<Manifest>(r).unwrap().compile().is_err());
    }
    for flag in ["trust_remote_code", "auto_fetch"] {
        let mut r = recipe();
        r[flag] = json!(true);
        assert!(serde_json::from_value::<Manifest>(r).is_err());
    }
    let mut r = recipe();
    r["files"][1].as_object_mut().unwrap().remove("sha256");
    assert!(serde_json::from_value::<Manifest>(r).is_err());
    let mut c: InferenceCapabilities = serde_json::from_value(caps()).unwrap();
    use InferenceCapability::*;
    assert!(c.supports(Chat));
    assert!(!c.supports(Vision));
    c.supports_vision_input = true;
    assert!(!c.supports(Vision));
    c.pinned_projector_sha256 = Some("b".repeat(64));
    assert!(c.supports(Vision));
    assert!(!c.supports(Embeddings));
    c.embedding_dimensions = Some(1024);
    assert!(c.supports(Embeddings));
    assert!(!c.supports(Rerank));
    c.rerank_supported = true;
    assert!(c.supports(Rerank));
}

#[test]
fn inference_posts_document_the_required_json_fields() {
    let doc: Value = serde_json::from_str(fleetix_hubd::OPENAPI).unwrap();
    let target = json!({"providerId":"p","modelId":"m","revision":"a".repeat(40),"capability":"chat"});
    let idle = json!({"wakeId":Uuid::nil(),"providerId":"p","modelId":"m","revision":"a".repeat(40)});
    for (path, body) in [("permit", &target), ("wakes", &target), ("wakes/{id}/settle", &json!({"ready":true})), ("wakes/idle", &idle)] {
        let request = &doc["paths"][format!("/v1/inference/{path}")]["post"]["requestBody"];
        assert_eq!(request["required"], true, "{path}");
        let reference = request["content"]["application/json"]["schema"]["$ref"].as_str().unwrap();
        let schema = doc.pointer(reference.strip_prefix('#').unwrap()).unwrap();
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["additionalProperties"], false);
        let required = schema["required"].as_array().unwrap();
        let fields = body.as_object().unwrap();
        assert_eq!(required.len(), fields.len());
        assert_eq!(schema["properties"].as_object().unwrap().len(), fields.len());
        for (name, value) in fields {
            assert!(required.contains(&json!(name)), "{path}: missing {name}");
            let property = &schema["properties"][name];
            assert_eq!(property["type"], if value.is_boolean() { "boolean" } else { "string" });
            if name == "capability" {
                assert_eq!(property["enum"], json!(["chat", "vision", "embeddings", "rerank"]));
            } else if name == "wakeId" {
                assert_eq!(property["format"], "uuid");
            }
        }
    }
}

struct TestHub {
    admin: sqlx::PgPool,
    name: String,
    addr: std::net::SocketAddr,
    db: sqlx::PgPool,
    server: tokio::task::JoinHandle<()>,
}

impl TestHub {
    async fn stop(self) {
        self.server.abort();
        self.db.close().await;
        sqlx::query(&format!("drop database {} with (force)", self.name)).execute(&self.admin).await.unwrap();
    }
}

async fn start() -> Option<TestHub> {
    let Ok(base) = std::env::var("HUB_TEST_DATABASE_URL") else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return None;
    };
    let admin = sqlx::PgPool::connect(&base).await.unwrap();
    let name = format!("t_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{name}"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut settings = Settings::fixture(url.as_str(), &addr.to_string());
    settings.asset_dir = std::env::temp_dir().join(&name);
    settings.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    settings.seed_file = Some(settings.registry_dir.join("hub.fixture.json"));
    let (state, _) = bootstrap::build(&settings).await.unwrap();
    let db = state.hub.db.clone();
    domain::MIGRATOR.run(&db).await.unwrap();
    for (who, role) in [("alice", Role::Member), ("mallory", Role::Member), ("controller", Role::Collector), ("operator", Role::Operator)] {
        domain::system::issue_token(&db, who, role, Some(who.to_owned())).await.unwrap();
    }
    let rev = "a".repeat(40);
    sqlx::query("insert into inference_targets values ('p','m',$1,'eu','controller',$2,$3,5,true)")
        .bind(&rev)
        .bind(caps())
        .bind(recipe())
        .execute(&db)
        .await
        .unwrap();
    sqlx::query(r#"insert into model_source_grants(id,principal_name,host,unix_user,provider_ids,can_claim_operations) values(gen_random_uuid(),'alice','h','u','["p"]',false),(gen_random_uuid(),'controller','h','u','["p"]',true)"#).execute(&db).await.unwrap();
    sqlx::query("insert into inference_grants select id,'p','m',$1,'eu',true,false,10,128,now()+interval '1 hour' from model_source_grants where principal_name='alice'").bind(&rev).execute(&db).await.unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, fleetix_hubd::router(state)).await.unwrap() });
    Some(TestHub { admin, name, addr, db, server })
}

#[tokio::test]
async fn vision_requires_a_separate_pinned_projector() {
    let Some(hub) = start().await else { return };
    let http = reqwest::Client::new();
    let vision = json!({"providerId":"p","modelId":"m","revision":"a".repeat(40),"capability":"vision"});
    let post = |path: &str| http.post(format!("http://{}/v1/inference/{path}", hub.addr)).bearer_auth("alice").json(&vision).send();
    sqlx::query("update inference_grants set allow_image=true").execute(&hub.db).await.unwrap();
    let mut capabilities = caps();
    capabilities["supports_vision_input"] = json!(true);
    capabilities["pinned_projector_sha256"] = recipe()["files"][0]["sha256"].clone();
    sqlx::query("update inference_targets set capabilities=$1").bind(&capabilities).execute(&hub.db).await.unwrap();
    assert_eq!(post("permit").await.unwrap().status(), 403, "ordinary shard selected as projector");
    assert_eq!(post("wakes").await.unwrap().status(), 403);

    let mut weights = recipe();
    let mut projector = weights["files"][0].clone();
    projector["file"] = json!("vision/mmproj-f16.gguf");
    weights["files"].as_array_mut().unwrap().push(projector);
    weights["required_files"].as_array_mut().unwrap().push(json!("vision/mmproj-f16.gguf"));
    sqlx::query("update inference_targets set manifest=$1").bind(&weights).execute(&hub.db).await.unwrap();
    assert_eq!(post("permit").await.unwrap().status(), 403, "projector shares a model digest");
    weights["files"][2]["sha256"] = json!("e".repeat(64));
    capabilities["pinned_projector_sha256"] = weights["files"][2]["sha256"].clone();
    sqlx::query("update inference_targets set capabilities=$1").bind(&capabilities).execute(&hub.db).await.unwrap();
    for (name, status) in [
        ("mmproj/adapter.gguf", 403),
        ("vision/mmproj-00001-of-00001.gguf", 403),
        ("vision/MMProj.gguf", 403),
        ("vision/mmproj-f16.gguf", 200),
    ] {
        weights["files"][2]["file"] = json!(name);
        weights["required_files"][2] = json!(name);
        sqlx::query("update inference_targets set manifest=$1").bind(&weights).execute(&hub.db).await.unwrap();
        assert_eq!(post("permit").await.unwrap().status(), status, "{name}");
    }
    assert_eq!(post("wakes").await.unwrap().status(), 202);
    hub.stop().await;
}

#[tokio::test]
async fn pending_rechecks_the_runtime_and_cooldown_outlives_the_payer() {
    let Some(hub) = start().await else { return };
    let db = &hub.db;
    let http = reqwest::Client::new();
    let path = format!("http://{}/v1/inference/wakes", hub.addr);
    let key = json!({"providerId":"p","modelId":"m","revision":"a".repeat(40),"capability":"rerank"});
    let wake = |user: &str| http.post(&path).bearer_auth(user).json(&key).send();
    let pending = || http.get(format!("{path}/pending")).bearer_auth("controller").send();
    let mut rerank = caps();
    rerank["rerank_supported"] = json!(true);
    sqlx::query("update inference_targets set capabilities=$1").bind(&rerank).execute(db).await.unwrap();
    let response: Value = wake("alice").await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let id = response["id"].as_str().unwrap();
    let settle = |ready: bool| http.post(format!("{path}/{id}/settle")).bearer_auth("controller").json(&json!({"ready":ready})).send();
    assert_eq!(pending().await.unwrap().json::<Value>().await.unwrap()[0]["id"], id);

    let mut withdrawn = recipe();
    withdrawn["license_accepted"] = json!(false);
    let mut repinned = recipe();
    repinned["files"][0]["sha256"] = json!("e".repeat(64));
    let mut no_modality = rerank.clone();
    no_modality["modalities"] = json!(["chat"]);
    let chat = json!({"providerId":"p","modelId":"m","revision":"a".repeat(40),"capability":"chat"});
    for (weights, capabilities, replay_status) in
        [(withdrawn, &rerank, 422), (repinned, &rerank, 429), (recipe(), &caps(), 429), (recipe(), &no_modality, 429)]
    {
        sqlx::query("update inference_targets set manifest=$1,capabilities=$2").bind(weights).bind(capabilities).execute(db).await.unwrap();
        assert_eq!(pending().await.unwrap().json::<Value>().await.unwrap(), json!([]));
        assert_eq!(settle(true).await.unwrap().status(), 409);
        assert_eq!(settle(false).await.unwrap().status(), 409);
        assert_eq!(http.post(&path).bearer_auth("alice").json(&chat).send().await.unwrap().status(), replay_status);
    }
    sqlx::query("update inference_targets set manifest=$1,capabilities=$2").bind(recipe()).bind(rerank).execute(db).await.unwrap();
    assert_eq!(pending().await.unwrap().json::<Value>().await.unwrap()[0]["id"], id);
    sqlx::query("update inference_wakes set deadline=now()-interval '1 second'").execute(db).await.unwrap();
    assert_eq!(pending().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap(), json!([]));
    assert_eq!(settle(true).await.unwrap().status(), 409);
    assert_eq!(settle(false).await.unwrap().status(), 204);
    sqlx::query("delete from model_source_grants where principal_name='alice'").execute(db).await.unwrap();
    sqlx::query(
        r#"insert into model_source_grants(id,principal_name,host,unix_user,provider_ids)
        values(gen_random_uuid(),'mallory','h','u','["p"]')"#,
    )
    .execute(db)
    .await
    .unwrap();
    sqlx::query(
        "insert into inference_grants select id,'p','m',$1,'eu',true,false,10,128,now()+interval '1 hour'
        from model_source_grants where principal_name='mallory'",
    )
    .bind(key["revision"].as_str().unwrap())
    .execute(db)
    .await
    .unwrap();
    assert_eq!(wake("mallory").await.unwrap().status(), 429);
    assert_eq!(sqlx::query_scalar::<_, i64>("select spend_remaining from inference_grants").fetch_one(db).await.unwrap(), 10);
    sqlx::query("update inference_wakes set cooldown_until=now()-interval '1 second'").execute(db).await.unwrap();
    let next = wake("mallory").await.unwrap();
    assert_eq!(next.status(), 202);
    assert_ne!(next.json::<Value>().await.unwrap()["id"], id);
    hub.stop().await;
}

#[tokio::test]
async fn delegated_wakes_are_fenced_and_budgeted() {
    let Some(hub) = start().await else { return };
    let addr = hub.addr;
    let db = hub.db.clone();
    let rev = "a".repeat(40);
    let http = reqwest::Client::new();
    let path = format!("http://{addr}/v1/inference/wakes");
    let key = json!({"providerId":"p","modelId":"m","revision":rev,"capability":"chat"});
    let send = |user: &str, k: &Value| http.post(&path).header("x-principal", "alice").bearer_auth(user).json(k).send();
    let permit: Value = http
        .post(format!("http://{addr}/v1/inference/permit"))
        .bearer_auth("alice")
        .json(&key)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(permit["backend_kind"], "llama-server");
    assert_eq!(permit["backendImageDigest"], recipe()["backend_image_digest"]);
    assert_eq!(permit["manifestDigest"], serde_json::from_value::<Manifest>(recipe()).unwrap().compile().unwrap());
    let mut image = key.clone();
    image["capability"] = json!("vision");
    assert_eq!(send("alice", &image).await.unwrap().status(), 403);
    for user in ["operator", "mallory"] {
        assert_eq!(send(user, &key).await.unwrap().status(), 403);
    }
    for field in ["prompt", "messages", "image"] {
        let mut bad = key.clone();
        bad[field] = json!("secret");
        assert_eq!(send("alice", &bad).await.unwrap().status(), 400);
    }
    for field in ["prompt", "messages", "image"] {
        let mut bad = key.clone();
        bad[field] = json!("secret-prompt-text");
        let resp = http.post(format!("http://{addr}/v1/inference/permit")).bearer_auth("alice").json(&bad).send().await.unwrap();
        assert_eq!(resp.status(), 400);
        let body = resp.text().await.unwrap();
        assert!(!body.contains("secret-prompt-text") && !body.contains(field));
    }
    for (path, user) in
        [("permit", "alice"), ("wakes", "alice"), ("wakes/idle", "controller"), (&format!("wakes/{}/settle", Uuid::nil()), "controller")]
    {
        assert_eq!(http.post(format!("http://{addr}/v1/inference/{path}")).bearer_auth(user).send().await.unwrap().status(), 400);
    }
    domain::system::issue_token(&db, "controller", Role::Member, Some("controller".into())).await.unwrap();
    assert_eq!(send("alice", &key).await.unwrap().status(), 403);
    domain::system::issue_token(&db, "controller", Role::Collector, Some("controller".into())).await.unwrap();
    for principal in ["alice", "controller"] {
        sqlx::query(r#"update model_source_grants set provider_ids='["p",false]' where principal_name=$1"#)
            .bind(principal)
            .execute(&db)
            .await
            .unwrap();
        assert_eq!(send("alice", &key).await.unwrap().status(), 403);
        if principal == "alice" {
            assert_eq!(
                http.post(format!("http://{addr}/v1/inference/permit")).bearer_auth("alice").json(&key).send().await.unwrap().status(),
                403
            );
        }
        sqlx::query(r#"update model_source_grants set provider_ids='["p"]' where principal_name=$1"#)
            .bind(principal)
            .execute(&db)
            .await
            .unwrap();
    }
    assert_eq!(sqlx::query_scalar::<_, i64>("select spend_remaining from inference_grants").fetch_one(&db).await.unwrap(), 10);
    assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from inference_wakes").fetch_one(&db).await.unwrap(), 0);
    let mut requests = tokio::task::JoinSet::new();
    for _ in 0..20 {
        requests.spawn(send("alice", &key));
    }
    let mut ids = std::collections::BTreeSet::new();
    while let Some(result) = requests.join_next().await {
        let r = result.unwrap().unwrap();
        assert_eq!(r.status(), 202);
        ids.insert(r.json::<Value>().await.unwrap()["id"].as_str().unwrap().to_owned());
    }
    assert_eq!(ids.len(), 1);
    let id = ids.pop_first().unwrap();
    assert_eq!(sqlx::query_scalar::<_, i64>("select spend_remaining from inference_grants").fetch_one(&db).await.unwrap(), 5);
    let pending = |user: &str| http.get(format!("{path}/pending")).bearer_auth(user).send();
    assert_eq!(pending("alice").await.unwrap().status(), 403);
    assert_eq!(pending("controller").await.unwrap().json::<Value>().await.unwrap()[0]["id"], id);
    let settle = || http.post(format!("{path}/{id}/settle")).bearer_auth("controller").json(&json!({"ready":false})).send();
    sqlx::query("update inference_grants set allow_prompt=false").execute(&db).await.unwrap();
    assert_eq!(pending("controller").await.unwrap().json::<Value>().await.unwrap(), json!([]));
    assert_eq!(settle().await.unwrap().status(), 409);
    sqlx::query("update inference_grants set allow_prompt=true").execute(&db).await.unwrap();
    for principal in ["alice", "controller"] {
        sqlx::query(r#"update model_source_grants set provider_ids='["p",false]' where principal_name=$1"#)
            .bind(principal)
            .execute(&db)
            .await
            .unwrap();
        assert_eq!(pending("controller").await.unwrap().json::<Value>().await.unwrap(), json!([]));
        assert_eq!(settle().await.unwrap().status(), 409);
        sqlx::query(r#"update model_source_grants set provider_ids='["p"]' where principal_name=$1"#)
            .bind(principal)
            .execute(&db)
            .await
            .unwrap();
    }
    sqlx::query(r#"update model_source_grants set provider_ids='{"p":false}' where principal_name='controller'"#)
        .execute(&db)
        .await
        .unwrap();
    assert_eq!(pending("controller").await.unwrap().json::<Value>().await.unwrap(), json!([]));
    assert_eq!(settle().await.unwrap().status(), 409);
    assert_eq!(send("alice", &key).await.unwrap().status(), 429, "do not replay a wake the controller can no longer claim");
    sqlx::query(r#"update model_source_grants set provider_ids='["p"]' where principal_name='controller'"#).execute(&db).await.unwrap();
    assert_eq!(settle().await.unwrap().status(), 204);
    assert_eq!(send("alice", &key).await.unwrap().status(), 429);
    assert_eq!(http.post(format!("http://{addr}/v1/inference/permit")).bearer_auth("alice").json(&key).send().await.unwrap().status(), 429);
    sqlx::query("update inference_wakes set cooldown_until=now()-interval '1 second'").execute(&db).await.unwrap();
    assert_eq!(send("alice", &key).await.unwrap().status(), 202);
    assert_eq!(settle().await.unwrap().status(), 409);
    assert_eq!(send("alice", &key).await.unwrap().status(), 202, "last credit paid for the pending wake");
    let next = pending("controller").await.unwrap().json::<Value>().await.unwrap()[0]["id"].as_str().unwrap().to_string();
    sqlx::query("update inference_wakes set deadline=now()-interval '1 second'").execute(&db).await.unwrap();
    assert_eq!(
        http.post(format!("{path}/{next}/settle")).bearer_auth("controller").json(&json!({"ready":true})).send().await.unwrap().status(),
        409
    );
    assert_eq!(send("alice", &key).await.unwrap().status(), 429);
    sqlx::query("update inference_grants set spend_remaining=10").execute(&db).await.unwrap();
    sqlx::query("update inference_wakes set deadline=now()-interval '6 minutes'").execute(&db).await.unwrap();
    assert_eq!(pending("controller").await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap(), json!([]));
    let active = send("alice", &key).await.unwrap().json::<Value>().await.unwrap();
    let ready = || {
        http.post(format!("{path}/{}/settle", active["id"].as_str().unwrap())).bearer_auth("controller").json(&json!({"ready":true})).send()
    };
    assert_eq!(ready().await.unwrap().status(), 204);
    assert_eq!(ready().await.unwrap().status(), 409);
    assert_eq!(pending("controller").await.unwrap().json::<Value>().await.unwrap(), json!([]));
    // Once scaled to zero and marked idle, a zero-credit caller no longer retains the paid ready exemption.
    sqlx::query("update inference_grants set spend_remaining=0").execute(&db).await.unwrap();
    assert_eq!(http.post(format!("http://{addr}/v1/inference/permit")).bearer_auth("alice").json(&key).send().await.unwrap().status(), 200);
    // Re-waking an already-ready deployment is idempotent: preserves ready state, returns same id, never double-debits.
    let ready_wake = send("alice", &key).await.unwrap();
    assert_eq!(ready_wake.status(), 202);
    assert_eq!(ready_wake.json::<Value>().await.unwrap()["id"], active["id"]);
    assert_eq!(pending("controller").await.unwrap().json::<Value>().await.unwrap(), json!([]));
    sqlx::query("update inference_grants set spend_remaining=10").execute(&db).await.unwrap();
    let ready_wake2 = send("alice", &key).await.unwrap();
    assert_eq!(ready_wake2.status(), 202);
    assert_eq!(ready_wake2.json::<Value>().await.unwrap()["id"], active["id"]);
    assert_eq!(sqlx::query_scalar::<_, i64>("select spend_remaining from inference_grants").fetch_one(&db).await.unwrap(), 10);
    sqlx::query("update inference_grants set spend_remaining=0").execute(&db).await.unwrap();
    let active_id = active["id"].as_str().unwrap().to_owned();
    // Missing wakeId is rejected with 400.
    assert_eq!(
        http.post(format!("{path}/idle"))
            .bearer_auth("controller")
            .json(&json!({"providerId":"p","modelId":"m","revision":rev}))
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    let idle_body = json!({"wakeId":active_id,"providerId":"p","modelId":"m","revision":rev});
    assert_eq!(http.post(format!("{path}/idle")).bearer_auth("alice").json(&idle_body).send().await.unwrap().status(), 403);
    sqlx::query(r#"update model_source_grants set provider_ids='["p",false]' where principal_name='controller'"#)
        .execute(&db)
        .await
        .unwrap();
    assert_eq!(http.post(format!("{path}/idle")).bearer_auth("controller").json(&idle_body).send().await.unwrap().status(), 403);
    sqlx::query(r#"update model_source_grants set provider_ids='["p"]' where principal_name='controller'"#).execute(&db).await.unwrap();
    assert_eq!(http.post(format!("{path}/idle")).bearer_auth("controller").json(&idle_body).send().await.unwrap().status(), 204);
    assert_eq!(http.post(format!("http://{addr}/v1/inference/permit")).bearer_auth("alice").json(&key).send().await.unwrap().status(), 429);
    assert_eq!(send("alice", &key).await.unwrap().status(), 429);
    // Marking idle while a fresh wake is pending must not clobber the pending row.
    sqlx::query("update inference_grants set spend_remaining=10").execute(&db).await.unwrap();
    // Cold/idle wake must fail closed before debiting if the target controller lacks provider authority.
    sqlx::query(r#"update model_source_grants set provider_ids='[]' where principal_name='controller'"#).execute(&db).await.unwrap();
    assert_eq!(send("alice", &key).await.unwrap().status(), 403);
    assert_eq!(sqlx::query_scalar::<_, i64>("select spend_remaining from inference_grants").fetch_one(&db).await.unwrap(), 10);
    sqlx::query(r#"update model_source_grants set provider_ids='["p"]' where principal_name='controller'"#).execute(&db).await.unwrap();
    let pending_again = send("alice", &key).await.unwrap();
    assert_eq!(pending_again.status(), 202);
    let pending_id = pending_again.json::<Value>().await.unwrap()["id"].as_str().unwrap().to_owned();
    assert_eq!(http.post(format!("{path}/idle")).bearer_auth("controller").json(&idle_body).send().await.unwrap().status(), 204);
    assert_eq!(pending("controller").await.unwrap().json::<Value>().await.unwrap()[0]["id"], pending_id);
    assert_eq!(
        http.post(format!("{path}/{pending_id}/settle"))
            .bearer_auth("controller")
            .json(&json!({"ready":true}))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    // A retried stale idle report for the previous wake must NOT mark the newer ready wake idle.
    sqlx::query("update inference_grants set spend_remaining=0").execute(&db).await.unwrap();
    assert_eq!(http.post(format!("{path}/idle")).bearer_auth("controller").json(&idle_body).send().await.unwrap().status(), 204);
    assert_eq!(http.post(format!("http://{addr}/v1/inference/permit")).bearer_auth("alice").json(&key).send().await.unwrap().status(), 200);
    let still_ready = send("alice", &key).await.unwrap();
    assert_eq!(still_ready.status(), 202);
    assert_eq!(still_ready.json::<Value>().await.unwrap()["id"], pending_id);
    // Marking idle with the current ready wake's id succeeds and clears the paid exemption.
    let current_idle = json!({"wakeId":pending_id,"providerId":"p","modelId":"m","revision":rev});
    assert_eq!(http.post(format!("{path}/idle")).bearer_auth("controller").json(&current_idle).send().await.unwrap().status(), 204);
    assert_eq!(http.post(format!("http://{addr}/v1/inference/permit")).bearer_auth("alice").json(&key).send().await.unwrap().status(), 429);

    // Multi-grant paid exemption: Alice has a 5-credit grant and a 1-credit grant with wake_cost = 5.
    // Charging the 5-credit grant to 0 must still prefer it while its wake is pending or ready.
    sqlx::query("update inference_grants set spend_remaining=5").execute(&db).await.unwrap();
    let second_grant_id = Uuid::new_v4();
    sqlx::query(
        r#"insert into model_source_grants(id,principal_name,host,unix_user,provider_ids,can_claim_operations)
           values($1,'alice','h2','u','["p"]',false)"#,
    )
    .bind(second_grant_id)
    .execute(&db)
    .await
    .unwrap();
    sqlx::query("insert into inference_grants values($1,'p','m',$2,'eu',true,false,1,128,now()+interval '1 hour')")
        .bind(second_grant_id)
        .bind(&rev)
        .execute(&db)
        .await
        .unwrap();
    let multi_wake = send("alice", &key).await.unwrap();
    assert_eq!(multi_wake.status(), 202);
    let multi_id = multi_wake.json::<Value>().await.unwrap()["id"].as_str().unwrap().to_owned();
    assert_eq!(http.post(format!("http://{addr}/v1/inference/permit")).bearer_auth("alice").json(&key).send().await.unwrap().status(), 200);
    let multi_again = send("alice", &key).await.unwrap();
    assert_eq!(multi_again.status(), 202);
    assert_eq!(multi_again.json::<Value>().await.unwrap()["id"], multi_id);
    assert_eq!(
        http.post(format!("{path}/{multi_id}/settle"))
            .bearer_auth("controller")
            .json(&json!({"ready":true}))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(http.post(format!("http://{addr}/v1/inference/permit")).bearer_auth("alice").json(&key).send().await.unwrap().status(), 200);
    let multi_ready = send("alice", &key).await.unwrap();
    assert_eq!(multi_ready.status(), 202);
    assert_eq!(multi_ready.json::<Value>().await.unwrap()["id"], multi_id);
    // After the wake is marked idle, neither grant can afford wake_cost = 5.
    assert_eq!(
        http.post(format!("{path}/idle"))
            .bearer_auth("controller")
            .json(&json!({"wakeId":multi_id,"providerId":"p","modelId":"m","revision":rev}))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(http.post(format!("http://{addr}/v1/inference/permit")).bearer_auth("alice").json(&key).send().await.unwrap().status(), 429);
    sqlx::query("delete from model_source_grants where id=$1").bind(second_grant_id).execute(&db).await.unwrap();
    sqlx::query("update inference_grants set spend_remaining=10").execute(&db).await.unwrap();

    sqlx::query("update inference_grants set max_vram_mib=0").execute(&db).await.unwrap();
    assert_eq!(send("alice", &key).await.unwrap().status(), 429);
    sqlx::query("update inference_grants set region='us'").execute(&db).await.unwrap();
    assert_eq!(send("alice", &key).await.unwrap().status(), 403);
    hub.stop().await;
}

#[tokio::test]
async fn provider_descriptors_preserve_inference_capabilities_through_persistence_and_api() {
    use contracts::{
        AdapterMode, Verification,
        providers::{ProviderDescriptor, ProviderHealth, ProviderSummary},
    };
    use std::collections::BTreeSet;

    let Ok(base) = std::env::var("HUB_TEST_DATABASE_URL") else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return;
    };
    let admin = sqlx::PgPool::connect(&base).await.unwrap();
    let name = format!("t_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{name}"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut settings = Settings::fixture(url.as_str(), &addr.to_string());
    settings.asset_dir = std::env::temp_dir().join(&name);
    settings.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    settings.seed_file = Some(settings.registry_dir.join("hub.fixture.json"));
    let (mut state, _) = bootstrap::build(&settings).await.unwrap();
    let db = state.hub.db.clone();
    domain::MIGRATOR.run(&db).await.unwrap();
    domain::system::issue_token(&db, "operator", Role::Operator, Some("operator".to_owned())).await.unwrap();

    let expected_inference = InferenceCapabilities {
        revision: "a".repeat(40),
        backend_kind: Some("llama-server".into()),
        gpu_feature: Some("gpu-amd".into()),
        supports_vision_input: true,
        pinned_projector_sha256: Some("b".repeat(64)),
        embedding_dimensions: None,
        rerank_supported: false,
        quantization: "Q4_K_M".into(),
        modalities: BTreeSet::from([InferenceCapability::Chat, InferenceCapability::Vision]),
    };
    struct TestInferenceProvider(ProviderDescriptor);
    impl domain::ports::ModelProvider for TestInferenceProvider {
        fn descriptor(&self) -> ProviderDescriptor {
            self.0.clone()
        }
        fn facets(&self) -> domain::ports::ProviderFacets<'_> {
            domain::ports::ProviderFacets::observation_only(self.0.evidence_kinds.clone())
        }
    }
    let desc = ProviderDescriptor {
        inference: expected_inference.clone(),
        id: "k8s-vlm".into(),
        label: "K8s VLM".into(),
        family: "custom".into(),
        mode: AdapterMode::Live,
        verification: Verification::LiveVerified,
        evidence_kinds: BTreeSet::new(),
        capabilities: BTreeSet::new(),
        router_id: None,
        health: ProviderHealth::Healthy,
        status_message: None,
        last_observed_at: None,
    };
    let mut providers = state.hub.providers.as_ref().clone();
    providers.insert(desc.id.clone(), std::sync::Arc::new(TestInferenceProvider(desc.clone())));
    state.hub.providers = std::sync::Arc::new(providers);
    domain::providers::sync_registered_providers(&state.hub).await.unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, fleetix_hubd::router(state)).await.unwrap() });
    let http = reqwest::Client::new();
    let listed: Vec<ProviderSummary> = http
        .get(format!("http://{addr}/v1/providers"))
        .bearer_auth("operator")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let found = listed.iter().find(|p| p.descriptor.id == "k8s-vlm").expect("registered provider present");
    assert_eq!(found.descriptor.inference, expected_inference);
    server.abort();

    // Also verify DB-only loading without the live provider in `hub.providers`.
    let (state2, _) = bootstrap::build(&settings).await.unwrap();
    let reloaded = domain::providers::list_providers(&state2.hub, &domain::providers::internal_operator("operator")).await.unwrap();
    let found2 = reloaded.iter().find(|p| p.descriptor.id == "k8s-vlm").expect("persisted provider present");
    assert_eq!(found2.descriptor.inference, expected_inference);

    db.close().await;
    sqlx::query(&format!("drop database {name} with (force)")).execute(&admin).await.unwrap();
}
