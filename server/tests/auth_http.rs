#[path = "support/connect.rs"]
mod connect;
mod support;

use argon2::{Argon2, PasswordHasher, password_hash::SaltString};
use axum::{
    Router,
    http::{StatusCode, header},
};
use connect::call as request;
use serde_json::json;
use server::{
    App, Config,
    auth::{Auth, AuthConfig, LocalUser, User, UserRecord},
    router,
};
use toasty::Db;
use uuid::Uuid;

const PUBLIC_ORIGIN: &str = "http://192.0.2.10:5173";
const FLEET_TOKEN: &str = "rayflow-auth-http-test-agent-token";

async fn check_user_resolution(app: &Router, mut db: Db, cookie: &str) {
    const RESOLVE_USERS: &str = "UserService/ResolveUsers";
    let author = User::new(
        "local",
        "author",
        "Workflow Author".into(),
        Some("author@example.test".into()),
    );
    let malformed_id = "a".repeat(64);
    let unknown_id = "b".repeat(64);
    for (id, profile) in [
        (author.id.clone(), json!(author)),
        (malformed_id.clone(), json!({"name": false})),
    ] {
        UserRecord::create()
            .user_id(id)
            .profile(profile)
            .updated_at(jiff::Timestamp::now())
            .exec(&mut db)
            .await
            .unwrap();
    }

    let resolve = || connect::request(RESOLVE_USERS).header(header::ORIGIN, PUBLIC_ORIGIN);
    let session_resolve = || {
        resolve()
            .header(header::COOKIE, cookie)
            .header("x-rayflow-request", "1")
    };
    let ids = json!({"ids": [author.id, malformed_id, author.id, unknown_id]});
    let lookup = || connect::body(RESOLVE_USERS, ids.clone());

    let (_, error) = request(
        app,
        resolve().body(lookup()).unwrap(),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    assert_eq!(error["code"], "unauthenticated");
    let (_, error) = request(
        app,
        resolve()
            .header(header::AUTHORIZATION, format!("Bearer {FLEET_TOKEN}"))
            .body(lookup())
            .unwrap(),
        StatusCode::FORBIDDEN,
    )
    .await;
    assert_eq!(error["code"], "permission_denied");
    request(
        app,
        resolve()
            .header(header::COOKIE, cookie)
            .body(lookup())
            .unwrap(),
        StatusCode::FORBIDDEN,
    )
    .await;

    let (_, names) = request(
        app,
        session_resolve().body(lookup()).unwrap(),
        StatusCode::OK,
    )
    .await;
    assert_eq!(names, json!({(author.id.as_str()): author.name}));

    for ids in [
        vec!["invalid".into()],
        vec!["x".repeat(64)],
        vec![author.id.clone(); 101],
    ] {
        let (_, error) = request(
            app,
            session_resolve()
                .body(connect::body(RESOLVE_USERS, json!({"ids": ids})))
                .unwrap(),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(error["code"], "invalid_argument");
        assert_eq!(error["error_code"], "RAYFLOW_INVALID_REQUEST");
    }

    let public_app = router(App::new(db.clone(), Config::default(), db));
    let (_, names) = request(
        &public_app,
        resolve().body(lookup()).unwrap(),
        StatusCode::OK,
    )
    .await;
    assert_eq!(names, json!({}));
}

async fn login_workflow(db: Db) {
    let credentials =
        json!({"provider": "local", "username": "developer", "password": "test-password"});
    let salt = SaltString::encode_b64(b"rayflow-test-salt").unwrap();
    let password_hash = Argon2::default()
        .hash_password(credentials["password"].as_str().unwrap().as_bytes(), &salt)
        .unwrap()
        .to_string();
    let auth = Auth::new(
        AuthConfig {
            enabled: true,
            public_url: format!("{PUBLIC_ORIGIN}/"),
            allow_insecure_http: true,
            agent_token: Some(FLEET_TOKEN.into()),
            local_users: vec![LocalUser {
                username: "developer".into(),
                name: "Rayflow Developer".into(),
                password_hash,
            }],
            ..AuthConfig::default()
        },
        db.clone(),
    )
    .await
    .unwrap();
    let app = router(App::new(db.clone(), Config::default(), db.clone()).with_auth(auth));

    let id = Uuid::new_v4();
    for (procedure, input, business_code) in [
        (
            "GraphService/ReadGraph",
            json!({"graph_id": id}),
            "RAYFLOW_GRAPH_NOT_FOUND",
        ),
        (
            "RunService/InspectRun",
            json!({"run_id": id}),
            "RAYFLOW_RUN_NOT_FOUND",
        ),
    ] {
        let (_, error) = request(
            &app,
            connect::request(procedure)
                .header(header::AUTHORIZATION, format!("Bearer {FLEET_TOKEN}"))
                .body(connect::body(procedure, input))
                .unwrap(),
            StatusCode::NOT_FOUND,
        )
        .await;
        assert_eq!(error["code"], "not_found");
        assert_eq!(error["error_code"], business_code);
    }

    for (path, body) in [
        (
            "JobService/PrepareJobArtifact",
            json!({"job_id": id, "agent_id": id, "size": 1}),
        ),
        (
            "JobService/CommitJobArtifact",
            json!({"job_id": id, "agent_id": id, "catalog_uuid": id}),
        ),
    ] {
        let upload = || connect::request(path);
        request(
            &app,
            upload().body(connect::body(path, body.clone())).unwrap(),
            StatusCode::UNAUTHORIZED,
        )
        .await;
        let (_, error) = request(
            &app,
            upload()
                .header(header::AUTHORIZATION, format!("Bearer {FLEET_TOKEN}"))
                .body(connect::body(path, body))
                .unwrap(),
            StatusCode::NOT_FOUND,
        )
        .await;
        assert_eq!(error["error_code"], "RAYFLOW_JOB_NOT_FOUND");
    }

    let (_, providers) = request(
        &app,
        connect::request("AuthService/GetProviders")
            .body(connect::body("AuthService/GetProviders", json!({})))
            .unwrap(),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        providers,
        json!({
            "enabled": true,
            "company_name": "Rayflow",
            "public_url": PUBLIC_ORIGIN,
            "providers": [{"id": "local", "label": "Rayflow account", "kind": "password"}],
        })
    );

    const LOGIN: &str = "AuthService/Login";
    let login = |origin| connect::request(LOGIN).header(header::ORIGIN, origin);
    let login_body = || connect::body(LOGIN, credentials.clone());
    request(
        &app,
        login("http://127.0.0.1:5173")
            .header("x-rayflow-request", "1")
            .body(login_body())
            .unwrap(),
        StatusCode::FORBIDDEN,
    )
    .await;
    request(
        &app,
        login(PUBLIC_ORIGIN).body(login_body()).unwrap(),
        StatusCode::FORBIDDEN,
    )
    .await;

    let (headers, user) = request(
        &app,
        login(PUBLIC_ORIGIN)
            .header("x-rayflow-request", "1")
            .body(login_body())
            .unwrap(),
        StatusCode::OK,
    )
    .await;
    assert_eq!(user["name"], "Rayflow Developer");
    let cookie = headers[header::SET_COOKIE].to_str().unwrap();
    assert!(cookie.contains("; HttpOnly; SameSite=Lax;"));
    let cookie = cookie.split_once(';').unwrap().0;
    let me = || {
        connect::request("AuthService/GetSession")
            .header(header::COOKIE, cookie)
            .body(connect::body("AuthService/GetSession", json!({})))
            .unwrap()
    };
    let (_, current_user) = request(&app, me(), StatusCode::OK).await;
    assert_eq!(current_user, user);

    const WRITE_DRAFT: &str = "GraphService/WriteGraphDraft";
    let draft = json!({
        "graph_id": id,
        "graph": {"id": id, "name": "Audit identity", "nodes": [], "edges": []},
        "actor": "untrusted-actor"
    });
    let (headers, saved) = request(
        &app,
        connect::request(WRITE_DRAFT)
            .header(header::ORIGIN, PUBLIC_ORIGIN)
            .header(header::COOKIE, cookie)
            .header("x-rayflow-request", "1")
            .body(connect::body(WRITE_DRAFT, draft))
            .unwrap(),
        StatusCode::OK,
    )
    .await;
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    assert_eq!(saved["created_by"], user["id"]);
    assert_eq!(saved["updated_by"], user["id"]);

    check_user_resolution(&app, db, cookie).await;

    let (headers, _) = request(
        &app,
        connect::request("AuthService/Logout")
            .header(header::ORIGIN, PUBLIC_ORIGIN)
            .header(header::COOKIE, cookie)
            .header("x-rayflow-request", "1")
            .body(connect::body("AuthService/Logout", json!({})))
            .unwrap(),
        StatusCode::OK,
    )
    .await;
    assert!(
        headers[header::SET_COOKIE]
            .to_str()
            .unwrap()
            .contains("Max-Age=0")
    );
    request(&app, me(), StatusCode::UNAUTHORIZED).await;
}

#[tokio::test]
async fn local_sign_in_uses_the_configured_browser_origin() {
    support::with_test_database(login_workflow).await;
}
