use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode, header, request::Builder},
};
use rayflow_api::connect::{decode_domain, encode_domain, procedure};
use serde::de::DeserializeSeed;
use serde_json::{Value, json};
use tower::ServiceExt;

pub fn request(procedure: &str) -> Builder {
    Request::post(format!("/api/v1/rayflow.v1.{procedure}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("connect-protocol-version", "1")
}

pub fn body(name: &str, payload: Value) -> Body {
    let descriptor = procedure(name).expect("registered RPC procedure").input();
    let message = encode_domain(descriptor, payload).expect("valid RPC request fixture");
    Body::from(serde_json::to_vec(&message).unwrap())
}

pub async fn call(
    app: &Router,
    request: Request<Body>,
    expected: StatusCode,
) -> (HeaderMap, Value) {
    let path = request.uri().path().to_owned();
    let (parts, body) = app.clone().oneshot(request).await.unwrap().into_parts();
    let bytes = to_bytes(body, 1024 * 1024).await.unwrap();
    assert_eq!(
        parts.status,
        expected,
        "{path} response: {}",
        String::from_utf8_lossy(&bytes)
    );
    assert_eq!(
        parts.headers[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .split(';')
            .next(),
        Some("application/json")
    );
    let mut payload: Value = serde_json::from_slice(&bytes).unwrap();
    if parts.status.is_success() {
        let name = path.strip_prefix("/api/v1/rayflow.v1.").unwrap();
        let descriptor = procedure(name).expect("registered RPC procedure").output();
        let message = descriptor.deserialize(payload).unwrap();
        payload = decode_domain(&message).unwrap();
    } else {
        assert!(payload["code"].is_string(), "{path} error: {payload}");
        if let Some(code) = parts.headers.get("rayflow-error-code") {
            payload["error_code"] = json!(code.to_str().unwrap());
        }
    }
    (parts.headers, payload)
}
