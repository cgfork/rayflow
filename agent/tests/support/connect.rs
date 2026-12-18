use axum::{
    body::Bytes,
    extract::{FromRequest, Request},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use prost::Message;
use prost_reflect::DynamicMessage;
use rayflow_api::connect::{decode_domain, encode_domain, procedure};
use serde::{Serialize, de::DeserializeOwned};

pub struct RpcRequest<T>(pub T);

impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for RpcRequest<T> {
    type Rejection = StatusCode;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        assert_eq!(request.headers()["connect-protocol-version"], "1");
        assert_eq!(request.headers()[header::CONTENT_TYPE], "application/proto");
        let method = request
            .uri()
            .path()
            .strip_prefix("/api/v1/rayflow.v1.")
            .and_then(procedure)
            .ok_or(StatusCode::NOT_FOUND)?;
        let body = Bytes::from_request(request, state)
            .await
            .map_err(|error| error.status())?;
        let message =
            DynamicMessage::decode(method.input(), body).map_err(|_| StatusCode::BAD_REQUEST)?;
        let value = decode_domain(&message).map_err(|_| StatusCode::BAD_REQUEST)?;
        serde_json::from_value(value)
            .map(Self)
            .map_err(|_| StatusCode::BAD_REQUEST)
    }
}

pub fn rpc_response(method: &str, value: impl Serialize) -> Response {
    let message = encode_domain(
        procedure(method).unwrap().output(),
        serde_json::to_value(value).unwrap(),
    )
    .unwrap();
    (
        [(header::CONTENT_TYPE, "application/proto")],
        message.encode_to_vec(),
    )
        .into_response()
}
