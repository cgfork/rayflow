//! Generated Rayflow ConnectRPC messages and clients.

mod domain;

use std::sync::LazyLock;

use buffa::{Message, MessageName};
use prost::Message as _;
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor, MethodDescriptor};
use serde::{Serialize, de::DeserializeOwned};

pub use domain::{decode_domain, encode_domain};

/// Protobuf messages and type-safe procedure clients generated from `rayflow.proto`.
mod generated {
    connectrpc::include_generated!();
}

pub use generated::rayflow::v1;

static DESCRIPTORS: LazyLock<DescriptorPool> = LazyLock::new(|| {
    DescriptorPool::decode(include_bytes!(concat!(env!("OUT_DIR"), "/rayflow.bin")).as_slice())
        .expect("valid Rayflow protobuf descriptors")
});

/// Resolves a procedure such as `JobService/PollJobs` in the Rayflow schema.
pub fn procedure(name: &str) -> Option<MethodDescriptor> {
    let (service, method) = name.split_once('/')?;
    DESCRIPTORS
        .get_service_by_name(&format!("rayflow.v1.{service}"))?
        .methods()
        .find(|descriptor| descriptor.name() == method)
}

/// Returns the HTTP paths of all generated ConnectRPC procedures.
pub fn procedure_paths() -> impl Iterator<Item = String> {
    DESCRIPTORS.services().flat_map(|service| {
        service
            .methods()
            .map(|method| format!("/{}/{}", service.full_name(), method.name()))
            .collect::<Vec<_>>()
    })
}

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Protobuf(#[from] prost::DecodeError),
    #[error(transparent)]
    Buffa(#[from] buffa::DecodeError),
    #[error("unknown protobuf message {0}")]
    UnknownMessage(String),
    #[error("invalid value for {0}")]
    Shape(String),
}

/// Converts an existing Rayflow value into a generated protobuf message.
pub fn from_domain<M: Message + MessageName>(value: &impl Serialize) -> Result<M, CodecError> {
    let value = encode_domain(descriptor::<M>()?, serde_json::to_value(value)?)?;
    Ok(M::decode_from_slice(&value.encode_to_vec())?)
}

/// Converts a generated protobuf message into an existing Rayflow value.
pub fn to_domain<T: DeserializeOwned, M: Message + MessageName>(
    message: &M,
) -> Result<T, CodecError> {
    let message = DynamicMessage::decode(descriptor::<M>()?, message.encode_to_vec().as_slice())?;
    Ok(serde_json::from_value(decode_domain(&message)?)?)
}

fn descriptor<M: MessageName>() -> Result<MessageDescriptor, CodecError> {
    let name = M::FULL_NAME;
    DESCRIPTORS
        .get_message_by_name(name)
        .ok_or_else(|| CodecError::UnknownMessage(name.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn settings_keep_full_width_integers_and_nested_values() {
        let settings = json!({
            "config": {
                "memory_bytes": u64::MAX,
                "list": [null, i64::MIN, 1.25, {"flag": false}]
            },
            "overrides": {"empty": {}, "disabled": null}
        });
        let message: v1::NodeSettings = from_domain(&settings).unwrap();
        assert_eq!(to_domain::<Value, _>(&message).unwrap(), settings);
    }

    #[test]
    fn startup_preserves_an_explicitly_empty_annotation_snapshot() {
        let request: v1::StartRunRequest = from_domain(&json!({
            "data_id": "data",
            "graph_id": "graph",
            "annotations": {}
        }))
        .unwrap();
        assert!(request.annotations.is_set());
        assert_eq!(
            to_domain::<Value, _>(&request).unwrap()["annotations"],
            json!({})
        );
    }
}
