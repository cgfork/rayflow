//! Adapts typed protobuf records to the existing graph, run, and storage models.

use prost_reflect::{
    DeserializeOptions, DynamicMessage, FieldDescriptor, Kind, MessageDescriptor, ReflectMessage,
    SerializeOptions,
};
use serde_json::{Map, Value};

use super::CodecError;

/// Builds the declared protobuf message from a Rayflow domain value.
pub fn encode_domain(desc: MessageDescriptor, value: Value) -> Result<DynamicMessage, CodecError> {
    let value = adapt(&desc, value, Direction::ToProto)?;
    Ok(DynamicMessage::deserialize_with_options(
        desc,
        value,
        &DeserializeOptions::new().deny_unknown_fields(false),
    )?)
}

/// Returns the Rayflow domain value corresponding to a typed protobuf message.
pub fn decode_domain(message: &DynamicMessage) -> Result<Value, CodecError> {
    let options = SerializeOptions::new()
        .use_proto_field_name(true)
        .stringify_64_bit_integers(false)
        .skip_default_fields(false);
    let value = message.serialize_with_options(serde_json::value::Serializer, &options)?;
    adapt(&message.descriptor(), value, Direction::ToDomain)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Direction {
    ToProto,
    ToDomain,
}

fn adapt(
    desc: &MessageDescriptor,
    mut value: Value,
    direction: Direction,
) -> Result<Value, CodecError> {
    if desc.name() == "JsonValue" {
        return match direction {
            Direction::ToProto => Ok(json_to_proto(value)),
            Direction::ToDomain => proto_to_json(value),
        };
    }
    if direction == Direction::ToProto {
        value = pack(desc, value)?;
    }
    if let Value::Object(fields) = &mut value {
        for (name, entry) in fields {
            if let Some(field) = desc.get_field_by_name(name) {
                *entry = adapt_field(&field, std::mem::take(entry), direction)?;
            }
        }
    }
    match direction {
        Direction::ToProto => Ok(value),
        Direction::ToDomain => unpack(desc, value),
    }
}

fn adapt_field(
    field: &FieldDescriptor,
    mut value: Value,
    direction: Direction,
) -> Result<Value, CodecError> {
    let Kind::Message(mut message) = field.kind() else {
        return Ok(value);
    };
    if field.is_map() {
        let Kind::Message(value_type) = message.map_entry_value_field().kind() else {
            return Ok(value);
        };
        message = value_type;
        if let Value::Object(values) = &mut value {
            for entry in values.values_mut() {
                *entry = adapt(&message, std::mem::take(entry), direction)?;
            }
        }
    } else if field.is_list() {
        if let Value::Array(values) = &mut value {
            for entry in values {
                *entry = adapt(&message, std::mem::take(entry), direction)?;
            }
        }
    } else if !value.is_null() || message.name() == "JsonValue" {
        value = adapt(&message, value, direction)?;
    }
    Ok(value)
}

fn wrapper_field(name: &str) -> Option<&'static str> {
    match name {
        "ReadGraphResponse"
        | "ReadGraphDraftResponse"
        | "WriteGraphDraftResponse"
        | "PublishGraphDraftResponse" => Some("graph"),
        "SharedGraphNodesResponse" => Some("node_ids"),
        "GetGraphStateResponse" => Some("nodes"),
        "GetSessionResponse" | "LoginResponse" => Some("user"),
        "ResolveUsersResponse" => Some("users"),
        "Annotations" => Some("values"),
        "PresignJobArtifactResponse" => Some("artifact"),
        _ => None,
    }
}

fn pair_fields(name: &str) -> Option<(&'static str, &'static str)> {
    match name {
        "Edge" => Some(("from", "to")),
        "RunNode" => Some(("node_run", "node")),
        _ => None,
    }
}

fn pack(desc: &MessageDescriptor, mut value: Value) -> Result<Value, CodecError> {
    if let Some(field) = wrapper_field(desc.name()) {
        return Ok(object(field, value));
    }
    if desc.fields().len() == 0 && value.is_null() {
        return Ok(Value::Object(Map::new()));
    }
    if let Some((first, second)) = pair_fields(desc.name()) {
        let Value::Array(values) = value else {
            return Err(CodecError::Shape(desc.full_name().into()));
        };
        let [from, to]: [Value; 2] = values
            .try_into()
            .map_err(|_| CodecError::Shape(desc.full_name().into()))?;
        return Ok(Value::Object(Map::from_iter([
            (first.into(), from),
            (second.into(), to),
        ])));
    }
    if desc.name() == "AgentJob" {
        rename(
            &mut value,
            "assigned_gpu_cde_device",
            "assigned_gpu_cdi_device",
        );
    }
    if desc.name() == "PresignOperation"
        && let Value::String(operation) = value
    {
        return Ok(object(&operation, Value::Object(Map::new())));
    }
    Ok(value)
}

fn unpack(desc: &MessageDescriptor, mut value: Value) -> Result<Value, CodecError> {
    if let Some(field) = wrapper_field(desc.name()) {
        return Ok(value
            .get_mut(field)
            .map(std::mem::take)
            .unwrap_or(Value::Null));
    }
    if desc.fields().len() == 0 && desc.name().ends_with("Response") {
        return Ok(Value::Null);
    }
    if let Some((first, second)) = pair_fields(desc.name()) {
        let Value::Object(fields) = &mut value else {
            return Err(CodecError::Shape(desc.full_name().into()));
        };
        let from = fields
            .remove(first)
            .ok_or_else(|| CodecError::Shape(desc.full_name().into()))?;
        let to = fields
            .remove(second)
            .ok_or_else(|| CodecError::Shape(desc.full_name().into()))?;
        return Ok(Value::Array(vec![from, to]));
    }
    if desc.name() == "AgentJob" {
        rename(
            &mut value,
            "assigned_gpu_cdi_device",
            "assigned_gpu_cde_device",
        );
    }
    if desc.name() == "PresignOperation"
        && let Some((variant, Value::Object(fields))) =
            value.as_object().and_then(|value| value.iter().next())
        && fields.is_empty()
    {
        return Ok(Value::String(variant.clone()));
    }
    if desc.name() == "NodeSettings"
        && let Value::Object(fields) = &mut value
    {
        fields.entry("config").or_insert(Value::Null);
    }
    Ok(value)
}

fn rename(value: &mut Value, from: &str, to: &str) {
    if let Value::Object(fields) = value
        && let Some(entry) = fields.remove(from)
    {
        fields.insert(to.into(), entry);
    }
}

fn object(field: &str, value: Value) -> Value {
    Value::Object(Map::from_iter([(field.into(), value)]))
}

fn json_to_proto(value: Value) -> Value {
    match value {
        Value::Null => object("null_value", Value::Bool(true)),
        Value::Bool(_) => object("bool_value", value),
        Value::String(_) => object("string_value", value),
        Value::Number(ref number) if number.is_u64() => object("unsigned_integer", value),
        Value::Number(ref number) if number.is_i64() => object("signed_integer", value),
        Value::Number(_) => object("number", value),
        Value::Array(items) => object(
            "array",
            object(
                "items",
                Value::Array(items.into_iter().map(json_to_proto).collect()),
            ),
        ),
        Value::Object(fields) => object(
            "object",
            object(
                "fields",
                Value::Object(
                    fields
                        .into_iter()
                        .map(|(k, v)| (k, json_to_proto(v)))
                        .collect(),
                ),
            ),
        ),
    }
}

fn proto_to_json(value: Value) -> Result<Value, CodecError> {
    let Value::Object(fields) = value else {
        return Err(CodecError::Shape("JsonValue".into()));
    };
    let Some((kind, mut value)) = fields.into_iter().next() else {
        return Err(CodecError::Shape("JsonValue.kind".into()));
    };
    match kind.as_str() {
        "null_value" if value == Value::Bool(true) => Ok(Value::Null),
        "bool_value" | "string_value" | "signed_integer" | "unsigned_integer" => Ok(value),
        "number" if value.is_number() => Ok(value),
        "array" => {
            let items = std::mem::take(&mut value["items"]);
            let Value::Array(items) = items else {
                return Err(CodecError::Shape("JsonArray.items".into()));
            };
            Ok(Value::Array(
                items
                    .into_iter()
                    .map(proto_to_json)
                    .collect::<Result<_, _>>()?,
            ))
        }
        "object" => {
            let fields = std::mem::take(&mut value["fields"]);
            let Value::Object(fields) = fields else {
                return Err(CodecError::Shape("JsonObject.fields".into()));
            };
            Ok(Value::Object(
                fields
                    .into_iter()
                    .map(|(name, entry)| Ok((name, proto_to_json(entry)?)))
                    .collect::<Result<_, CodecError>>()?,
            ))
        }
        _ => Err(CodecError::Shape("JsonValue.kind".into())),
    }
}
