//! Decode `application/vnd.kubernetes.protobuf` bodies of built-in kinds into
//! the JSON the store keeps, using descriptors compiled from the upstream
//! `generated.proto` files (`scripts/gen-k8s-proto-descriptors.sh`).
//!
//! Gogo-generated marshalers always write non-pointer fields, so a decoded
//! message also carries zero values the JSON encoder would have omitted. Empty
//! strings and zero timestamps are dropped so stored objects match what a JSON
//! client would have sent.

use std::sync::OnceLock;

use base64::Engine as _;
use prost_reflect::{
    DescriptorPool, DynamicMessage, MapKey, MessageDescriptor, ReflectMessage, Value as Field,
};
use serde_json::{Map, Value};

static DESCRIPTORS: &[u8] = include_bytes!("../proto/k8s-api.binpb");

const META: &str = "k8s.io.apimachinery.pkg.apis.meta.v1";

fn pool() -> &'static DescriptorPool {
    static POOL: OnceLock<DescriptorPool> = OnceLock::new();
    POOL.get_or_init(|| DescriptorPool::decode(DESCRIPTORS).expect("vendored k8s descriptor set"))
}

/// The upstream message for a built-in `apiVersion`/`kind`, e.g. `batch/v1`
/// `CronJob` is `k8s.io.api.batch.v1.CronJob`. Custom resources have no
/// protobuf form, so groups outside Kubernetes never resolve.
fn message_for(api_version: &str, kind: &str) -> Option<MessageDescriptor> {
    let (group, version) = api_version.rsplit_once('/').unwrap_or(("", api_version));
    let package = match group {
        "" => "core",
        "internal.apiserver.k8s.io" => "apiserverinternal",
        group if !group.contains('.') || group.ends_with(".k8s.io") => group.split('.').next()?,
        _ => return None,
    };
    pool().get_message_by_name(&format!("k8s.io.api.{package}.{version}.{kind}"))
}

/// JSON for the `raw` bytes of a `runtime.Unknown` envelope.
pub fn decode(api_version: &str, kind: &str, raw: &[u8]) -> Option<Value> {
    let message = DynamicMessage::decode(message_for(api_version, kind)?, raw).ok()?;
    let Value::Object(mut object) = message_json(&message) else {
        return None;
    };
    object.insert("apiVersion".into(), api_version.into());
    object.insert("kind".into(), kind.into());
    Some(Value::Object(object))
}

fn message_json(message: &DynamicMessage) -> Value {
    let descriptor = message.descriptor();
    let name = descriptor.full_name();
    let field = |name: &str| message.get_field_by_name(name).map(|v| v.into_owned());
    match name {
        _ if name == format!("{META}.Time") => return time_json(message, false),
        _ if name == format!("{META}.MicroTime") => return time_json(message, true),
        _ if name == format!("{META}.Duration") => {
            let nanos = field("duration").and_then(|v| v.as_i64()).unwrap_or(0);
            return Value::String(go_duration(nanos));
        }
        "k8s.io.apimachinery.pkg.api.resource.Quantity" => {
            let text = field("string").and_then(|v| v.as_str().map(str::to_string));
            return text.map(Value::String).unwrap_or(Value::Null);
        }
        "k8s.io.apimachinery.pkg.util.intstr.IntOrString" => {
            return if field("type").and_then(|v| v.as_i64()) == Some(1) {
                Value::String(field("strVal").and_then(|v| v.as_str().map(str::to_string)).unwrap_or_default())
            } else {
                Value::from(field("intVal").and_then(|v| v.as_i32()).unwrap_or(0))
            };
        }
        "k8s.io.apimachinery.pkg.runtime.RawExtension" => return raw_json(field("raw")),
        _ if name == format!("{META}.FieldsV1") => return raw_json(field("Raw")),
        _ if name.ends_with(".ExtraValue") => {
            return field("items").map(|v| field_json(&v)).unwrap_or(Value::Array(Vec::new()));
        }
        _ => {}
    }
    let mut out = Map::new();
    for field in descriptor.fields() {
        if !message.has_field(&field) {
            continue;
        }
        let value = field_json(&message.get_field(&field));
        if inlined(&field) {
            if let Value::Object(fields) = value {
                out.extend(fields);
            }
            continue;
        }
        let empty = match &value {
            Value::Null => true,
            Value::String(s) => s.is_empty() && !field.is_list(),
            _ => false,
        };
        if !empty {
            out.insert(field.name().to_string(), value);
        }
    }
    Value::Object(out)
}

/// Embedded Go structs (`json:""`) are a named field in protobuf but inlined in
/// JSON. Matched on field name and message type: every such pair in k8s.io/api
/// is embedded, and e.g. RuntimeClass's string `handler` is not.
const INLINED: &[(&str, &str)] = &[
    ("handler", "ProbeHandler"),
    ("volumeSource", "VolumeSource"),
    ("persistentVolumeSource", "PersistentVolumeSource"),
    ("localObjectReference", "LocalObjectReference"),
    ("ephemeralContainerCommon", "EphemeralContainerCommon"),
    ("ingressRuleValue", "IngressRuleValue"),
    ("rule", "Rule"),
    ("ruleWithOperations", "RuleWithOperations"),
    ("deviceConfiguration", "DeviceConfiguration"),
];

fn inlined(field: &prost_reflect::FieldDescriptor) -> bool {
    let prost_reflect::Kind::Message(message) = field.kind() else {
        return false;
    };
    INLINED
        .iter()
        .any(|(name, ty)| field.name() == *name && message.name() == *ty)
}

fn field_json(value: &Field) -> Value {
    match value {
        Field::Bool(v) => Value::Bool(*v),
        Field::I32(v) => Value::from(*v),
        Field::I64(v) => Value::from(*v),
        Field::U32(v) => Value::from(*v),
        Field::U64(v) => Value::from(*v),
        Field::F32(v) => serde_json::Number::from_f64(f64::from(*v)).map_or(Value::Null, Value::Number),
        Field::F64(v) => serde_json::Number::from_f64(*v).map_or(Value::Null, Value::Number),
        Field::String(v) => Value::String(v.clone()),
        Field::Bytes(v) => Value::String(base64::engine::general_purpose::STANDARD.encode(v)),
        Field::EnumNumber(v) => Value::from(*v),
        Field::Message(v) => message_json(v),
        Field::List(items) => Value::Array(items.iter().map(field_json).collect()),
        Field::Map(entries) => Value::Object(
            entries
                .iter()
                .map(|(key, value)| (map_key(key), field_json(value)))
                .collect(),
        ),
    }
}

fn map_key(key: &MapKey) -> String {
    match key {
        MapKey::String(s) => s.clone(),
        MapKey::Bool(v) => v.to_string(),
        MapKey::I32(v) => v.to_string(),
        MapKey::I64(v) => v.to_string(),
        MapKey::U32(v) => v.to_string(),
        MapKey::U64(v) => v.to_string(),
    }
}

/// Embedded JSON (`RawExtension.raw`, `FieldsV1.Raw`).
fn raw_json(raw: Option<Field>) -> Value {
    raw.as_ref()
        .and_then(Field::as_bytes)
        .and_then(|bytes| serde_json::from_slice(bytes).ok())
        .unwrap_or(Value::Null)
}

/// Zero time is `null` in JSON; MicroTime keeps microseconds.
fn time_json(message: &DynamicMessage, micro: bool) -> Value {
    let get = |name: &str| message.get_field_by_name(name).and_then(|v| v.as_i64().or(v.as_i32().map(i64::from)));
    let seconds = get("seconds").unwrap_or(0);
    let nanos = get("nanos").unwrap_or(0);
    if seconds == 0 && nanos == 0 {
        return Value::Null;
    }
    let base = crate::store::unix_secs_rfc3339(seconds);
    if !micro {
        return Value::String(base);
    }
    let stem = base.trim_end_matches('Z');
    Value::String(format!("{stem}.{:06}Z", nanos / 1000))
}

/// Go's `time.Duration.String()`.
fn go_duration(nanos: i64) -> String {
    if nanos == 0 {
        return "0s".into();
    }
    let sign = if nanos < 0 { "-" } else { "" };
    let n = nanos.unsigned_abs();
    let fraction = |value: u64, unit: u64, suffix: &str| {
        let whole = value / unit;
        let rest = value % unit;
        if rest == 0 {
            return format!("{whole}{suffix}");
        }
        let digits = unit.ilog10() as usize;
        let frac = format!("{rest:0digits$}");
        format!("{whole}.{}{suffix}", frac.trim_end_matches('0'))
    };
    if n < 1_000 {
        return format!("{sign}{n}ns");
    }
    if n < 1_000_000 {
        return format!("{sign}{}", fraction(n, 1_000, "µs"));
    }
    if n < 1_000_000_000 {
        return format!("{sign}{}", fraction(n, 1_000_000, "ms"));
    }
    let hours = n / 3_600_000_000_000;
    let minutes = (n / 60_000_000_000) % 60;
    let seconds = fraction(n % 60_000_000_000, 1_000_000_000, "s");
    let mut out = String::from(sign);
    if hours > 0 {
        out.push_str(&format!("{hours}h"));
    }
    if hours > 0 || minutes > 0 {
        out.push_str(&format!("{minutes}m"));
    }
    out.push_str(&seconds);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn built_in_kinds_resolve_and_custom_groups_do_not() {
        assert!(message_for("batch/v1", "CronJob").is_some());
        assert!(message_for("v1", "Service").is_some());
        assert!(message_for("apps/v1", "Deployment").is_some());
        assert!(message_for("networking.k8s.io/v1", "Ingress").is_some());
        assert!(message_for("rbac.authorization.k8s.io/v1", "ClusterRole").is_some());
        assert!(message_for("apps.example.com/v1", "Deployment").is_none());
        assert!(message_for("apiextensions.k8s.io/v1", "CustomResourceDefinition").is_none());
        assert!(message_for("cilium.io/v2", "CiliumNode").is_none());
    }

    #[test]
    fn go_duration_strings() {
        assert_eq!(go_duration(0), "0s");
        assert_eq!(go_duration(1_500_000_000), "1.5s");
        assert_eq!(go_duration(3_600_000_000_000), "1h0m0s");
        assert_eq!(go_duration(90_000_000_000), "1m30s");
        assert_eq!(go_duration(500_000_000), "500ms");
        assert_eq!(go_duration(1_500), "1.5µs");
    }
}
