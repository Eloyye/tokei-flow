//! Explicit schema selection. No type or executable code is loaded from disk.

use std::collections::BTreeMap;

use serde::{Serialize, de::DeserializeOwned};

use crate::{ByteBlob, DynamicValue, FlowValue, StorageIssue, ValueEnvelope, ValueSchema};

type Result<T> = std::result::Result<T, StorageIssue>;

#[derive(Clone, Copy, Debug)]
pub(super) struct Codec {
    encode: fn(&ValueEnvelope) -> Result<Vec<u8>>,
    decode: fn(&[u8], &ValueSchema) -> Result<ValueEnvelope>,
}

fn extract<T: FlowValue>(value: &ValueEnvelope) -> Result<&T> {
    value.downcast_ref().ok_or(StorageIssue::UnsupportedSchema)
}

fn wrap<T: FlowValue>(value: T, schema: &ValueSchema) -> Result<ValueEnvelope> {
    ValueEnvelope::with_schema(value, schema.clone()).map_err(|_| StorageIssue::Corrupt)
}

impl Codec {
    pub(super) fn json<T: FlowValue + Serialize + DeserializeOwned>() -> Self {
        Self {
            encode: |v| {
                serde_json::to_vec(extract::<T>(v)?).map_err(|_| StorageIssue::UnsupportedSchema)
            },
            decode: |bytes, schema| {
                let value: T = serde_json::from_slice(bytes).map_err(|_| StorageIssue::Corrupt)?;
                wrap(value, schema)
            },
        }
    }

    pub(super) fn encode(self, value: &ValueEnvelope) -> Result<Vec<u8>> {
        let bytes = (self.encode)(value)?;
        // Custom codecs and non-finite JSON numbers must round-trip losslessly.
        if bytes.len() as u64 > super::MAX_OBJECT
            || !(self.decode)(&bytes, value.schema()).is_ok_and(|v| v == *value)
        {
            return Err(StorageIssue::UnsupportedSchema);
        }
        Ok(bytes)
    }

    pub(super) fn decode(self, bytes: &[u8], schema: &ValueSchema) -> Result<ValueEnvelope> {
        (self.decode)(bytes, schema)
    }
}

pub(super) fn defaults() -> BTreeMap<ValueSchema, Codec> {
    let mut codecs = BTreeMap::new();
    macro_rules! json {
        ($($ty:ty),*) => {$(codecs.insert(<$ty>::schema(), Codec::json::<$ty>());)*};
    }
    json!((), bool, u8, u32, u64, i32, i64, String, DynamicValue);
    macro_rules! float {
        ($ty:ty) => {
            codecs.insert(
                <$ty>::schema(),
                Codec {
                    encode: |v| Ok(extract::<$ty>(v)?.to_le_bytes().to_vec()),
                    decode: |bytes, schema| {
                        wrap(
                            <$ty>::from_le_bytes(
                                bytes.try_into().map_err(|_| StorageIssue::Corrupt)?,
                            ),
                            schema,
                        )
                    },
                },
            );
        };
    }
    float!(f32);
    float!(f64);
    let blob = Codec {
        encode: |v| Ok(extract::<ByteBlob>(v)?.0.clone()),
        decode: |bytes, schema| {
            if schema.name == "tokeiflow.external_ref" && bytes.len() != 32 {
                return Err(StorageIssue::Corrupt);
            }
            wrap(ByteBlob::new(bytes), schema)
        },
    };
    codecs.insert(ByteBlob::schema(), blob);
    codecs.insert(ValueSchema::builtin("tokeiflow.external_ref"), blob);
    for name in ["tokeiflow.list", "tokeiflow.dict"] {
        codecs.insert(ValueSchema::builtin(name), Codec::json::<DynamicValue>());
    }
    codecs
}
