use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::Error;

pub fn encode<B: std::error::Error>(value: &impl Serialize) -> Result<String, Error<B>> {
    serde_json::to_string(value).map_err(Error::Encode)
}

pub fn decode<T: DeserializeOwned, B: std::error::Error>(json: &str) -> Result<T, Error<B>> {
    serde_json::from_str(json).map_err(Error::Decode)
}
