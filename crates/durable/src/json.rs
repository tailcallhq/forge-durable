use std::fmt;
use std::marker::PhantomData;

use serde::Serialize;
use serde::de::DeserializeOwned;

/// A `T` as JSON text, so that a state cannot pass for a command, or for a state of
/// another program. Decoding can fail: another release may have written the text.
pub struct Json<T> {
    text: String,
    /// Holds no `T`, so it is `Send` and `Sync` whatever `T` is.
    of: PhantomData<fn() -> T>,
}

impl<T> Json<T> {
    /// For a [`crate::Driver`] that reads back what it has stored.
    pub fn from_stored(text: String) -> Self {
        let of = PhantomData;
        Self { text, of }
    }

    pub fn as_str(&self) -> &str {
        &self.text
    }

    pub fn into_string(self) -> String {
        self.text
    }
}

impl<T: Serialize> Json<T> {
    pub fn encode(value: &T) -> Result<Self, serde_json::Error> {
        serde_json::to_string(value).map(Self::from_stored)
    }
}

impl<T: DeserializeOwned> Json<T> {
    pub fn decode(&self) -> Result<T, serde_json::Error> {
        serde_json::from_str(&self.text)
    }
}

// Not derived, because that would ask the same of `T`.
impl<T> Clone for Json<T> {
    fn clone(&self) -> Self {
        Self::from_stored(self.text.clone())
    }
}

impl<T> PartialEq for Json<T> {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}

impl<T> Eq for Json<T> {}

impl<T> fmt::Debug for Json<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Json({})", self.text)
    }
}
