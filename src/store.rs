use std::{
    collections::{HashMap, HashSet},
    time::Instant,
};
use thiserror::Error;

use crate::range_from_end;

#[derive(Error, Debug)]
pub enum StoreError {
    #[error("value expired")]
    Expired,
    #[error("key not found")]
    NotFound,
    #[error("key exists")]
    AlreadyExists,
}

#[derive(Debug, Clone, Eq, PartialEq, PartialOrd, Hash)]
pub struct StreamValue {
    id: String,
    data: Vec<(String, String)>,
}

impl StreamValue {
    pub fn new(id: String, data: Vec<(String, String)>) -> Self {
        Self { id, data }
    }
}

impl Ord for StreamValue {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.id.cmp(&other.id)
    }
}

#[derive(Clone, Debug)]
pub enum StoreValue {
    String(String),
    List(Vec<String>),
    Stream(HashSet<StreamValue>),
    Hash(HashMap<String, String>),
    Set(std::collections::HashSet<String>),
}

pub struct DataStore {
    data: HashMap<String, StoreValue>,
    expires: HashMap<String, Instant>,
}

impl DataStore {
    pub fn new() -> Self {
        Self {
            data: HashMap::new(),
            expires: HashMap::new(),
        }
    }

    pub fn get(&self, key: &str) -> Result<StoreValue, StoreError> {
        let expired = self.is_expired(key);
        if expired {
            return Err(StoreError::NotFound);
        };
        if let Some(value) = self.data.get(key) {
            return Ok(value.clone());
        }

        Err(StoreError::NotFound)
    }

    pub fn set(
        &mut self,
        key: &str,
        value: StoreValue,
        ttl: Option<Instant>,
    ) -> Result<(), StoreError> {
        self.data.insert(key.to_string(), value);
        if let Some(ttl) = ttl {
            self.expires.insert(key.to_string(), ttl);
        } else {
            self.expires.remove(key);
        }

        Ok(())
    }

    pub fn rpush(&mut self, key: &str, values: Vec<String>) -> Result<usize, StoreError> {
        let value = self
            .data
            .entry(key.into())
            .or_insert_with(|| StoreValue::List(Vec::new()));
        match value {
            StoreValue::List(list) => {
                list.extend(values);
                Ok(list.len())
            }
            _ => Err(StoreError::NotFound),
        }
    }

    pub fn lpush(&mut self, key: &str, values: Vec<String>) -> Result<usize, StoreError> {
        let value = self
            .data
            .entry(key.into())
            .or_insert_with(|| StoreValue::List(Vec::new()));
        match value {
            StoreValue::List(list) => {
                values.into_iter().for_each(|v| list.insert(0, v));
                Ok(list.len())
            }
            _ => Err(StoreError::NotFound),
        }
    }

    pub fn llen(&self, key: &str) -> Result<usize, StoreError> {
        match self.data.get(key) {
            Some(StoreValue::List(list)) => Ok(list.len()),
            _ => Err(StoreError::NotFound),
        }
    }

    pub fn lrange(&self, key: &str, start: isize, stop: isize) -> Result<Vec<String>, StoreError> {
        match self.data.get(key) {
            Some(StoreValue::List(list)) => Ok(range_from_end(list, start, stop).unwrap()),
            _ => Err(StoreError::NotFound),
        }
    }

    pub fn lpop(&mut self, key: &str, num: Option<usize>) -> Result<Vec<String>, StoreError> {
        match self.data.get_mut(key) {
            Some(StoreValue::List(list)) => {
                if list.is_empty() {
                    Err(StoreError::NotFound)
                } else if let Some(num) = num
                    && num > 0
                {
                    Ok(list.drain(..num).collect::<Vec<_>>())
                } else {
                    Ok(vec![list.remove(0)])
                }
            }
            _ => Err(StoreError::NotFound),
        }
    }

    pub fn xadd(&mut self, key: &str, value: StreamValue) -> Result<String, StoreError> {
        let entries = self
            .data
            .entry(key.into())
            .or_insert_with(|| StoreValue::Stream(HashSet::new()));
        if let StoreValue::Stream(entries) = entries {
            entries.insert(value.clone());
        }

        Ok(value.id)
    }

    pub fn remove(&mut self, key: &str) {
        self.data.remove(key);
        self.expires.remove(key);
    }

    fn is_expired(&self, key: &str) -> bool {
        self.expires
            .get(key)
            .map_or(false, |ttl| ttl <= &Instant::now())
    }
}
