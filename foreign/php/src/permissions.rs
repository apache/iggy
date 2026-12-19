// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The permissions of a user as nested PHP arrays, keyed like the `GET /users/{id}` JSON, with
//! stream and topic ids as int keys.

use std::collections::BTreeMap;

use ext_php_rs::{
    boxed::ZBox,
    exception::{PhpException, PhpResult},
    types::{ArrayKey, ZendHashTable, Zval},
};
use iggy::prelude::{
    GlobalPermissions, IggyError, Permissions, StreamPermissions, TopicPermissions,
};

use crate::error::to_php_exception;

const GLOBAL: &str = "global";
const STREAMS: &str = "streams";
const TOPICS: &str = "topics";

pub fn permissions_array(permissions: &Permissions) -> PhpResult<ZBox<ZendHashTable>> {
    let mut array = ZendHashTable::new();
    let global = flags_array(global_flags(&mut permissions.global.clone()))?;
    array.insert(GLOBAL, global).map_err(to_php_exception)?;
    let streams = permissions
        .streams
        .as_ref()
        .map(|streams| grants_array(streams, stream_array))
        .transpose()?;
    array.insert(STREAMS, streams).map_err(to_php_exception)?;
    Ok(array)
}

/// Reads the arrays that [`permissions_array`] returns. A flag that an array leaves out is false.
/// An unknown name is refused, so that a misspelled flag does not pass unnoticed.
pub fn permissions_from_array(array: &ZendHashTable) -> PhpResult<Permissions> {
    let mut permissions = Permissions::default();
    for (key, value) in entries(array)? {
        match key.to_string().as_str() {
            GLOBAL => read_flags(
                section(value, GLOBAL)?,
                global_flags(&mut permissions.global),
                None,
            )?,
            STREAMS => permissions.streams = read_grants(value, STREAMS, stream_permissions)?,
            name => return Err(unknown(name)),
        }
    }
    Ok(permissions)
}

fn stream_array(stream: &StreamPermissions) -> PhpResult<ZBox<ZendHashTable>> {
    // A copy of the flags alone, because the topic grants come from the borrowed stream below.
    let mut flags = StreamPermissions {
        topics: None,
        ..*stream
    };
    let mut array = flags_array(stream_flags(&mut flags))?;
    let topics = stream
        .topics
        .as_ref()
        .map(|topics| grants_array(topics, |topic| flags_array(topic_flags(&mut topic.clone()))))
        .transpose()?;
    array.insert(TOPICS, topics).map_err(to_php_exception)?;
    Ok(array)
}

fn stream_permissions(array: &ZendHashTable) -> PhpResult<StreamPermissions> {
    let mut stream = StreamPermissions::default();
    read_flags(array, stream_flags(&mut stream), Some(TOPICS))?;
    if let Some(topics) = array.get(TOPICS) {
        stream.topics = read_grants(topics, TOPICS, topic_permissions)?;
    }
    Ok(stream)
}

fn topic_permissions(array: &ZendHashTable) -> PhpResult<TopicPermissions> {
    let mut topic = TopicPermissions::default();
    read_flags(array, topic_flags(&mut topic), None)?;
    Ok(topic)
}

// One table per level serves both directions. It borrows the flags as mutable to set them, so
// `permissions_array` reads a copy.
const fn global_flags(global: &mut GlobalPermissions) -> [(&'static str, &mut bool); 10] {
    [
        ("manage_servers", &mut global.manage_servers),
        ("read_servers", &mut global.read_servers),
        ("manage_users", &mut global.manage_users),
        ("read_users", &mut global.read_users),
        ("manage_streams", &mut global.manage_streams),
        ("read_streams", &mut global.read_streams),
        ("manage_topics", &mut global.manage_topics),
        ("read_topics", &mut global.read_topics),
        ("poll_messages", &mut global.poll_messages),
        ("send_messages", &mut global.send_messages),
    ]
}

const fn stream_flags(stream: &mut StreamPermissions) -> [(&'static str, &mut bool); 6] {
    [
        ("manage_stream", &mut stream.manage_stream),
        ("read_stream", &mut stream.read_stream),
        ("manage_topics", &mut stream.manage_topics),
        ("read_topics", &mut stream.read_topics),
        ("poll_messages", &mut stream.poll_messages),
        ("send_messages", &mut stream.send_messages),
    ]
}

const fn topic_flags(topic: &mut TopicPermissions) -> [(&'static str, &mut bool); 4] {
    [
        ("manage_topic", &mut topic.manage_topic),
        ("read_topic", &mut topic.read_topic),
        ("poll_messages", &mut topic.poll_messages),
        ("send_messages", &mut topic.send_messages),
    ]
}

fn flags_array<const N: usize>(
    flags: [(&'static str, &mut bool); N],
) -> PhpResult<ZBox<ZendHashTable>> {
    let mut array = ZendHashTable::new();
    for (name, allowed) in flags {
        array.insert(name, *allowed).map_err(to_php_exception)?;
    }
    Ok(array)
}

/// Sets the flags that `array` names. `nested` is the one other name that it can have.
fn read_flags<const N: usize>(
    array: &ZendHashTable,
    mut flags: [(&'static str, &mut bool); N],
    nested: Option<&str>,
) -> PhpResult<()> {
    for (key, value) in entries(array)? {
        let name = key.to_string();
        if nested == Some(name.as_str()) {
            continue;
        }
        let (_, allowed) = flags
            .iter_mut()
            .find(|(flag, _)| *flag == name)
            .ok_or_else(|| unknown(&name))?;
        **allowed = value
            .bool()
            .ok_or_else(|| to_php_exception(format!("the permission '{name}' must be a bool")))?;
    }
    Ok(())
}

fn grants_array<T>(
    grants: &BTreeMap<usize, T>,
    grant_array: impl Fn(&T) -> PhpResult<ZBox<ZendHashTable>>,
) -> PhpResult<ZBox<ZendHashTable>> {
    let mut array = ZendHashTable::new();
    for (id, grant) in grants {
        let id = i64::try_from(*id).map_err(|_| to_php_exception(IggyError::InvalidFormat))?;
        array
            .insert_at_index(id, grant_array(grant)?)
            .map_err(to_php_exception)?;
    }
    Ok(array)
}

/// The grants by stream or topic id. Null and an empty array grant nothing, which the server
/// stores and returns as null.
fn read_grants<T>(
    value: &Zval,
    name: &str,
    grant: impl Fn(&ZendHashTable) -> PhpResult<T>,
) -> PhpResult<Option<BTreeMap<usize, T>>> {
    if value.is_null() {
        return Ok(None);
    }
    let mut grants = BTreeMap::new();
    for (key, entry) in entries(section(value, name)?)? {
        let id = match key {
            ArrayKey::Long(id) => u32::try_from(id).ok(),
            ArrayKey::String(_) | ArrayKey::Str(_) | ArrayKey::ZendString(_) => None,
        }
        .ok_or_else(|| {
            to_php_exception(format!(
                "'{name}' must be keyed by id, and '{key}' is no id"
            ))
        })?;
        let flags = entry
            .array()
            .ok_or_else(|| to_php_exception(format!("'{name}' must hold an array for each id")))?;
        let _: Option<T> = grants.insert(id as usize, grant(flags)?);
    }
    Ok((!grants.is_empty()).then_some(grants))
}

/// The entries of a permissions array. The iterator of ext-php-rs panics on a string key that is
/// not UTF-8, which PHP then throws as a generic `Error`, so such a key is refused before it is
/// read.
fn entries(array: &ZendHashTable) -> PhpResult<Vec<(ArrayKey<'static>, &Zval)>> {
    let mut iter = array.iter();
    let mut entries = Vec::with_capacity(array.len());
    while let Some((key, value)) = iter.next_zval() {
        let key = match (key.long(), key.str()) {
            (Some(id), _) => ArrayKey::Long(id),
            (None, Some(name)) => ArrayKey::String(name.to_owned()),
            (None, None) => {
                return Err(to_php_exception(
                    "the permissions hold a key that is not UTF-8",
                ));
            }
        };
        entries.push((key, value));
    }
    Ok(entries)
}

fn section<'a>(value: &'a Zval, name: &str) -> PhpResult<&'a ZendHashTable> {
    value
        .array()
        .ok_or_else(|| to_php_exception(format!("'{name}' must be an array")))
}

fn unknown(name: &str) -> PhpException {
    to_php_exception(format!("unknown permission '{name}'"))
}
