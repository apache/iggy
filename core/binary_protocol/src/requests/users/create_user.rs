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

use crate::WireError;
use crate::codec::{WireDecode, WireEncode, read_str, read_u8, read_u32_le};
use crate::primitives::identifier::WireName;
use crate::primitives::options::WireOptions;
use crate::primitives::permissions::WirePermissions;
use bytes::{BufMut, BytesMut};
use std::borrow::Cow;

/// `CreateUser` request.
///
/// Wire format:
/// `[username_len:u8][username:N][password_len:u8][password:N][status:u8]
///  [has_permissions:u8][permissions_len:u32_le?][permissions:M?]
///  [options TLV to end]`
///
/// The options block runs to the end of the payload; its validator requires
/// exact consumption, so no length prefix is needed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateUserRequest {
    /// User name, 1 to 255 bytes.
    pub username: WireName,
    /// Password, at most 255 bytes.
    pub password: String,
    /// Status code: 1 active, 2 inactive.
    pub status: u8,
    /// Initial permission set, `None` for none.
    pub permissions: Option<WirePermissions>,
    /// User settings as an options block. It runs to the end of the payload.
    pub options: WireOptions,
}

impl WireEncode for CreateUserRequest {
    fn encoded_size(&self) -> usize {
        self.username.encoded_size()
            + 1
            + self.password.len()
            + 1 // status
            + 1 // has_permissions
            + self
                .permissions
                .as_ref()
                .map_or(0, |p| 4 + p.encoded_size())
            + self.options.encoded_size()
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.username.encode(buf);
        debug_assert!(
            u8::try_from(self.password.len()).is_ok(),
            "password exceeds u8 length prefix; callers must validate before encoding"
        );
        #[expect(
            clippy::cast_possible_truncation,
            reason = "callers keep a password within 255 bytes, which the `debug_assert!` above checks"
        )]
        buf.put_u8(self.password.len() as u8);
        buf.put_slice(self.password.as_bytes());
        buf.put_u8(self.status);
        if let Some(perms) = &self.permissions {
            buf.put_u8(1);
            let perm_bytes = perms.to_bytes();
            #[expect(
                clippy::cast_possible_truncation,
                reason = "a permission set holds a few bytes per granted stream and topic, far below `u32::MAX`"
            )]
            buf.put_u32_le(perm_bytes.len() as u32);
            buf.put_slice(&perm_bytes);
        } else {
            buf.put_u8(0);
        }
        self.options.encode(buf);
    }
}

impl WireDecode for CreateUserRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let (username, mut pos) = WireName::decode(buf)?;

        let password_len = read_u8(buf, pos)? as usize;
        pos += 1;
        let password = read_str(buf, pos, password_len)?;
        pos += password_len;

        let status = read_u8(buf, pos)?;
        pos += 1;

        let has_permissions = read_u8(buf, pos)?;
        pos += 1;

        let permissions = if has_permissions == 1 {
            let perm_len = read_u32_le(buf, pos)? as usize;
            pos += 4;
            let (perms, consumed) = WirePermissions::decode(&buf[pos..])?;
            if consumed != perm_len {
                return Err(WireError::Validation(Cow::Owned(format!(
                    "permissions length mismatch: header says {perm_len}, decoded {consumed}"
                ))));
            }
            pos += consumed;
            Some(perms)
        } else {
            None
        };

        let options = WireOptions::from_slice(&buf[pos..])?;

        Ok((
            Self {
                username,
                password,
                status,
                permissions,
                options,
            },
            buf.len(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::permissions::{WireGlobalPermissions, WirePermissions};

    fn sample_permissions() -> WirePermissions {
        WirePermissions {
            global: WireGlobalPermissions {
                manage_servers: true,
                read_servers: true,
                manage_users: false,
                read_users: true,
                manage_streams: false,
                read_streams: true,
                manage_topics: false,
                read_topics: true,
                poll_messages: true,
                send_messages: true,
            },
            streams: vec![],
        }
    }

    fn sample_options() -> WireOptions {
        use crate::primitives::user_headers::encode_user_headers;
        let mut buf = BytesMut::new();
        encode_user_headers(&[(2, b"future_key", 2, b"value")], &mut buf);
        WireOptions::from_bytes(buf.freeze()).unwrap()
    }

    #[test]
    fn roundtrip_without_permissions() {
        let req = CreateUserRequest {
            username: WireName::new("testuser").unwrap(),
            password: "secret123".to_string(),
            status: 1,
            permissions: None,
            options: WireOptions::empty(),
        };
        let bytes = req.to_bytes();
        let (decoded, consumed) = CreateUserRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, req);
    }

    #[test]
    fn roundtrip_with_permissions() {
        let req = CreateUserRequest {
            username: WireName::new("admin").unwrap(),
            password: "p@ssw0rd".to_string(),
            status: 2,
            permissions: Some(sample_permissions()),
            options: WireOptions::empty(),
        };
        let bytes = req.to_bytes();
        let (decoded, consumed) = CreateUserRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, req);
    }

    #[test]
    fn roundtrip_with_permissions_and_options() {
        let req = CreateUserRequest {
            username: WireName::new("admin").unwrap(),
            password: "p@ssw0rd".to_string(),
            status: 2,
            permissions: Some(sample_permissions()),
            options: sample_options(),
        };
        let bytes = req.to_bytes();
        let (decoded, consumed) = CreateUserRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, req);
    }

    #[test]
    fn encoded_size_matches_output() {
        let req = CreateUserRequest {
            username: WireName::new("user").unwrap(),
            password: "pw".to_string(),
            status: 0,
            permissions: Some(sample_permissions()),
            options: sample_options(),
        };
        assert_eq!(req.encoded_size(), req.to_bytes().len());
    }

    #[test]
    fn truncated_returns_error() {
        let req = CreateUserRequest {
            username: WireName::new("user").unwrap(),
            password: "pass".to_string(),
            status: 1,
            permissions: None,
            options: WireOptions::empty(),
        };
        let bytes = req.to_bytes();
        for i in 0..bytes.len() {
            assert!(
                CreateUserRequest::decode(&bytes[..i]).is_err(),
                "expected error for truncation at byte {i}"
            );
        }
    }

    #[test]
    fn truncated_options_return_error() {
        let req = CreateUserRequest {
            username: WireName::new("user").unwrap(),
            password: "pass".to_string(),
            status: 1,
            permissions: None,
            options: sample_options(),
        };
        let bytes = req.to_bytes();
        let fixed_end = bytes.len() - req.options.encoded_size();
        for i in fixed_end + 1..bytes.len() {
            assert!(
                CreateUserRequest::decode(&bytes[..i]).is_err(),
                "expected error for truncation at byte {i}"
            );
        }
        let (decoded, _) = CreateUserRequest::decode(&bytes[..fixed_end]).unwrap();
        assert!(decoded.options.is_empty());
    }

    #[test]
    fn none_permissions_wire_layout() {
        let req = CreateUserRequest {
            username: WireName::new("u").unwrap(),
            password: "p".to_string(),
            status: 0,
            permissions: None,
            options: WireOptions::empty(),
        };
        let bytes = req.to_bytes();
        // username: [1, b'u'] + password: [1, b'p'] + status: [0]
        // + has_perm: [0]; empty options add zero bytes
        let expected: &[u8] = &[1, b'u', 1, b'p', 0, 0];
        assert_eq!(&bytes[..], expected);
    }
}
