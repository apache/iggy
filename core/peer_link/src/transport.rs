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

use crate::error::SettingsError;
use crate::settings::PeerTlsSettings;
use compio::BufResult;
use compio::buf::{IntoInner, IoBuf, IoBufMut};
use compio::io::{AsyncReadExt, AsyncWriteExt};
use compio::net::TcpStream;
use compio::tls::{TlsConnector, TlsStream};
use futures::io::{AsyncReadExt as _, AsyncWriteExt as _};
use message_bus::transports::tls::{client_config_builder, load_ca_pem};
use rustls::pki_types::ServerName;
use server_common::MESSAGE_ALIGN;
use server_common::iobuf::Owned;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

const ZEROS: [u8; 4096] = [0; 4096];

/// What every TLS connection of one link shares.
#[derive(Clone)]
pub struct TlsContext {
    connector: TlsConnector,
    domain: Option<String>,
}

impl TlsContext {
    /// Reads the certificate authorities from disk, so the caller builds the
    /// link before the shard starts to serve.
    pub(crate) fn new(settings: &PeerTlsSettings) -> Result<Self, SettingsError> {
        if let Some(domain) = &settings.domain
            && ServerName::try_from(domain.as_str()).is_err()
        {
            return Err(SettingsError::InvalidDomain(domain.clone()));
        }
        let roots = if let Some(path) = &settings.ca_file {
            load_ca_pem(path).map_err(|error| SettingsError::CaFile {
                path: path.clone(),
                kind: error.kind(),
            })?
        } else {
            let mut roots = rustls::RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            roots
        };
        let config = client_config_builder()
            .map_err(SettingsError::TlsConfig)?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok(Self {
            connector: TlsConnector::from(Arc::new(config)),
            domain: settings.domain.clone(),
        })
    }
}

/// Connects to one node. The caller bounds the whole call with its timeout.
/// `host` is the name the node is known under, which its certificate is
/// verified against when the link sets no domain.
pub async fn dial(
    address: SocketAddr,
    tls: Option<&TlsContext>,
    host: Option<&str>,
) -> io::Result<(ReadHalf, WriteHalf)> {
    let stream = TcpStream::connect(address).await?;
    stream.set_nodelay(true)?;
    let Some(tls) = tls else {
        let (read, write) = stream.into_split();
        return Ok((ReadHalf::Plain(read), WriteHalf::Plain(write)));
    };
    let stream = match tls.domain.as_deref().or(host) {
        Some(name) => tls.connector.connect(name, stream).await?,
        None => {
            tls.connector
                .connect(&address.ip().to_string(), stream)
                .await?
        }
    };
    // The halves of this split take their lock for one poll. The split of
    // the runtime holds it across a pending read, which would stop every
    // write behind a read that waits for the next reply.
    let (read, write) = stream.split();
    Ok((ReadHalf::Tls(read), WriteHalf::Tls(write)))
}

pub enum ReadHalf {
    Plain(TcpStream),
    Tls(futures::io::ReadHalf<TlsStream<TcpStream>>),
}

impl ReadHalf {
    /// Appends exactly `additional` bytes from the peer to `buffer`. Plain
    /// TCP reads land in `buffer` straight from the kernel.
    pub(crate) async fn read_more(
        &mut self,
        mut buffer: Owned<MESSAGE_ALIGN>,
        additional: usize,
    ) -> io::Result<Owned<MESSAGE_ALIGN>> {
        if additional == 0 {
            return Ok(buffer);
        }
        let filled = buffer.as_slice().len();
        match self {
            Self::Plain(stream) => {
                IoBufMut::reserve_exact(&mut buffer, additional)
                    .map_err(|_| io::Error::from(io::ErrorKind::OutOfMemory))?;
                let BufResult(result, slice) = stream
                    .read_exact(buffer.slice(filled..filled + additional))
                    .await;
                result?;
                Ok(slice.into_inner())
            }
            Self::Tls(stream) => {
                let mut missing = additional;
                while missing > 0 {
                    let step = missing.min(ZEROS.len());
                    buffer.extend_from_slice(&ZEROS[..step]);
                    missing -= step;
                }
                stream
                    .read_exact(&mut buffer.as_mut_slice()[filled..])
                    .await?;
                Ok(buffer)
            }
        }
    }
}

pub enum WriteHalf {
    Plain(TcpStream),
    Tls(futures::io::WriteHalf<TlsStream<TcpStream>>),
}

impl WriteHalf {
    pub(crate) async fn write_frame(&mut self, frame: Vec<u8>) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.write_all(frame).await.0,
            Self::Tls(stream) => {
                stream.write_all(&frame).await?;
                stream.flush().await
            }
        }
    }
}
