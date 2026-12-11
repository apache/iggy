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

use ::configs::ConfigurationError;
use std::net::SocketAddr;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum McpRuntimeError {
    #[error("Failed to create async runtime: {0}")]
    RuntimeCreation(#[source] std::io::Error),
    #[error("Failed to register shutdown signal: {0}")]
    SignalRegistration(#[source] std::io::Error),
    #[error("Failed to load configuration: {0}")]
    Configuration(#[source] ConfigurationError),
    #[error("Failed to initialize telemetry log exporter: {0}")]
    LogExporter(#[source] opentelemetry_otlp::ExporterBuildError),
    #[error("Failed to initialize telemetry trace exporter: {0}")]
    TraceExporter(#[source] opentelemetry_otlp::ExporterBuildError),
    #[error("Failed to create service")]
    FailedToCreateService,
    #[error("Failed to start HTTP server")]
    FailedToStartHttpServer,
    #[error("Invalid HTTP address: {0}")]
    InvalidHttpAddress(String),
    #[error(
        "HTTP address {0} accepts connections from other hosts, set http.auth_token or bind a loopback address"
    )]
    MissingHttpAuthToken(SocketAddr),
    #[error("CORS allows every origin, set http.auth_token or list the allowed origins")]
    UnrestrictedCorsWithoutAuthToken,
    #[error("http.allowed_hosts cannot be empty")]
    EmptyAllowedHosts,
    #[error("Invalid CORS configuration: {0}")]
    InvalidCorsConfiguration(String),
    #[error("Failed to load the HTTP TLS certificate or key: {0}")]
    HttpTls(#[source] std::io::Error),
    #[error("Iggy client error")]
    IggyClient(#[from] iggy::prelude::ClientError),
    #[error("Iggy error")]
    IggyError(#[from] iggy::prelude::IggyError),
    #[error("Missing Iggy credentials")]
    MissingIggyCredentials,
    #[error("Missing TLS certificate file")]
    MissingTlsCertificateFile,
    #[error("Failed to create Iggy consumer ID")]
    FailedToCreateConsumerId,
    #[error("Invalid API path")]
    InvalidApiPath,
    #[error("Token file not found: {0}")]
    TokenFileNotFound(String),
    #[error("Failed to read token file '{0}': {1}")]
    TokenFileReadError(String, String),
    #[error("Token file is empty: {0}")]
    TokenFileEmpty(String),
    #[error("Failed to list config environment variables")]
    ListConfigEnvVars(#[source] std::io::Error),
}
