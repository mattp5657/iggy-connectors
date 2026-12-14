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

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::{Request, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderValue, Method, StatusCode};
use axum::response::Response;
use integration::harness::TestBinaryError;
use reqwest::Client;
use std::future::pending;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const BULK_PATH: &str = "/_bulk";
const NDJSON: &str = "application/x-ndjson";

/// Stands between the sink and OpenSearch and forwards every request but the
/// first `_bulk`. That one is kept and never answered, like a request that
/// times out on its way, until the test delivers it with
/// [`HoldingProxy::deliver_held_request`].
pub struct HoldingProxy {
    pub base_url: String,
    state: ProxyState,
    server: JoinHandle<()>,
}

#[derive(Clone)]
struct ProxyState {
    upstream: String,
    http_client: Client,
    held: Arc<Mutex<Held>>,
}

enum Held {
    Nothing,
    Request { path_and_query: String, body: Bytes },
    Delivered,
}

impl HoldingProxy {
    pub async fn start(upstream: &str) -> Result<Self, TestBinaryError> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|error| setup_error(format!("Failed to bind the proxy: {error}")))?;
        let address = listener
            .local_addr()
            .map_err(|error| setup_error(format!("Failed to read the proxy address: {error}")))?;
        let state = ProxyState {
            upstream: upstream.trim_end_matches('/').to_string(),
            http_client: Client::new(),
            held: Arc::new(Mutex::new(Held::Nothing)),
        };
        let router = Router::new().fallback(forward).with_state(state.clone());
        let server = tokio::spawn(async move {
            // Ends when the fixture aborts the task.
            let _ = axum::serve(listener, router).await;
        });

        Ok(Self {
            base_url: format!("http://{address}"),
            state,
            server,
        })
    }

    /// Sends the held `_bulk` request to OpenSearch as the sink wrote it, and
    /// returns the response.
    pub async fn deliver_held_request(&self) -> Result<serde_json::Value, TestBinaryError> {
        let held = std::mem::replace(
            &mut *self.state.held.lock().expect("held request lock"),
            Held::Delivered,
        );
        let Held::Request {
            path_and_query,
            body,
        } = held
        else {
            return Err(invalid_state(
                "The proxy holds no _bulk request to deliver".to_string(),
            ));
        };

        let response = self
            .state
            .http_client
            .post(format!("{}{path_and_query}", self.state.upstream))
            .header(CONTENT_TYPE, NDJSON)
            .body(body)
            .send()
            .await
            .map_err(|error| {
                invalid_state(format!("Failed to deliver the held request: {error}"))
            })?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(invalid_state(format!(
                "The held request failed: status={status}, body={body}"
            )));
        }
        serde_json::from_str(&body)
            .map_err(|error| invalid_state(format!("Failed to parse the bulk response: {error}")))
    }
}

impl Drop for HoldingProxy {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn forward(State(state): State<ProxyState>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or_else(|| parts.uri.path().to_string(), ToString::to_string);
    let Ok(body) = to_bytes(body, usize::MAX).await else {
        return status_only(StatusCode::BAD_REQUEST);
    };

    if parts.method == Method::POST && parts.uri.path() == BULK_PATH {
        let first = {
            let mut held = state.held.lock().expect("held request lock");
            let first = matches!(*held, Held::Nothing);
            if first {
                *held = Held::Request {
                    path_and_query: path_and_query.clone(),
                    body: body.clone(),
                };
            }
            first
        };
        if first {
            // Never answered. The sink's timeout closes the connection, which
            // drops this future.
            return pending().await;
        }
    }

    let mut upstream_request = state
        .http_client
        .request(parts.method, format!("{}{path_and_query}", state.upstream))
        .body(body);
    if let Some(content_type) = parts.headers.get(CONTENT_TYPE) {
        upstream_request = upstream_request.header(CONTENT_TYPE, content_type);
    }
    let Ok(upstream_response) = upstream_request.send().await else {
        return status_only(StatusCode::BAD_GATEWAY);
    };

    let status = upstream_response.status();
    let content_type = upstream_response.headers().get(CONTENT_TYPE).cloned();
    let Ok(response_body) = upstream_response.bytes().await else {
        return status_only(StatusCode::BAD_GATEWAY);
    };
    let mut response = Response::new(Body::from(response_body));
    *response.status_mut() = status;
    if let Some(content_type) = content_type {
        response.headers_mut().insert(CONTENT_TYPE, content_type);
    } else {
        response
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    }
    response
}

fn status_only(status: StatusCode) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = status;
    response
}

fn setup_error(message: String) -> TestBinaryError {
    TestBinaryError::FixtureSetup {
        fixture_type: "HoldingProxy".to_string(),
        message,
    }
}

fn invalid_state(message: String) -> TestBinaryError {
    TestBinaryError::InvalidState { message }
}
