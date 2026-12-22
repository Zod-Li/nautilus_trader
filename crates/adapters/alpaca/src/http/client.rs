// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Asynchronous REST v2 client for Alpaca Markets built on [`nautilus_network::http::HttpClient`]
//! and [`nautilus_network::retry::RetryManager`].

use std::{fmt::Debug, num::NonZeroU32, time::Duration};

use ahash::AHashSet;
use http::Method;
use nautilus_network::{
    http::{HttpClient, HttpRedirectPolicy, create_standard_nautilus_headers},
    ratelimiter::quota::Quota,
    retry::{RetryConfig, RetryManager},
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    config::AlpacaConfig,
    error::{AlpacaError, AlpacaResult},
    http::{
        models::{
            AlpacaAccountConfigurationsResponse, AlpacaAccountResponse, AlpacaAssetResponse,
            AlpacaOrderRequest, AlpacaOrderResponse, AlpacaPositionResponse,
            AlpacaReplaceOrderRequest,
        },
        pagination::{OrdersPageCursor, PageCursorStep, append_unique_orders, order_cursor_timestamp},
        response::{
            SubmitRetryState, classify_response, handle_probe_miss_error,
            is_replace_conflict, should_probe_post_error,
        },
    },
};

const ALPACA_RATE_KEY: &str = "alpaca:rest";

/// Maximum page size supported by Alpaca `GET /v2/orders` (`limit=500`).
pub const ALPACA_ORDERS_PAGE_LIMIT: usize = 500;

/// Maximum pagination pages fetched in a single `list_orders` reconciliation sweep.
const MAX_ORDER_PAGINATION_PAGES: usize = 50;

/// Alpaca Markets v2 REST API client with rate limiting and retry classification.
pub struct AlpacaHttpClient {
    config: AlpacaConfig,
    client: HttpClient,
    retry_manager: RetryManager<AlpacaError>,
}

impl Debug for AlpacaHttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(AlpacaHttpClient))
            .field("environment", &self.config.environment)
            .field("http_base_url", &self.config.http_base_url)
            .field("venue", &self.config.venue)
            .field("api_key_id", &self.config.credential.masked_key_id())
            .finish()
    }
}

impl AlpacaHttpClient {
    /// Creates a new [`AlpacaHttpClient`] from a validated [`AlpacaConfig`].
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError::InvalidConfig`] if `config` validation or underlying [`HttpClient`] construction fails.
    pub fn new(config: AlpacaConfig) -> AlpacaResult<Self> {
        config.validate()?;

        let mut headers: std::collections::HashMap<String, String> =
            create_standard_nautilus_headers().into_iter().collect();
        for (k, v) in config.credential.to_http_headers() {
            headers.insert(k, v);
        }
        headers.insert("Content-Type".to_string(), "application/json".to_string());
        headers.insert("Accept".to_string(), "application/json".to_string());

        let rps = NonZeroU32::new(config.rate_limit_per_sec).ok_or_else(|| {
            AlpacaError::InvalidConfig("rate_limit_per_sec must be non-zero".to_string())
        })?;
        let quota = Quota::per_second(rps).ok_or_else(|| {
            AlpacaError::InvalidConfig("failed to construct rate limit quota".to_string())
        })?;

        let client = HttpClient::builder()
            .headers(headers)
            .default_quota(quota)
            .timeout_secs(config.timeout_secs)
            .redirect_policy(HttpRedirectPolicy::Reject)
            .build()
            .map_err(|e| AlpacaError::InvalidConfig(format!("failed to build HttpClient: {e}")))?;

        let retry_config = RetryConfig {
            max_retries: config.max_retries,
            initial_delay_ms: config.retry_initial_ms,
            max_delay_ms: config.retry_max_ms,
            backoff_factor: 2.0,
            jitter_ms: 50,
            operation_timeout_ms: Some(
                config.timeout_secs * 1000 * u64::from(config.max_retries + 1),
            ),
            immediate_first: false,
            max_elapsed_ms: None,
        };
        let retry_manager = RetryManager::new(retry_config);

        Ok(Self {
            config,
            client,
            retry_manager,
        })
    }

    /// Returns a reference to the client's [`AlpacaConfig`].
    #[must_use]
    pub const fn config(&self) -> &AlpacaConfig {
        &self.config
    }

    /// Queries `GET /v2/account`.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if transport, authentication, or deserialization fails.
    pub async fn get_account(&self) -> AlpacaResult<AlpacaAccountResponse> {
        self.request_json::<(), AlpacaAccountResponse>(Method::GET, "/v2/account", None, None).await
    }

    /// Queries `GET /v2/account/configurations`.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if transport, authentication, or deserialization fails.
    pub async fn get_account_configurations(&self) -> AlpacaResult<AlpacaAccountConfigurationsResponse> {
        self.request_json::<(), AlpacaAccountConfigurationsResponse>(Method::GET, "/v2/account/configurations", None, None).await
    }

    /// Queries `GET /v2/positions` for all open positions.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if transport, authentication, or deserialization fails.
    pub async fn list_positions(&self) -> AlpacaResult<Vec<AlpacaPositionResponse>> {
        self.request_json::<(), Vec<AlpacaPositionResponse>>(Method::GET, "/v2/positions", None, None).await
    }

    /// Queries `GET /v2/orders` with `limit=500` and automatic timestamp-cursor pagination
    /// so sessions with `> 50` or `> 500` orders are never truncated during reconciliation.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if transport, authentication, or deserialization fails.
    pub async fn list_orders(&self, status: Option<&str>) -> AlpacaResult<Vec<AlpacaOrderResponse>> {
        self.list_orders_paginated(status, None, None, ALPACA_ORDERS_PAGE_LIMIT)
            .await
    }

    /// Queries `GET /v2/orders` with explicit `limit` (clamped to `1..=500`) and automatic
    /// cursor pagination (`until` / `after`) with deduplication by venue `order.id`.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if transport, authentication, deserialization, or page limit fails.
    pub async fn list_orders_paginated(
        &self, status: Option<&str>, after: Option<&str>, until: Option<&str>, page_limit: usize,
    ) -> AlpacaResult<Vec<AlpacaOrderResponse>> {
        let effective_limit = page_limit.clamp(1, ALPACA_ORDERS_PAGE_LIMIT);
        let mut all_orders = Vec::new();
        let mut seen_ids = AHashSet::new();
        let mut cursor = OrdersPageCursor::new(after, until);
        if cursor.is_exhausted() {
            return Ok(all_orders);
        }
        for _ in 0..MAX_ORDER_PAGINATION_PAGES {
            let page = self.fetch_orders_page(status, &cursor, effective_limit).await?;
            let raw_len = page.len();
            let first_ts = page.first().map(|o| order_cursor_timestamp(o).to_string());
            let last_ts = page.last().map(|o| order_cursor_timestamp(o).to_string());
            let added = append_unique_orders(&mut all_orders, &mut seen_ids, page);
            if raw_len < effective_limit {
                return Ok(all_orders);
            }
            if added == 0 {
                return Err(AlpacaError::Transport(format!(
                    "Alpaca list_orders_paginated stalled on full page (limit={effective_limit}, added={added}); reconciliation incomplete"
                )));
            }
            match cursor.advance(first_ts.as_deref(), last_ts.as_deref()) {
                PageCursorStep::Advanced => {}
                PageCursorStep::Exhausted => return Ok(all_orders),
                PageCursorStep::Stalled => {
                    return Err(AlpacaError::Transport(format!(
                        "Alpaca list_orders_paginated stalled on full page (limit={effective_limit}, added={added}); reconciliation incomplete"
                    )));
                }
            }
        }
        Err(AlpacaError::Transport(format!(
            "Alpaca list_orders_paginated exceeded MAX_ORDER_PAGINATION_PAGES ({MAX_ORDER_PAGINATION_PAGES}); reconciliation truncated"
        )))
    }

    async fn fetch_orders_page(
        &self, status: Option<&str>, cursor: &OrdersPageCursor, limit: usize,
    ) -> AlpacaResult<Vec<AlpacaOrderResponse>> {
        let mut params = Vec::with_capacity(6);
        if let Some(s) = status { params.push(("status".to_string(), s.to_string())); }
        params.push(("limit".to_string(), limit.to_string()));
        params.push(("direction".to_string(), cursor.direction().to_string()));
        if let Some(ref a) = cursor.after { params.push(("after".to_string(), a.clone())); }
        if let Some(ref u) = cursor.until { params.push(("until".to_string(), u.clone())); }
        params.push(("nested".to_string(), "true".to_string()));
        self.request_json::<(), Vec<AlpacaOrderResponse>>(Method::GET, "/v2/orders", Some(params), None).await
    }

    /// Queries open orders via `GET /v2/orders?status=open` and automatically paginates
    /// if the initial page contains `>= 50` orders.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] on HTTP transport or deserialization failures.
    pub async fn list_open_orders(&self) -> AlpacaResult<Vec<AlpacaOrderResponse>> {
        self.list_orders(Some("open")).await
    }

    /// Queries `GET /v2/orders/{venue_order_id}`.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if the order is not found (`404`) or request fails.
    pub async fn get_order(&self, venue_order_id: &str) -> AlpacaResult<AlpacaOrderResponse> {
        let path = format!("/v2/orders/{}", venue_order_id.trim());
        let params = vec![("nested".to_string(), "true".to_string())];
        self.request_json::<(), AlpacaOrderResponse>(Method::GET, &path, Some(params), None)
            .await
    }

    /// Queries `GET /v2/orders:by_client_order_id?client_order_id={client_order_id}`.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if the order is not found (`404`) or request fails.
    pub async fn get_order_by_client_order_id(
        &self,
        client_order_id: &str,
    ) -> AlpacaResult<AlpacaOrderResponse> {
        let params = Some(vec![
            ("client_order_id".to_string(), client_order_id.to_string()),
            ("nested".to_string(), "true".to_string()),
        ]);
        self.request_json::<(), AlpacaOrderResponse>(
            Method::GET,
            "/v2/orders:by_client_order_id",
            params,
            None,
        )
        .await
    }

    /// Queries `GET /v2/orders:by_client_order_id?client_order_id={client_order_id}`
    /// (alias for [`Self::get_order_by_client_order_id`]).
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if the order is not found (`404`) or request fails.
    pub async fn get_order_by_client_id(
        &self,
        client_order_id: &str,
    ) -> AlpacaResult<AlpacaOrderResponse> {
        self.get_order_by_client_order_id(client_order_id).await
    }

    /// Submits a new order via `POST /v2/orders` (supports Simple, Limit, Bracket, and OCO orders)
    /// with idempotent `get_order_by_client_id` recovery on timeout, transport error, `5xx`, or `409`/`422`.
    ///
    /// Never blindly retries `POST /v2/orders` without first checking whether `request.client_order_id`
    /// already landed on Alpaca. If `get_order_by_client_id` finds the order on the venue, returns
    /// `Ok(existing_order)` directly so the caller emits `OrderAccepted` instead of a false `OrderRejected`.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError::DeterministicReject`] when `POST /v2/orders` is rejected with `403`/`422`
    /// and `get_order_by_client_id` confirms the order does not exist (`404`), or [`AlpacaError`] on
    /// unrecoverable transport/rate-limit failures.
    pub async fn submit_order(
        &self,
        request: &AlpacaOrderRequest,
    ) -> AlpacaResult<AlpacaOrderResponse> {
        let cid = request.client_order_id.trim();
        let mut state = SubmitRetryState::default();

        for attempt in 0..=self.config.max_retries {
            if attempt > 0 {
                tokio::time::sleep(self.compute_backoff_delay(attempt)).await;
            }
            if let Some(order) = self
                .try_submit_order_attempt(request, cid, attempt, &mut state)
                .await?
            {
                return Ok(order);
            }
        }

        Err(state.into_exhausted_error())
    }

    async fn try_submit_order_attempt(
        &self,
        request: &AlpacaOrderRequest,
        cid: &str,
        attempt: u32,
        state: &mut SubmitRetryState,
    ) -> AlpacaResult<Option<AlpacaOrderResponse>> {
        if state.need_pre_post_probe {
            match self.probe_pre_post_order(cid, attempt, &mut state.last_err).await {
                Ok(Some(existing)) => return Ok(Some(existing)),
                Ok(None) => {}
                Err(probe_err) if probe_err.is_retryable() => {
                    state.last_err = Some(probe_err);
                    return Ok(None);
                }
                Err(err) => return Err(err),
            }
        }
        match self
            .request_once_json::<AlpacaOrderRequest, AlpacaOrderResponse>(
                Method::POST,
                "/v2/orders",
                None,
                Some(request),
            )
            .await
        {
            Ok(order_resp) => Ok(Some(order_resp)),
            Err(post_err) => self.recover_submit_post_error(cid, attempt, post_err, state).await,
        }
    }

    async fn probe_pre_post_order(
        &self,
        cid: &str,
        attempt: u32,
        last_err: &mut Option<AlpacaError>,
    ) -> AlpacaResult<Option<AlpacaOrderResponse>> {
        match self.get_order_by_client_id_once(cid).await {
            Ok(existing_order) => {
                log::warn!(
                    "Recovered Alpaca order id={} (client_order_id={cid}, status={}) on pre-POST probe (attempt={attempt})",
                    existing_order.id,
                    existing_order.status
                );
                Ok(Some(existing_order))
            }
            Err(AlpacaError::DeterministicReject { status: 404, .. }) => {
                if last_err.as_ref().is_some_and(|e| !e.is_retryable())
                    && let Some(prev_err) = last_err.take()
                {
                    return Err(prev_err);
                }
                Ok(None)
            }
            Err(probe_err) => Err(probe_err),
        }
    }

    async fn recover_submit_post_error(
        &self,
        cid: &str,
        attempt: u32,
        post_err: AlpacaError,
        state: &mut SubmitRetryState,
    ) -> AlpacaResult<Option<AlpacaOrderResponse>> {
        if !should_probe_post_error(cid, attempt, &post_err) {
            return Err(post_err);
        }
        match self.get_order_by_client_id_once(cid).await {
            Ok(existing_order) => {
                log::warn!(
                    "Recovered Alpaca order id={} (client_order_id={cid}, status={}) via get_order_by_client_id after POST /v2/orders error: {post_err}",
                    existing_order.id,
                    existing_order.status
                );
                Ok(Some(existing_order))
            }
            Err(probe_err) => handle_probe_miss_error(post_err, probe_err, state),
        }
    }

    /// Modifies/replaces an existing order via `PATCH /v2/orders/{venue_order_id}` with
    /// idempotent recovery on retry `409`/`422` when a prior ambiguous transport attempt already
    /// replaced the order on Alpaca.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if the broker rejects the replacement (`422`) or transport fails.
    pub async fn replace_order(
        &self,
        venue_order_id: &str,
        request: &AlpacaReplaceOrderRequest,
    ) -> AlpacaResult<AlpacaOrderResponse> {
        let trimmed_vid = venue_order_id.trim();
        let path = format!("/v2/orders/{trimmed_vid}");
        let mut last_err: Option<AlpacaError> = None;

        for attempt in 0..=self.config.max_retries {
            if attempt > 0 {
                tokio::time::sleep(self.compute_backoff_delay(attempt)).await;
            }
            match self
                .request_once_json::<AlpacaReplaceOrderRequest, AlpacaOrderResponse>(
                    Method::PATCH,
                    &path,
                    None,
                    Some(request),
                )
                .await
            {
                Ok(resp) => return Ok(resp),
                Err(patch_err) => {
                    if attempt > 0
                        && !trimmed_vid.is_empty()
                        && is_replace_conflict(&patch_err)
                        && let Some(new_resp) = self
                            .probe_replaced_order_after_conflict(
                                trimmed_vid,
                                &path,
                                request.client_order_id.as_deref(),
                            )
                            .await
                    {
                        return Ok(new_resp);
                    }
                    if !patch_err.is_retryable() {
                        return Err(patch_err);
                    }
                    last_err = Some(patch_err);
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            AlpacaError::Transport("Alpaca replace_order exhausted retry attempts".to_string())
        }))
    }

    async fn probe_replaced_order_after_conflict(
        &self,
        trimmed_vid: &str,
        path: &str,
        expected_cid: Option<&str>,
    ) -> Option<AlpacaOrderResponse> {
        let old_resp = self
            .request_once_json::<(), AlpacaOrderResponse>(Method::GET, path, None, None)
            .await
            .ok()?;
        if !old_resp.status.trim().eq_ignore_ascii_case("replaced") {
            return None;
        }
        let new_id = old_resp.replaced_by.as_deref()?.trim();
        if new_id.is_empty() {
            return None;
        }
        let new_path = format!("/v2/orders/{new_id}");
        let new_resp = self
            .request_once_json::<(), AlpacaOrderResponse>(Method::GET, &new_path, None, None)
            .await
            .ok()?;
        if !expected_cid.is_none_or(|req_cid| new_resp.client_order_id == req_cid.trim()) {
            return None;
        }
        log::warn!(
            "Recovered Alpaca replace_order old_id={trimmed_vid} -> new_id={} via post-retry 409/422 probe",
            new_resp.id
        );
        Some(new_resp)
    }

    /// Cancels an open order via `DELETE /v2/orders/{venue_order_id}`.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if the order cannot be canceled (`422`/`404`) or transport fails.
    pub async fn cancel_order(&self, venue_order_id: &str) -> AlpacaResult<()> {
        let path = format!("/v2/orders/{}", venue_order_id.trim());
        self.request_empty(Method::DELETE, &path).await
    }

    /// Queries `GET /v2/assets?status=active&asset_class=us_equity`.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if transport or deserialization fails.
    pub async fn list_assets(&self) -> AlpacaResult<Vec<AlpacaAssetResponse>> {
        let params = Some(vec![
            ("status".to_string(), "active".to_string()),
            ("asset_class".to_string(), "us_equity".to_string()),
        ]);
        self.request_json::<(), Vec<AlpacaAssetResponse>>(Method::GET, "/v2/assets", params, None)
            .await
    }

    /// Queries `GET /v2/assets/{symbol}` for a single Alpaca asset.
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if `symbol` is invalid, the asset is missing (`404`),
    /// or transport/deserialization fails.
    pub async fn get_asset(&self, symbol: &str) -> AlpacaResult<AlpacaAssetResponse> {
        let trimmed = symbol.trim();
        if trimmed.is_empty()
            || trimmed == "."
            || trimmed.contains("..")
            || !trimmed
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'))
        {
            return Err(AlpacaError::Parse(format!(
                "invalid Alpaca asset symbol '{symbol}'"
            )));
        }
        let norm = trimmed.to_ascii_uppercase();
        let path = format!("/v2/assets/{norm}");
        self.request_json::<(), AlpacaAssetResponse>(Method::GET, &path, None, None)
            .await
    }

    async fn get_order_by_client_id_once(
        &self,
        client_order_id: &str,
    ) -> AlpacaResult<AlpacaOrderResponse> {
        let params = Some(vec![
            ("client_order_id".to_string(), client_order_id.to_string()),
            ("nested".to_string(), "true".to_string()),
        ]);
        self.request_once_json::<(), AlpacaOrderResponse>(
            Method::GET,
            "/v2/orders:by_client_order_id",
            params,
            None,
        )
        .await
    }

    fn compute_backoff_delay(&self, attempt: u32) -> Duration {
        let exp = attempt.saturating_sub(1).min(10);
        let factor = 1u64.checked_shl(exp).unwrap_or(u64::MAX);
        let delay_ms = self
            .config
            .retry_initial_ms
            .saturating_mul(factor)
            .min(self.config.retry_max_ms);
        Duration::from_millis(delay_ms)
    }

    async fn request_once_json<Req, Resp>(
        &self,
        method: Method,
        path: &str,
        params: Option<Vec<(String, String)>>,
        body_payload: Option<&Req>,
    ) -> AlpacaResult<Resp>
    where
        Req: Serialize + Sync,
        Resp: DeserializeOwned,
    {
        let url = format!("{}{path}", self.config.http_base_url);
        let serialized_body = match body_payload {
            Some(payload) => Some(
                serde_json::to_vec(payload)
                    .map_err(|e| AlpacaError::Parse(format!("failed to serialize request: {e}")))?,
            ),
            None => None,
        };

        let resp = self
            .client
            .request_with_params(
                method,
                url,
                params.as_ref(),
                None,
                serialized_body,
                Some(self.config.timeout_secs),
                Some(vec![ALPACA_RATE_KEY.to_string()]),
            )
            .await
            .map_err(|e| AlpacaError::Transport(e.to_string()))?;
        let classified = classify_response(resp)?;

        serde_json::from_slice::<Resp>(&classified.body).map_err(|e| {
            let preview = String::from_utf8_lossy(&classified.body);
            AlpacaError::Parse(format!(
                "failed to deserialize response from {path}: {e} (body='{preview}')"
            ))
        })
    }

    async fn request_json<Req, Resp>(
        &self,
        method: Method,
        path: &str,
        params: Option<Vec<(String, String)>>,
        body_payload: Option<&Req>,
    ) -> AlpacaResult<Resp>
    where
        Req: Serialize + Sync,
        Resp: DeserializeOwned,
    {
        let url = format!("{}{path}", self.config.http_base_url);
        let serialized_body = match body_payload {
            Some(payload) => Some(
                serde_json::to_vec(payload)
                    .map_err(|e| AlpacaError::Parse(format!("failed to serialize request: {e}")))?,
            ),
            None => None,
        };

        let response = self
            .retry_manager
            .invocation(
                path,
                || {
                    let url_clone = url.clone();
                    let method_clone = method.clone();
                    let params_clone = params.clone();
                    let body_clone = serialized_body.clone();
                    async move {
                        let resp = self
                            .client
                            .request_with_params(
                                method_clone,
                                url_clone,
                                params_clone.as_ref(),
                                None,
                                body_clone,
                                Some(self.config.timeout_secs),
                                Some(vec![ALPACA_RATE_KEY.to_string()]),
                            )
                            .await
                            .map_err(|e| AlpacaError::Transport(e.to_string()))?;
                        classify_response(resp)
                    }
                },
                AlpacaError::is_retryable,
                |retry_err| AlpacaError::Transport(retry_err.to_string()),
            )
            .execute()
            .await?;

        serde_json::from_slice::<Resp>(&response.body).map_err(|e| {
            let preview = String::from_utf8_lossy(&response.body);
            AlpacaError::Parse(format!(
                "failed to deserialize response from {path}: {e} (body='{preview}')"
            ))
        })
    }

    async fn request_empty(&self, method: Method, path: &str) -> AlpacaResult<()> {
        let url = format!("{}{path}", self.config.http_base_url);
        let _response = self
            .retry_manager
            .invocation(
                path,
                || {
                    let url_clone = url.clone();
                    let method_clone = method.clone();
                    async move {
                        let resp = self
                            .client
                            .request(
                                method_clone,
                                url_clone,
                                None,
                                None,
                                None,
                                Some(self.config.timeout_secs),
                                Some(vec![ALPACA_RATE_KEY.to_string()]),
                            )
                            .await
                            .map_err(|e| AlpacaError::Transport(e.to_string()))?;
                        classify_response(resp)
                    }
                },
                AlpacaError::is_retryable,
                |retry_err| AlpacaError::Transport(retry_err.to_string()),
            )
            .execute()
            .await?;
        Ok(())
    }
}
