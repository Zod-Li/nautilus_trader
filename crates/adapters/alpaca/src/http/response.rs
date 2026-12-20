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

//! HTTP response classification and order retry predicates for Alpaca REST v2.

use nautilus_network::http::HttpResponse;

use crate::{
    error::{AlpacaError, AlpacaResult},
    http::models::{AlpacaApiErrorPayload, AlpacaOrderResponse},
};

#[derive(Default)]
pub(super) struct SubmitRetryState {
    pub(super) need_pre_post_probe: bool,
    pub(super) last_err: Option<AlpacaError>,
}

impl SubmitRetryState {
    pub(super) fn into_exhausted_error(self) -> AlpacaError {
        self.last_err.unwrap_or_else(|| {
            AlpacaError::Transport("Alpaca submit_order exhausted retry attempts".to_string())
        })
    }
}

pub(super) fn classify_response(resp: HttpResponse) -> AlpacaResult<HttpResponse> {
    let code = resp.status.as_u16();
    if (200..300).contains(&code) {
        return Ok(resp);
    }
    let parsed_err = serde_json::from_slice::<AlpacaApiErrorPayload>(&resp.body).ok();
    let err_code = parsed_err.as_ref().and_then(|p| p.code);
    let message = parsed_err
        .map(|p| p.message)
        .filter(|m| !m.trim().is_empty())
        .unwrap_or_else(|| String::from_utf8_lossy(&resp.body).into_owned());
    match code {
        401 => Err(AlpacaError::AuthError { status: code, message }),
        403 if err_code.is_none() => Err(AlpacaError::AuthError { status: code, message }),
        400 | 403 | 404 | 409 | 422 => Err(AlpacaError::DeterministicReject {
            status: code,
            code: err_code,
            message,
        }),
        429 => Err(AlpacaError::RateLimited { message }),
        500..=599 => Err(AlpacaError::RetryableServer { status: code, message }),
        _ => Err(AlpacaError::DeterministicReject {
            status: code,
            code: err_code,
            message,
        }),
    }
}

pub(super) fn should_probe_post_error(cid: &str, attempt: u32, post_err: &AlpacaError) -> bool {
    if cid.is_empty() {
        return false;
    }
    match post_err {
        AlpacaError::Transport(_)
        | AlpacaError::RetryableServer { .. }
        | AlpacaError::RateLimited { .. } => true,
        AlpacaError::DeterministicReject { status, .. } => {
            *status == 409
                || (*status == 422 && (attempt > 0 || is_duplicate_client_order_id_error(post_err)))
        }
        _ => false,
    }
}

pub(super) const fn is_replace_conflict(err: &AlpacaError) -> bool {
    matches!(
        err,
        AlpacaError::DeterministicReject { status, .. } if *status == 409 || *status == 422
    )
}

pub(super) fn is_duplicate_client_order_id_error(err: &AlpacaError) -> bool {
    match err {
        AlpacaError::DeterministicReject {
            status: 409 | 422,
            message,
            ..
        } => {
            let lower = message.to_ascii_lowercase();
            lower.contains("client_order_id")
                || lower.contains("unique")
                || lower.contains("duplicate")
                || lower.contains("already exists")
        }
        _ => false,
    }
}

pub(super) fn handle_probe_miss_error(
    post_err: AlpacaError,
    probe_err: AlpacaError,
    state: &mut SubmitRetryState,
) -> AlpacaResult<Option<AlpacaOrderResponse>> {
    let is_404 = matches!(
        probe_err,
        AlpacaError::DeterministicReject { status: 404, .. }
    );
    let is_dup_cid = !is_404 && is_duplicate_client_order_id_error(&post_err);
    if !post_err.is_retryable() && !is_dup_cid {
        return Err(post_err);
    }
    state.need_pre_post_probe = true;
    state.last_err = Some(if is_dup_cid { probe_err } else { post_err });
    Ok(None)
}
