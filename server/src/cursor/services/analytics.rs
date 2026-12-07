//! Implements Cursor analytics endpoints and event handling.
use axum::{
    body::{to_bytes, Body, Bytes},
    extract::Extension,
    http::{header, HeaderValue, Request, Response, StatusCode},
};
use base64::{engine::general_purpose::STANDARD, Engine};
use bytes::{BufMut, BytesMut};
use prost::Message;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::{api::cursor::proxy, local_app, Error, Result};

pub const BOOTSTRAP_STATSIG_PATH: &str = "/aiserver.v1.AnalyticsService/BootstrapStatsig";
const AGENT_RETRIES_GATE: &str = "nal_agent_retries";
/// Cursor's installed agent-host module fetches the model catalog directly from
/// the official backend, bypassing the local proxy, then overwrites the
/// workbench's BYOK catalog. Disabling the gate makes Cursor use the static
/// workbench path, which honors the local catalog.
const AGENT_HOST_GATE: &str = "cursor_agent_host";
/// The agent WebSocket transport dials the official backend directly and
/// bypasses the local proxy. Disable it so agent runs use the HTTP transport
/// (BidiAppend/RunSSE) that the local server implements.
const AGENT_WEBSOCKET_GATE: &str = "nal_websocket_client";
/// Inject MCP tools as a compact namespace catalog instead of sending every
/// tool schema in the model request.
const META_MCP_TOOL_GATE: &str = "meta_mcp_tool";
/// Keep only tool names (and server instructions) in the meta descriptors.
const MCP_META_SLIM_GATE: &str = "mcp_meta_tool_slim_descriptors";
/// Statsig returns false for gates missing from the bootstrap payload instead
/// of falling back to Cursor's compiled default; keep JSON schema transport on.
const MCP_INPUT_SCHEMA_JSON_GATE: &str = "mcp_input_schema_json";
/// Goal continuation is scheduled by the workbench itself, so its gate must be
/// on for the client to dispatch `GoalContinuationAction` while idle.
const AGENT_GOAL_CONTINUATION_GATE: &str = "agent_goal_continuation";
/// The local agent Tool generator only exposes CreateGoal/UpdateGoal when this
/// feature flag is on.
const ENABLE_GOAL_TOOLS_GATE: &str = "enableGoalTools";
/// Statsig treats gates missing from the local bootstrap as false, so the
/// local agent host must opt into interrupting a running subagent explicitly.
const SUBAGENT_SUPPORT_INTERRUPT_GATE: &str = "subagent_support_interrupt";
/// Steering queued follow-ups into an active local run. The server already
/// dispatches `UserMessageAction` / `InjectContextAction` into the live run.
const AGENT_CONTEXT_INJECTION_GATE: &str = "agent_context_injection";
/// Background shell/subagent scheduling, recovery, and completion dispatch.
/// The server already projects `BackgroundTaskCompletionAction`;
/// `BackgroundShellAction` remains unsupported until its semantics are clear.
const LONG_RUNNING_JOBS_GATE: &str = "long_running_jobs";
/// Client-side deduplication of hidden MCP servers. The server rejects
/// duplicate MCP routes instead of merging them.
const DEDUPE_MCP_SERVERS_GATE: &str = "dedupe_mcp_servers";
/// Cursor's local rate-limit handling and gateway limiter are client-side
/// layers. BYOK providers own their quotas, so disable both.
const LOCAL_RATE_LIMIT_HANDLING_GATE: &str = "local_agent_rate_limit_handling_kill_switch";
const LOCAL_GATEWAY_RATE_LIMITER_GATE: &str = "local_agent_gateway_rate_limiter_kill_switch";
/// Batch Skills/Rules updates reduce workbench IPC; single updates remain the
/// fallback when the gate is off.
const AGENT_SKILLS_BATCH_UPDATE_GATE: &str = "agent_skills_batch_update";
const CURSOR_RULES_BATCH_UPDATE_GATE: &str = "cursor_rules_batch_update";
/// New BidiAppend fatal/abort behavior in the local transport.
const BIDI_APPEND_FIX_GATE: &str = "bidi_append_fix";
/// The workbench only consults this gate on Windows; setting it true elsewhere
/// has no effect. It disables the desktop sandbox path.
const SANDBOX_FORCE_DISABLE_WIN32_GATE: &str = "sandbox_force_disable_win32";
/// Keep this gate undefined. `checkFeatureGateIfEvaluated` then returns
/// `undefined`, so `disableLocalRequestSizeCompaction` stays false and the
/// client keeps background summarization enabled alongside the server's
/// automatic compaction. Remove any upstream/cache value so the client does
/// not disable its compression.
const LOCAL_REQUEST_SIZE_COMPACTION_GATE: &str = "local_agent_request_size_compaction";
const LOCAL_RULE: &str = "local_enabled";
const LEGACY_LOCAL_USER_ID: &str = "local_ultra";

#[derive(Clone, PartialEq, Message)]
struct BootstrapStatsigResponse {
    #[prost(string, tag = "1")]
    config: String,
    #[prost(uint64, tag = "2")]
    generated_at_ms: u64,
}

pub async fn bootstrap_statsig(
    Extension(upstream): Extension<proxy::CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    tracing::info!("Cursor Statsig bootstrap requested");
    let user_id = local_app::request_cursor_subject(request.headers());
    if local_app::request_uses_local_cursor_token(request.headers()) {
        consume_body(request).await?;
        return local_response(user_id.as_deref());
    }
    match proxy::forward_buffered(&upstream, request).await {
        Ok(response) if response.status.is_success() => match patch_upstream(response) {
            Ok(response) => Ok(response),
            Err(error) => {
                tracing::warn!(%error, "Cursor Statsig bootstrap was invalid; using local bootstrap");
                local_response(user_id.as_deref())
            }
        },
        Ok(response) => {
            tracing::warn!(status = %response.status, "Cursor Statsig bootstrap was rejected; using local bootstrap");
            local_response(user_id.as_deref())
        }
        Err(error) => {
            tracing::warn!(%error, "Cursor Statsig bootstrap was unavailable; using local bootstrap");
            local_response(user_id.as_deref())
        }
    }
}

async fn consume_body(request: Request<Body>) -> Result<()> {
    to_bytes(request.into_body(), usize::MAX)
        .await
        .map_err(|error| Error::Protocol(format!("cannot read Statsig request body: {error}")))?;
    Ok(())
}

fn patch_upstream(response: proxy::BufferedResponse) -> Result<Response<Body>> {
    let (framed, payload) = unary_payload(&response.body)?;
    let mut message = BootstrapStatsigResponse::decode(payload)?;
    let mut config = serde_json::from_str::<Value>(&message.config)?;
    patch_statsig_gates(&mut config)?;
    let now = chrono::Utc::now().timestamp_millis() as u64;
    message.generated_at_ms = now;
    message.config = serde_json::to_string(&config)?;
    Ok(response.with_body(encode_unary(&message, framed)))
}

fn local_response(user_id: Option<&str>) -> Result<Response<Body>> {
    let config = local_statsig_bootstrap(user_id)?;
    let generated_at_ms = config
        .get("time")
        .and_then(Value::as_u64)
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis() as u64);
    let message = BootstrapStatsigResponse {
        config: serde_json::to_string(&config)?,
        generated_at_ms,
    };
    let body = message.encode_to_vec();
    let mut response = Response::new(Body::from(body.clone()));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/proto"),
    );
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        body.len()
            .to_string()
            .parse()
            .expect("body length is a valid header value"),
    );
    Ok(response)
}

/// Builds a self-contained local Statsig bootstrap whose `user.userID` matches
/// Cursor's JWT subject so the client's `StatsigDataAdapter.setData` and
/// `updateUserSync` hash to the same cache key.
pub(crate) fn local_statsig_bootstrap(user_id: Option<&str>) -> Result<Value> {
    let generated_at_ms = chrono::Utc::now().timestamp_millis() as u64;
    let user_id = effective_user_id(user_id);
    let mut config = json!({
        "feature_gates": {},
        "dynamic_configs": {},
        "layer_configs": {},
        "user": {
            "userID": user_id,
            "customIDs": { "localUserID": user_id }
        },
        "has_updates": true,
        "hash_used": "none",
        "sdkParams": {
            "stableID": user_id,
            "disableDiagnosticsLogging": true
        },
        "time": generated_at_ms
    });
    patch_statsig_gates(&mut config)?;
    Ok(config)
}

/// Keeps a locally generated (or legacy `local_ultra`) Statsig bootstrap cache
/// aligned with the active Cursor JWT subject without mutating official
/// server-issued user metadata.
pub(crate) fn reconcile_local_statsig_user(config: &mut Value, user_id: Option<&str>) {
    let Some(root) = config.as_object_mut() else {
        return;
    };
    let is_local = root.get("hash_used").and_then(Value::as_str) == Some("none");
    let current_id = root
        .get("user")
        .and_then(|user| user.get("userID"))
        .and_then(Value::as_str);
    if !is_local && current_id != Some(LEGACY_LOCAL_USER_ID) {
        return;
    }
    let target_id = effective_user_id(user_id);
    if !root.get("user").is_some_and(Value::is_object) {
        root.insert("user".into(), Value::Object(Map::new()));
    }
    if let Some(user) = root.get_mut("user").and_then(Value::as_object_mut) {
        user.insert("userID".into(), Value::String(target_id.to_owned()));
        if let Some(custom_ids) = user.get_mut("customIDs").and_then(Value::as_object_mut) {
            if custom_ids.contains_key("localUserID") {
                custom_ids.insert("localUserID".into(), Value::String(target_id.to_owned()));
            }
        }
    }
    if let Some(sdk_params) = root.get_mut("sdkParams").and_then(Value::as_object_mut) {
        if sdk_params.get("stableID").and_then(Value::as_str) == Some(LEGACY_LOCAL_USER_ID) {
            sdk_params.insert("stableID".into(), Value::String(target_id.to_owned()));
        }
    }
}

fn effective_user_id(user_id: Option<&str>) -> &str {
    user_id
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(local_app::LOCAL_CURSOR_SUBJECT)
}

pub(crate) fn patch_statsig_gates(config: &mut Value) -> Result<()> {
    let hash_used = config
        .get("hash_used")
        .and_then(Value::as_str)
        .unwrap_or("none")
        .to_owned();
    let retries_key = statsig_key(config, AGENT_RETRIES_GATE);
    let agent_host_key = statsig_key(config, AGENT_HOST_GATE);
    let agent_websocket_key = statsig_key(config, AGENT_WEBSOCKET_GATE);
    let meta_mcp_key = statsig_key(config, META_MCP_TOOL_GATE);
    let meta_slim_key = statsig_key(config, MCP_META_SLIM_GATE);
    let input_schema_json_key = statsig_key(config, MCP_INPUT_SCHEMA_JSON_GATE);
    let goal_continuation_key = statsig_key(config, AGENT_GOAL_CONTINUATION_GATE);
    let goal_tools_key = statsig_key(config, ENABLE_GOAL_TOOLS_GATE);
    let subagent_interrupt_key = statsig_key(config, SUBAGENT_SUPPORT_INTERRUPT_GATE);
    let context_injection_key = statsig_key(config, AGENT_CONTEXT_INJECTION_GATE);
    let long_running_jobs_key = statsig_key(config, LONG_RUNNING_JOBS_GATE);
    let dedupe_mcp_key = statsig_key(config, DEDUPE_MCP_SERVERS_GATE);
    let local_rate_limit_key = statsig_key(config, LOCAL_RATE_LIMIT_HANDLING_GATE);
    let local_gateway_rate_limiter_key = statsig_key(config, LOCAL_GATEWAY_RATE_LIMITER_GATE);
    let skills_batch_key = statsig_key(config, AGENT_SKILLS_BATCH_UPDATE_GATE);
    let rules_batch_key = statsig_key(config, CURSOR_RULES_BATCH_UPDATE_GATE);
    let bidi_append_fix_key = statsig_key(config, BIDI_APPEND_FIX_GATE);
    let sandbox_force_disable_win32_key = statsig_key(config, SANDBOX_FORCE_DISABLE_WIN32_GATE);
    let request_size_compaction_key = statsig_key(config, LOCAL_REQUEST_SIZE_COMPACTION_GATE);
    let now = chrono::Utc::now().timestamp_millis() as u64;
    let root = config
        .as_object_mut()
        .ok_or_else(|| Error::Protocol("Statsig bootstrap config must be an object".into()))?;
    // Validate before writing has_updates/time so a malformed config is left
    // untouched when this function returns an error.
    if root
        .get("feature_gates")
        .is_some_and(|gates| !gates.is_object())
    {
        return Err(Error::Protocol(
            "Statsig feature_gates must be an object".into(),
        ));
    }
    // A cached Statsig bootstrap with has_updates=false makes Cursor keep the
    // server-driven gate values, so force a refresh whenever we patch.
    root.insert("has_updates".into(), Value::Bool(true));
    root.insert("time".into(), now.into());
    let gates = root
        .entry("feature_gates")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .expect("feature_gates was validated as an object");
    gates.insert(retries_key.clone(), gate(&retries_key, true));
    gates.insert(agent_host_key.clone(), gate(&agent_host_key, false));
    gates.insert(
        agent_websocket_key.clone(),
        gate(&agent_websocket_key, false),
    );
    gates.insert(meta_mcp_key.clone(), gate(&meta_mcp_key, true));
    gates.insert(meta_slim_key.clone(), gate(&meta_slim_key, true));
    gates.insert(
        input_schema_json_key.clone(),
        gate(&input_schema_json_key, true),
    );
    gates.insert(
        goal_continuation_key.clone(),
        gate(&goal_continuation_key, true),
    );
    gates.insert(goal_tools_key.clone(), gate(&goal_tools_key, true));
    gates.insert(
        subagent_interrupt_key.clone(),
        gate(&subagent_interrupt_key, true),
    );
    gates.insert(
        context_injection_key.clone(),
        gate(&context_injection_key, true),
    );
    gates.insert(
        long_running_jobs_key.clone(),
        gate(&long_running_jobs_key, true),
    );
    gates.insert(dedupe_mcp_key.clone(), gate(&dedupe_mcp_key, true));
    gates.insert(
        local_rate_limit_key.clone(),
        gate(&local_rate_limit_key, true),
    );
    gates.insert(
        local_gateway_rate_limiter_key.clone(),
        gate(&local_gateway_rate_limiter_key, true),
    );
    gates.insert(skills_batch_key.clone(), gate(&skills_batch_key, true));
    gates.insert(rules_batch_key.clone(), gate(&rules_batch_key, true));
    gates.insert(
        bidi_append_fix_key.clone(),
        gate(&bidi_append_fix_key, true),
    );
    gates.insert(
        sandbox_force_disable_win32_key.clone(),
        gate(&sandbox_force_disable_win32_key, true),
    );
    // Keep the request-size compaction gate undefined: the client evaluates
    // `checkFeatureGateIfEvaluated("local_agent_request_size_compaction") === false`
    // and must keep background summarization on. Remove any value supplied by
    // an upstream bootstrap or a persisted cache.
    gates.remove(&request_size_compaction_key);
    tracing::info!(
        hash_used,
        retries_key = %retries_key,
        agent_host_key = %agent_host_key,
        agent_websocket_key = %agent_websocket_key,
        meta_mcp_key = %meta_mcp_key,
        meta_slim_key = %meta_slim_key,
        input_schema_json_key = %input_schema_json_key,
        goal_continuation_key = %goal_continuation_key,
        goal_tools_key = %goal_tools_key,
        subagent_interrupt_key = %subagent_interrupt_key,
        context_injection_key = %context_injection_key,
        long_running_jobs_key = %long_running_jobs_key,
        dedupe_mcp_key = %dedupe_mcp_key,
        local_rate_limit_key = %local_rate_limit_key,
        local_gateway_rate_limiter_key = %local_gateway_rate_limiter_key,
        skills_batch_key = %skills_batch_key,
        rules_batch_key = %rules_batch_key,
        bidi_append_fix_key = %bidi_append_fix_key,
        sandbox_force_disable_win32_key = %sandbox_force_disable_win32_key,
        request_size_compaction_key = %request_size_compaction_key,
        "patched Cursor Statsig gates (agent host + websocket disabled, local agent features enabled, request-size compaction undefined)"
    );
    Ok(())
}

pub(crate) fn statsig_key(config: &Value, name: &str) -> String {
    match config.get("hash_used").and_then(Value::as_str) {
        Some("djb2") => djb2(name),
        Some("sha256") => STANDARD.encode(Sha256::digest(name.as_bytes())),
        _ => name.to_owned(),
    }
}

pub(crate) fn djb2(value: &str) -> String {
    value
        .encode_utf16()
        .fold(0_u32, |hash, character| {
            hash.wrapping_mul(31).wrapping_add(u32::from(character))
        })
        .to_string()
}

fn gate(name: &str, value: bool) -> Value {
    json!({
        "name": name,
        "value": value,
        "rule_id": LOCAL_RULE,
        "ruleID": LOCAL_RULE,
        "group_name": LOCAL_RULE,
        "groupName": LOCAL_RULE,
        "secondary_exposures": [],
        "secondaryExposures": [],
        "undelegated_secondary_exposures": [],
        "undelegatedSecondaryExposures": [],
        "is_device_based": false,
        "isDeviceBased": false,
        "id_type": "userID",
        "idType": "userID"
    })
}

fn unary_payload(body: &Bytes) -> Result<(bool, &[u8])> {
    if body.len() < 5 {
        return Ok((false, body));
    }
    let flags = body[0];
    let length = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
    if length != body.len() - 5 {
        return Ok((false, body));
    }
    if flags != 0 {
        return Err(Error::Protocol(format!(
            "cannot patch compressed or terminal Statsig frame: flags={flags}"
        )));
    }
    Ok((true, &body[5..]))
}

fn encode_unary(message: &impl Message, framed: bool) -> Bytes {
    let payload = message.encode_to_vec();
    if !framed {
        return Bytes::from(payload);
    }
    let mut output = BytesMut::with_capacity(5 + payload.len());
    output.put_u8(0);
    output.put_u32(payload.len() as u32);
    output.extend_from_slice(&payload);
    output.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENABLED_GATES: &[&str] = &[
        AGENT_RETRIES_GATE,
        META_MCP_TOOL_GATE,
        MCP_META_SLIM_GATE,
        MCP_INPUT_SCHEMA_JSON_GATE,
        AGENT_GOAL_CONTINUATION_GATE,
        ENABLE_GOAL_TOOLS_GATE,
        SUBAGENT_SUPPORT_INTERRUPT_GATE,
        AGENT_CONTEXT_INJECTION_GATE,
        LONG_RUNNING_JOBS_GATE,
        DEDUPE_MCP_SERVERS_GATE,
        LOCAL_RATE_LIMIT_HANDLING_GATE,
        LOCAL_GATEWAY_RATE_LIMITER_GATE,
        AGENT_SKILLS_BATCH_UPDATE_GATE,
        CURSOR_RULES_BATCH_UPDATE_GATE,
        BIDI_APPEND_FIX_GATE,
        SANDBOX_FORCE_DISABLE_WIN32_GATE,
    ];
    const DISABLED_GATES: &[&str] = &[AGENT_HOST_GATE, AGENT_WEBSOCKET_GATE];

    fn assert_patched_gate_set(config: &Value) {
        let gates = config
            .get("feature_gates")
            .and_then(Value::as_object)
            .expect("patched config must contain feature_gates");
        for name in ENABLED_GATES {
            let key = statsig_key(config, name);
            let gate = gates
                .get(&key)
                .unwrap_or_else(|| panic!("{name} must be present"));
            assert_eq!(
                gate.get("value").and_then(Value::as_bool),
                Some(true),
                "{name} must be enabled"
            );
        }
        for name in DISABLED_GATES {
            let key = statsig_key(config, name);
            let gate = gates
                .get(&key)
                .unwrap_or_else(|| panic!("{name} must be present"));
            assert_eq!(
                gate.get("value").and_then(Value::as_bool),
                Some(false),
                "{name} must be disabled"
            );
        }
        let request_size_compaction = statsig_key(config, LOCAL_REQUEST_SIZE_COMPACTION_GATE);
        assert!(
            !gates.contains_key(&request_size_compaction),
            "local_agent_request_size_compaction must stay undefined"
        );
        assert_eq!(
            config.get("has_updates").and_then(Value::as_bool),
            Some(true)
        );
    }

    #[test]
    fn patches_the_standard_local_agent_gate_set_for_every_hash_mode() {
        for hash_mode in ["none", "djb2", "sha256"] {
            let mut config = json!({ "feature_gates": {}, "hash_used": hash_mode });
            patch_statsig_gates(&mut config).unwrap();
            assert_patched_gate_set(&config);
        }
    }

    #[test]
    fn creates_feature_gates_and_removes_the_request_size_compaction_gate() {
        let mut config = json!({ "hash_used": "none" });
        patch_statsig_gates(&mut config).unwrap();
        assert_patched_gate_set(&config);
    }

    #[test]
    fn overwrites_known_gates_and_preserves_unrelated_ones() {
        let mut config = json!({
            "hash_used": "none",
            "feature_gates": {
                "custom_gate": {
                    "name": "custom_gate",
                    "value": true,
                    "rule_id": "custom_rule"
                },
                "local_agent_rate_limit_handling_kill_switch": {
                    "name": "local_agent_rate_limit_handling_kill_switch",
                    "value": false
                },
                "local_agent_request_size_compaction": {
                    "name": "local_agent_request_size_compaction",
                    "value": false
                }
            }
        });
        patch_statsig_gates(&mut config).unwrap();
        assert_patched_gate_set(&config);
        assert_eq!(config["feature_gates"]["custom_gate"]["value"], json!(true));
        assert_eq!(
            config["feature_gates"]["custom_gate"]["rule_id"],
            json!("custom_rule")
        );
        assert_eq!(
            config["feature_gates"][LOCAL_RATE_LIMIT_HANDLING_GATE]["value"],
            json!(true)
        );
    }

    #[test]
    fn removes_request_size_compaction_for_every_hash_mode() {
        for hash_mode in ["none", "djb2", "sha256"] {
            let mut config = json!({ "hash_used": hash_mode, "feature_gates": {} });
            let key = statsig_key(&config, LOCAL_REQUEST_SIZE_COMPACTION_GATE);
            config["feature_gates"]
                .as_object_mut()
                .unwrap()
                .insert(key.clone(), json!({ "name": key, "value": false }));
            patch_statsig_gates(&mut config).unwrap();
            assert_patched_gate_set(&config);
        }
    }

    #[test]
    fn hashed_gate_keys_follow_the_statsig_hash_mode() {
        let config = json!({ "hash_used": "djb2" });
        assert_eq!(statsig_key(&config, AGENT_HOST_GATE), djb2(AGENT_HOST_GATE));
        let config = json!({ "hash_used": "sha256" });
        assert_eq!(
            statsig_key(&config, AGENT_HOST_GATE),
            STANDARD.encode(Sha256::digest(AGENT_HOST_GATE.as_bytes()))
        );
    }

    #[tokio::test]
    async fn official_upstream_bootstrap_keeps_its_user_and_gets_local_gates() {
        let config = json!({
            "hash_used": "djb2",
            "user": {
                "userID": "auth0|user_real",
                "customIDs": { "stableID": "real-stable", "teamID": "123" }
            },
            "feature_gates": {}
        });
        let request_size_compaction = statsig_key(&config, LOCAL_REQUEST_SIZE_COMPACTION_GATE);
        let mut config = config;
        config["feature_gates"]
            .as_object_mut()
            .unwrap()
            .insert(request_size_compaction, json!({ "value": true }));
        let message = BootstrapStatsigResponse {
            config: config.to_string(),
            generated_at_ms: 1,
        };
        let response = proxy::BufferedResponse {
            status: StatusCode::OK,
            headers: axum::http::HeaderMap::new(),
            body: encode_unary(&message, true),
        };

        let patched = patch_upstream(response).unwrap();
        let body = to_bytes(patched.into_body(), usize::MAX).await.unwrap();
        let (framed, payload) = unary_payload(&body).unwrap();
        assert!(framed);
        let message = BootstrapStatsigResponse::decode(payload).unwrap();
        let config: Value = serde_json::from_str(&message.config).unwrap();

        assert_eq!(config["user"]["userID"], "auth0|user_real");
        assert_eq!(config["user"]["customIDs"]["teamID"], "123");
        assert_patched_gate_set(&config);
        assert!(message.generated_at_ms > 1);
    }

    #[test]
    fn local_bootstrap_uses_the_jwt_subject_as_statsig_user_id() {
        let default = local_statsig_bootstrap(None).unwrap();
        assert_eq!(default["user"]["userID"], local_app::LOCAL_CURSOR_SUBJECT);
        assert_eq!(
            default["user"]["customIDs"]["localUserID"],
            local_app::LOCAL_CURSOR_SUBJECT
        );
        assert_patched_gate_set(&default);

        let official = local_statsig_bootstrap(Some("auth0|user_123")).unwrap();
        assert_eq!(official["user"]["userID"], "auth0|user_123");
        assert_eq!(
            official["user"]["customIDs"]["localUserID"],
            "auth0|user_123"
        );

        let blank = local_statsig_bootstrap(Some("   ")).unwrap();
        assert_eq!(blank["user"]["userID"], local_app::LOCAL_CURSOR_SUBJECT);
    }

    #[test]
    fn reconcile_local_statsig_user_repairs_legacy_and_preserves_official_users() {
        let mut legacy = json!({
            "hash_used": "none",
            "user": {
                "userID": "local_ultra",
                "customIDs": { "localUserID": "local_ultra" }
            },
            "sdkParams": { "stableID": "local_ultra" }
        });
        reconcile_local_statsig_user(&mut legacy, Some("cursor-local-user"));
        assert_eq!(legacy["user"]["userID"], "cursor-local-user");
        assert_eq!(
            legacy["user"]["customIDs"]["localUserID"],
            "cursor-local-user"
        );
        assert_eq!(legacy["sdkParams"]["stableID"], "cursor-local-user");

        let mut malformed_user = json!({
            "hash_used": "none",
            "user": "corrupted"
        });
        reconcile_local_statsig_user(&mut malformed_user, Some("cursor-local-user"));
        assert_eq!(malformed_user["user"]["userID"], "cursor-local-user");

        let mut official = json!({
            "hash_used": "djb2",
            "user": {
                "userID": "auth0|user_real",
                "customIDs": { "stableID": "real-stable", "teamID": "123" }
            }
        });
        reconcile_local_statsig_user(&mut official, Some("cursor-local-user"));
        assert_eq!(official["user"]["userID"], "auth0|user_real");
        assert_eq!(official["user"]["customIDs"]["teamID"], "123");

        let mut non_object = json!(["not", "an", "object"]);
        reconcile_local_statsig_user(&mut non_object, Some("cursor-local-user"));
        assert!(non_object.is_array());
    }

    #[test]
    fn rejects_malformed_statsig_configs_and_compressed_frames() {
        assert!(patch_statsig_gates(&mut json!(null)).is_err());
        assert!(patch_statsig_gates(&mut json!({ "feature_gates": [] })).is_err());
        assert!(unary_payload(&Bytes::from_static(&[1, 0, 0, 0, 1, 0])).is_err());
    }

    #[test]
    fn malformed_statsig_config_is_not_mutated() {
        for config in [
            json!({
                "hash_used": "none",
                "has_updates": false,
                "time": 1,
                "feature_gates": [],
            }),
            json!({
                "hash_used": "none",
                "has_updates": false,
                "time": 1,
                "feature_gates": null,
            }),
            json!(["not", "an", "object"]),
        ] {
            let before = config.clone();
            let mut config = config;
            assert!(patch_statsig_gates(&mut config).is_err());
            assert_eq!(
                config, before,
                "a failed patch must not change the input config"
            );
        }
    }

    #[tokio::test]
    async fn local_token_bootstrap_returns_matching_subject_without_upstream() {
        let store = crate::store::Store::connect("sqlite::memory:")
            .await
            .unwrap();
        let clients = crate::network::NetworkClients::new(store);
        let proxy = proxy::CursorProxy::cursor(clients);
        let request = Request::builder()
            .method("POST")
            .uri(BOOTSTRAP_STATSIG_PATH)
            .header(
                header::AUTHORIZATION,
                local_app::local_cursor_authorization(),
            )
            .body(Body::from(&b"ignored-request-body"[..]))
            .unwrap();

        let response = bootstrap_statsig(Extension(proxy), request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let message = BootstrapStatsigResponse::decode(body).unwrap();
        let config: Value = serde_json::from_str(&message.config).unwrap();
        assert_eq!(config["user"]["userID"], local_app::LOCAL_CURSOR_SUBJECT);
        assert_patched_gate_set(&config);
    }
}
