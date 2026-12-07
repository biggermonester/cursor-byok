//! Tracks running Tool executions and coordinates cancellation and cleanup.
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
};

use tokio::sync::Mutex;

use crate::{
    cursor::goal::GoalHandle,
    cursor::protocol::proto::agent::v1 as pb,
    model::{ModelSpec, SubagentKind, ToolCall},
    Error, Result,
};

use super::{
    edit::EditWrite,
    subagent_models::{SubagentModelChoices, SubagentModelRegistry},
};

#[derive(Clone, Default)]
pub struct CursorToolRuntime {
    next_id: Arc<AtomicU32>,
    execs: Arc<Mutex<HashMap<u32, PendingExec>>>,
    interactions: Arc<Mutex<HashMap<u32, PendingInteraction>>>,
    completed: Arc<Mutex<HashMap<u32, String>>>,
    interrupted: Arc<Mutex<HashSet<u32>>>,
    /// Tool call IDs explicitly moved to the background by
    /// `BackgroundShellAction` / `BackgroundSubagentAction`, keyed by exec ID
    /// so duplicate provider call IDs cannot clear each other's marker.
    backgrounded: Arc<Mutex<HashSet<u32>>>,
    /// Call IDs whose background action arrived before the exec was reserved.
    /// The next `reserve_exec_stage` consumes the entry and marks that exec.
    pending_backgrounded: Arc<Mutex<HashSet<String>>>,
}

pub(crate) struct PendingExec {
    pub call: ToolCall,
    pub context: ExecContext,
    pub started_at_ms: u64,
    pub stdout: String,
    pub stderr: String,
    pub stage: ExecStage,
}

pub(crate) enum ExecStage {
    Direct,
    DynamicMcp(pb::McpToolDefinition),
    EditRead,
    EditWrite(EditWrite),
}

#[derive(Clone, Debug, Default)]
pub struct ExecContext {
    pub conversation_id: String,
    pub root_conversation_id: String,
    pub default_subagent_model: String,
    pub subagent_overrides: Vec<(SubagentKind, SubagentModel)>,
    pub subagent_models: SubagentModelRegistry,
    pub subagent_model_choices: SubagentModelChoices,
    pub allow_subagents: bool,
    pub subagents_disabled: bool,
    pub terminals_folder: String,
    pub admin_command_denylist: Vec<String>,
    pub mcp_routes: HashMap<(String, String), McpRoute>,
    pub agent_session_id: Option<String>,
    pub goal: GoalHandle,
}

#[derive(Clone, Debug)]
pub struct McpRoute {
    pub name: String,
    pub provider_identifier: String,
    pub tool_name: String,
    pub description: String,
}

#[derive(Clone, Debug)]
pub enum SubagentModel {
    Model(ModelSpec),
    Disabled,
}

impl ExecContext {
    fn subagent_override(&self, kind: &SubagentKind) -> Option<&SubagentModel> {
        self.subagent_overrides
            .iter()
            .find_map(|(candidate, selection)| (candidate == kind).then_some(selection))
    }

    pub fn task_disabled(&self, call: &ToolCall) -> bool {
        if !call.name.eq_ignore_ascii_case("Task") {
            return false;
        }
        if self.subagents_disabled {
            return true;
        }
        let kind = task_subagent_kind(call);
        matches!(self.subagent_override(&kind), Some(SubagentModel::Disabled))
    }

    pub fn prepare_call(&self, call: &ToolCall) -> Result<ToolCall> {
        if !call.name.eq_ignore_ascii_case("Task") {
            return Ok(call.clone());
        }
        let arguments = call
            .arguments
            .as_object()
            .ok_or_else(|| Error::Protocol("Task arguments must be a JSON object".into()))?;
        let subagent_type = arguments
            .get("subagent_type")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("generalPurpose");
        if self.task_disabled(call) {
            return Ok(call.clone());
        }
        // Resuming an existing agent must keep that agent's prior model.
        // Cursor's Task contract omits `model` when `resume` is set; injecting
        // the parent or default model here would silently switch the child's
        // model. `resume: "self"` forks a new agent, so it still needs a model.
        if let Some(value) = arguments.get("subagent_type") {
            if !value.is_null() && !value.is_string() {
                return Err(Error::Protocol(
                    "Task subagent_type must be a string".into(),
                ));
            }
        }
        if let Some(value) = arguments.get("model") {
            if !value.is_null() && !value.is_string() {
                return Err(Error::Protocol("Task model must be a string".into()));
            }
        }
        if let Some(value) = arguments.get("resume") {
            if !value.is_null() && !value.is_string() {
                return Err(Error::Protocol("Task resume must be a string".into()));
            }
        }
        let explicit_model = arguments
            .get("model")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty() && !value.eq_ignore_ascii_case("inherit"));
        let resume = arguments
            .get("resume")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let mut prepared = call.clone();
        let prepared_arguments = prepared
            .arguments
            .as_object_mut()
            .expect("Task arguments were validated");
        match resume {
            Some(value) => {
                let normalized = if value.eq_ignore_ascii_case("self") {
                    "self".to_string()
                } else {
                    value.to_string()
                };
                prepared_arguments.insert("resume".into(), serde_json::Value::String(normalized));
            }
            None => {
                // Cursor can send an empty or whitespace `resume` for a new
                // task; forwarding it would make the codec emit
                // `resume_agent_id: Some("")` and the Task result would lose
                // its Subagent identity.
                prepared_arguments.remove("resume");
            }
        }
        // Resuming an existing agent must keep that agent's prior model.
        // Cursor omits `model` on resume; a literal `inherit` or whitespace is
        // just a model-less resume, not a model name to forward.
        if resume.is_some_and(|value| !value.eq_ignore_ascii_case("self")) {
            if let Some(value) = explicit_model {
                let resolved = self.subagent_model_choices.resolve(value).ok_or_else(|| {
                    Error::Protocol(self.subagent_model_choices.invalid_model_message(value))
                })?;
                prepared_arguments
                    .insert("model".into(), serde_json::Value::String(resolved.into()));
            } else {
                prepared_arguments.remove("model");
            }
            return Ok(prepared);
        }
        // An explicit Task model is a per-call choice by the user and overrides
        // the subagent_type default selected in Cursor's UI.
        if let Some(value) = explicit_model {
            let resolved = self.subagent_model_choices.resolve(value).ok_or_else(|| {
                Error::Protocol(self.subagent_model_choices.invalid_model_message(value))
            })?;
            prepared_arguments.insert("model".into(), serde_json::Value::String(resolved.into()));
            return Ok(prepared);
        }
        let selection = self.subagent_override(&task_subagent_kind(call)).cloned();
        let model = match &selection {
            Some(SubagentModel::Model(model)) => model.model_id.clone(),
            Some(SubagentModel::Disabled) => unreachable!("disabled Task returned above"),
            None => self.default_subagent_model.clone(),
        };
        if model.is_empty() {
            return Err(Error::Protocol(format!(
                "Task subagent type {subagent_type} has no model"
            )));
        }
        prepared_arguments.insert("model".into(), serde_json::Value::String(model));
        if let Some(SubagentModel::Model(selection)) = selection {
            // The client only receives the model string; keep the selected
            // context/effort/fast variant for the child run keyed by this Task
            // call id. Without this the child falls back to saved defaults.
            self.subagent_models.remember(&call.call_id, selection);
        }
        Ok(prepared)
    }
}

fn task_subagent_kind(call: &ToolCall) -> SubagentKind {
    let subagent_type = call
        .arguments
        .as_object()
        .and_then(|arguments| arguments.get("subagent_type"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("generalPurpose");
    SubagentKind::from_task_type(subagent_type)
}

pub(crate) struct PendingInteraction {
    pub call: ToolCall,
    pub started_at_ms: u64,
}

impl CursorToolRuntime {
    pub(crate) fn next_run(&self) -> Self {
        Self {
            next_id: self.next_id.clone(),
            execs: Arc::new(Mutex::new(HashMap::new())),
            interactions: Arc::new(Mutex::new(HashMap::new())),
            completed: Arc::new(Mutex::new(HashMap::new())),
            interrupted: self.interrupted.clone(),
            backgrounded: Arc::new(Mutex::new(HashSet::new())),
            pending_backgrounded: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    pub async fn reserve_exec(&self, call: &ToolCall, context: &ExecContext) -> Result<u32> {
        self.reserve_exec_stage(call, context, ExecStage::Direct, None)
            .await
    }

    pub(crate) async fn reserve_dynamic_mcp(
        &self,
        call: &ToolCall,
        context: &ExecContext,
        definition: &pb::McpToolDefinition,
    ) -> Result<u32> {
        self.reserve_exec_stage(
            call,
            context,
            ExecStage::DynamicMcp(definition.clone()),
            None,
        )
        .await
    }

    pub(crate) async fn reserve_edit_read(
        &self,
        call: &ToolCall,
        context: &ExecContext,
    ) -> Result<u32> {
        self.reserve_exec_stage(call, context, ExecStage::EditRead, None)
            .await
    }

    pub(crate) async fn reserve_edit_write(
        &self,
        call: &ToolCall,
        context: &ExecContext,
        write: EditWrite,
        started_at_ms: u64,
    ) -> Result<u32> {
        self.reserve_exec_stage(
            call,
            context,
            ExecStage::EditWrite(write),
            Some(started_at_ms),
        )
        .await
    }

    async fn reserve_exec_stage(
        &self,
        call: &ToolCall,
        context: &ExecContext,
        stage: ExecStage,
        started_at_ms: Option<u64>,
    ) -> Result<u32> {
        let id = self.next_id()?;
        let mut entries = self.execs.lock().await;
        entries.insert(
            id,
            PendingExec {
                call: call.clone(),
                context: context.clone(),
                started_at_ms: started_at_ms.unwrap_or_else(now_ms),
                stdout: String::new(),
                stderr: String::new(),
                stage,
            },
        );
        let mut backgrounded = self.backgrounded.lock().await;
        let mut pending = self.pending_backgrounded.lock().await;
        if pending.remove(&call.call_id) {
            backgrounded.insert(id);
        }
        drop(pending);
        drop(backgrounded);
        drop(entries);
        Ok(id)
    }

    pub async fn reserve_interaction(&self, call: &ToolCall) -> Result<u32> {
        let id = self.next_id()?;
        self.interactions.lock().await.insert(
            id,
            PendingInteraction {
                call: call.clone(),
                started_at_ms: now_ms(),
            },
        );
        Ok(id)
    }

    pub async fn exec_call(&self, id: u32) -> Option<ToolCall> {
        self.execs
            .lock()
            .await
            .get(&id)
            .map(|entry| entry.call.clone())
    }

    pub async fn append_stdout(&self, id: u32, data: &str) -> bool {
        let mut entries = self.execs.lock().await;
        let Some(entry) = entries.get_mut(&id) else {
            return false;
        };
        entry.stdout.push_str(data);
        true
    }

    pub async fn append_stderr(&self, id: u32, data: &str) -> bool {
        let mut entries = self.execs.lock().await;
        let Some(entry) = entries.get_mut(&id) else {
            return false;
        };
        entry.stderr.push_str(data);
        true
    }

    pub(crate) async fn take_exec(&self, id: u32) -> Option<PendingExec> {
        let pending = self.execs.lock().await.remove(&id);
        if let Some(pending) = &pending {
            // Only this exec's marker is cleared; another exec that reused the
            // same tool call id keeps its own marker.
            self.backgrounded.lock().await.remove(&id);
            self.completed
                .lock()
                .await
                .insert(id, pending.call.call_id.clone());
        }
        pending
    }

    pub(crate) async fn take_interaction(&self, id: u32) -> Option<PendingInteraction> {
        let pending = self.interactions.lock().await.remove(&id);
        if let Some(pending) = &pending {
            self.completed
                .lock()
                .await
                .insert(id, pending.call.call_id.clone());
        }
        pending
    }

    pub async fn completed_call(&self, id: u32) -> Option<String> {
        self.completed.lock().await.get(&id).cloned()
    }

    pub async fn is_interrupted(&self, id: u32) -> bool {
        self.interrupted.lock().await.contains(&id)
    }

    pub async fn clear_completed(&self) {
        self.completed.lock().await.clear();
    }

    pub async fn discard_exec(&self, id: u32) {
        self.execs.lock().await.remove(&id);
        self.backgrounded.lock().await.remove(&id);
    }

    pub async fn discard_interaction(&self, id: u32) {
        self.interactions.lock().await.remove(&id);
    }

    /// Marks a tool call as explicitly backgrounded by the client. Running
    /// execs are marked by exec ID (oldest unmarked first); an action that
    /// arrives before its exec is parked in `pending_backgrounded`.
    pub(crate) async fn mark_backgrounded(&self, call_id: &str) -> bool {
        if call_id.is_empty() {
            return false;
        }
        let entries = self.execs.lock().await;
        let mut exec_ids = entries
            .iter()
            .filter(|(_, entry)| entry.call.call_id == call_id)
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();
        exec_ids.sort_unstable();
        let had_running_exec = !exec_ids.is_empty();
        let mut backgrounded = self.backgrounded.lock().await;
        let mut pending = self.pending_backgrounded.lock().await;
        if had_running_exec {
            let Some(id) = exec_ids.into_iter().find(|id| !backgrounded.contains(id)) else {
                return false;
            };
            backgrounded.insert(id);
            pending.remove(call_id);
            true
        } else {
            pending.insert(call_id.into())
        }
    }

    #[cfg(test)]
    pub(crate) async fn is_backgrounded(&self, call_id: &str) -> bool {
        if call_id.is_empty() {
            return false;
        }
        let entries = self.execs.lock().await;
        let backgrounded = self.backgrounded.lock().await;
        let pending = self.pending_backgrounded.lock().await;
        pending.contains(call_id)
            || entries
                .iter()
                .any(|(id, entry)| entry.call.call_id == call_id && backgrounded.contains(id))
    }

    /// Drains the runtime for a cancelled foreground run without aborting
    /// tool calls that the client explicitly moved to the background.
    pub(crate) async fn drain_running_except_backgrounded(&self) -> Vec<u32> {
        let mut entries = self.execs.lock().await;
        let backgrounded = self.backgrounded.lock().await.clone();
        let mut abort_ids = Vec::new();
        for (id, _entry) in entries.drain() {
            if !backgrounded.contains(&id) {
                abort_ids.push(id);
            }
        }
        abort_ids.sort_unstable();
        self.interactions.lock().await.clear();
        self.completed.lock().await.clear();
        self.interrupted.lock().await.clear();
        self.backgrounded.lock().await.clear();
        self.pending_backgrounded.lock().await.clear();
        abort_ids
    }

    pub async fn drain_running(&self) -> Vec<u32> {
        let mut entries = self.execs.lock().await;
        let mut ids = entries.drain().map(|(id, _)| id).collect::<Vec<_>>();
        ids.sort_unstable();
        self.interactions.lock().await.clear();
        self.completed.lock().await.clear();
        self.interrupted.lock().await.clear();
        self.backgrounded.lock().await.clear();
        self.pending_backgrounded.lock().await.clear();
        ids
    }

    pub async fn interrupt_for_run_replacement(&self) -> Vec<u32> {
        let mut execs = self.execs.lock().await;
        let backgrounded = self.backgrounded.lock().await.clone();
        let mut abort_ids = execs
            .iter()
            .filter(|(id, _)| !backgrounded.contains(id))
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();
        let mut interrupted_ids = execs.keys().copied().collect::<Vec<_>>();
        execs.clear();
        drop(execs);

        let mut interactions = self.interactions.lock().await;
        interrupted_ids.extend(interactions.keys().copied());
        interactions.clear();
        drop(interactions);

        self.completed.lock().await.clear();
        self.interrupted.lock().await.extend(interrupted_ids);
        self.backgrounded.lock().await.clear();
        self.pending_backgrounded.lock().await.clear();
        abort_ids.sort_unstable();
        abort_ids
    }

    pub async fn interrupt_for_message(&self) -> Vec<u32> {
        let (abort_ids, interrupted_ids) = {
            let mut entries = self.execs.lock().await;
            let backgrounded = self.backgrounded.lock().await.clone();
            let mut abort_ids = Vec::new();
            let mut interrupted_ids = Vec::new();
            entries.retain(|id, entry| {
                interrupted_ids.push(*id);
                let keep_running =
                    entry.call.name.eq_ignore_ascii_case("Task") || backgrounded.contains(id);
                if !keep_running {
                    abort_ids.push(*id);
                }
                keep_running
            });
            (abort_ids, interrupted_ids)
        };
        let interaction_ids = {
            let mut interactions = self.interactions.lock().await;
            let ids = interactions.keys().copied().collect::<Vec<_>>();
            interactions.clear();
            ids
        };
        let mut interrupted = self.interrupted.lock().await;
        interrupted.extend(interrupted_ids);
        interrupted.extend(interaction_ids);
        let mut abort_ids = abort_ids;
        abort_ids.sort_unstable();
        abort_ids
    }

    pub async fn running_exec_ids(&self) -> Vec<u32> {
        let mut ids = self.execs.lock().await.keys().copied().collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    }

    pub async fn running_task_exec_id(&self, call_id: &str) -> Option<u32> {
        self.execs
            .lock()
            .await
            .iter()
            .filter_map(|(id, entry)| {
                (entry.call.call_id == call_id && entry.call.name.eq_ignore_ascii_case("Task"))
                    .then_some(*id)
            })
            .min()
    }

    fn next_id(&self) -> Result<u32> {
        self.next_id
            .fetch_add(1, Ordering::Relaxed)
            .checked_add(1)
            .ok_or_else(|| Error::Protocol("Cursor message id space exhausted".into()))
    }
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod subagent_model_tests {
    use std::collections::HashMap;

    use super::*;
    use crate::cursor::tools::subagent_models::SubagentModelChoice;
    use crate::model::{ModelLatency, SubagentKind};

    fn context(subagent_overrides: Vec<(SubagentKind, SubagentModel)>) -> ExecContext {
        ExecContext {
            conversation_id: "conversation".into(),
            root_conversation_id: "conversation".into(),
            default_subagent_model: "parent-model".into(),
            subagent_overrides,
            subagent_models: Default::default(),
            subagent_model_choices: Default::default(),
            allow_subagents: true,
            subagents_disabled: false,
            terminals_folder: String::new(),
            admin_command_denylist: Vec::new(),
            mcp_routes: HashMap::new(),
            agent_session_id: None,
            goal: Default::default(),
        }
    }

    fn task_call(subagent_type: &str) -> ToolCall {
        ToolCall {
            index: 0,
            call_id: "call-1".into(),
            model_call_id: "model-call".into(),
            name: "Task".into(),
            arguments_text: String::new(),
            arguments: serde_json::json!({
                "prompt": "do work",
                "description": "work",
                "subagent_type": subagent_type,
            }),
            argument_error: None,
        }
    }

    fn model(model_id: &str, context: u64, effort: &str, latency: ModelLatency) -> ModelSpec {
        let mut model = ModelSpec::new(model_id);
        model.context_window_tokens = Some(context);
        model.reasoning.effort = Some(effort.into());
        model.reasoning.enabled = true;
        model.latency = latency;
        model
    }

    #[test]
    fn task_call_remembers_the_matching_override_for_the_child() {
        let explore = model("explore-model", 1_000_000, "max", ModelLatency::Fast);
        let shell = model("shell-model", 200_000, "high", ModelLatency::Standard);
        let context = context(vec![
            (
                SubagentKind::Named("explore".into()),
                SubagentModel::Model(explore),
            ),
            (
                SubagentKind::Named("shell".into()),
                SubagentModel::Model(shell),
            ),
        ]);
        let call = task_call("shell");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["model"], "shell-model");
        let remembered = context
            .subagent_models
            .get("call-1")
            .expect("variant registered for the child");
        assert_eq!(remembered.context_window_tokens, Some(200_000));
        assert_eq!(remembered.reasoning.effort.as_deref(), Some("high"));
        assert_eq!(remembered.latency, ModelLatency::Standard);
    }

    #[test]
    fn an_override_for_another_type_does_not_leak_into_the_task() {
        let explore = model("explore-model", 1_000_000, "max", ModelLatency::Fast);
        let context = context(vec![(
            SubagentKind::Named("explore".into()),
            SubagentModel::Model(explore),
        )]);
        let call = task_call("shell");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["model"], "parent-model");
        assert!(
            context.subagent_models.get("call-1").is_none(),
            "unmatched task must not register another type's variant"
        );
    }

    #[test]
    fn disabled_override_only_blocks_its_own_type() {
        let context = context(vec![
            (
                SubagentKind::Named("explore".into()),
                SubagentModel::Disabled,
            ),
            (
                SubagentKind::Named("shell".into()),
                SubagentModel::Model(model(
                    "shell-model",
                    200_000,
                    "high",
                    ModelLatency::Standard,
                )),
            ),
        ]);

        assert!(!context.task_disabled(&task_call("shell")));
        assert!(context.task_disabled(&task_call("explore")));
    }

    #[test]
    fn general_purpose_uses_the_general_purpose_override() {
        let general = model("general-model", 128_000, "low", ModelLatency::Standard);
        let context = context(vec![(
            SubagentKind::GeneralPurpose,
            SubagentModel::Model(general),
        )]);
        let call = task_call("generalPurpose");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["model"], "general-model");
        assert_eq!(
            context
                .subagent_models
                .get("call-1")
                .expect("variant registered")
                .context_window_tokens,
            Some(128_000)
        );
    }

    #[test]
    fn resuming_an_existing_agent_does_not_inject_the_default_model() {
        let context = context(Vec::new());
        let mut call = task_call("explore");
        call.arguments["resume"] = serde_json::json!("agent-1");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert!(
            prepared.arguments.get("model").is_none(),
            "resume must keep the agent's prior model"
        );
        assert!(
            context.subagent_models.get("call-1").is_none(),
            "resume must not register a new model variant"
        );
    }

    #[test]
    fn resume_with_inherit_model_removes_the_model_argument() {
        let context = context_with_choices(Vec::new());
        let mut call = task_call("explore");
        call.arguments["resume"] = serde_json::json!("agent-1");
        call.arguments["model"] = serde_json::json!("inherit");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert!(
            prepared.arguments.get("model").is_none(),
            "`inherit` on resume must not be forwarded as a model id: {prepared:?}"
        );
        assert_eq!(prepared.arguments["resume"], "agent-1");
    }

    #[test]
    fn resume_with_whitespace_or_null_model_removes_the_model_argument() {
        let context = context_with_choices(Vec::new());

        for model in [serde_json::json!("   "), serde_json::Value::Null] {
            let mut call = task_call("explore");
            call.arguments["resume"] = serde_json::json!("agent-1");
            call.arguments["model"] = model.clone();

            let prepared = context.prepare_call(&call).expect("prepare Task");

            assert!(
                prepared.arguments.get("model").is_none(),
                "model {model:?} must be removed on resume: {prepared:?}"
            );
        }
    }

    #[test]
    fn resume_with_inherit_model_ignores_the_subagent_type_override() {
        let context = context(vec![(
            SubagentKind::Named("explore".into()),
            SubagentModel::Model(model(
                "override-model",
                200_000,
                "high",
                ModelLatency::Standard,
            )),
        )]);
        let mut call = task_call("explore");
        call.arguments["resume"] = serde_json::json!("agent-1");
        call.arguments["model"] = serde_json::json!("inherit");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert!(
            prepared.arguments.get("model").is_none(),
            "a model-less resume must not fall back to the subagent-type override"
        );
        assert!(
            context.subagent_models.get("call-1").is_none(),
            "a model-less resume must not register a variant"
        );
    }

    #[test]
    fn blank_resume_is_removed_and_a_model_is_injected() {
        let context = context(Vec::new());
        let mut call = task_call("explore");
        call.arguments["resume"] = serde_json::json!("   ");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert!(
            prepared.arguments.get("resume").is_none(),
            "an empty resume must not be forwarded: {prepared:?}"
        );
        assert_eq!(prepared.arguments["model"], "parent-model");
    }

    #[test]
    fn resume_trims_the_agent_id() {
        let context = context(Vec::new());
        let mut call = task_call("explore");
        call.arguments["resume"] = serde_json::json!("  agent-1  ");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["resume"], "agent-1");
        assert!(prepared.arguments.get("model").is_none());
    }

    #[test]
    fn new_task_with_a_blank_model_uses_the_default() {
        let context = context(Vec::new());
        let mut call = task_call("explore");
        call.arguments["model"] = serde_json::json!("   ");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["model"], "parent-model");
    }

    #[test]
    fn resuming_an_existing_agent_keeps_an_explicit_model() {
        let context = context_with_choices(Vec::new());
        let mut call = task_call("explore");
        call.arguments["resume"] = serde_json::json!("agent-1");
        call.arguments["model"] = serde_json::json!("Qwen");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["model"], "qwen-hash");
        assert!(
            context.subagent_models.get("call-1").is_none(),
            "an explicit resume model is not a parent-selected variant"
        );
    }

    #[test]
    fn self_resume_still_injects_the_default_model() {
        let context = context(Vec::new());
        let mut call = task_call("explore");
        call.arguments["resume"] = serde_json::json!("self");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(
            prepared.arguments["model"], "parent-model",
            "a self-fork is a new agent and still needs a model"
        );
    }

    fn choices() -> SubagentModelChoices {
        SubagentModelChoices::from_choices(vec![
            SubagentModelChoice {
                alias: "DeepSeek".into(),
                model_hash: "deepseek-hash".into(),
            },
            SubagentModelChoice {
                alias: "Qwen".into(),
                model_hash: "qwen-hash".into(),
            },
        ])
    }

    fn context_with_choices(subagent_overrides: Vec<(SubagentKind, SubagentModel)>) -> ExecContext {
        let mut context = context(subagent_overrides);
        context.subagent_model_choices = choices();
        context
    }

    #[test]
    fn explicit_task_model_overrides_the_subagent_type_default() {
        let context = context_with_choices(vec![(
            SubagentKind::Named("explore".into()),
            SubagentModel::Model(model(
                "deepseek-hash",
                200_000,
                "high",
                ModelLatency::Standard,
            )),
        )]);
        let mut call = task_call("explore");
        call.arguments["model"] = serde_json::json!("Qwen");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["model"], "qwen-hash");
        assert!(
            context.subagent_models.get("call-1").is_none(),
            "an explicit model is not a subagent-type variant"
        );
    }

    #[test]
    fn unknown_explicit_task_model_lists_configured_models() {
        let context = context_with_choices(Vec::new());
        let mut call = task_call("explore");
        call.arguments["model"] = serde_json::json!("Unknown");

        let error = context.prepare_call(&call).expect_err("invalid model");

        let message = error.to_string();
        assert!(message.contains("Qwen"), "{message}");
        assert!(message.contains("DeepSeek"), "{message}");
    }

    #[test]
    fn resume_resolves_an_explicit_model_alias() {
        let context = context_with_choices(Vec::new());
        let mut call = task_call("explore");
        call.arguments["resume"] = serde_json::json!("agent-1");
        call.arguments["model"] = serde_json::json!("Qwen");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["model"], "qwen-hash");
    }

    #[test]
    fn inherit_still_uses_the_subagent_type_default() {
        let context = context_with_choices(vec![(
            SubagentKind::Named("explore".into()),
            SubagentModel::Model(model(
                "deepseek-hash",
                200_000,
                "high",
                ModelLatency::Standard,
            )),
        )]);
        let mut call = task_call("explore");
        call.arguments["model"] = serde_json::json!("inherit");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["model"], "deepseek-hash");
    }

    #[test]
    fn rejects_non_string_task_model_and_resume() {
        let context = context_with_choices(Vec::new());
        let mut model_call = task_call("explore");
        model_call.arguments["model"] = serde_json::json!(123);
        let error = context
            .prepare_call(&model_call)
            .expect_err("non-string model");
        assert!(error.to_string().contains("must be a string"), "{error}");

        let mut resume_call = task_call("explore");
        resume_call.arguments["resume"] = serde_json::json!(true);
        let error = context
            .prepare_call(&resume_call)
            .expect_err("non-string resume");
        assert!(error.to_string().contains("must be a string"), "{error}");

        let mut type_call = task_call("explore");
        type_call.arguments["subagent_type"] = serde_json::json!(1);
        let error = context
            .prepare_call(&type_call)
            .expect_err("non-string subagent_type");
        assert!(error.to_string().contains("must be a string"), "{error}");
    }

    #[test]
    fn self_resume_is_case_insensitive_and_trimmed() {
        let context = context(Vec::new());
        let mut call = task_call("explore");
        call.arguments["resume"] = serde_json::json!(" SELF ");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["model"], "parent-model");
        assert_eq!(prepared.arguments["resume"], "self");
    }

    #[test]
    fn explicit_model_accepts_a_hash_and_ignores_case_and_whitespace() {
        let context = context_with_choices(Vec::new());
        let mut call = task_call("explore");
        call.arguments["model"] = serde_json::json!(" QWEN-HASH ");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["model"], "qwen-hash");
    }

    #[test]
    fn explicit_model_without_configured_choices_is_rejected() {
        let context = context(Vec::new());
        let mut call = task_call("explore");
        call.arguments["model"] = serde_json::json!("Qwen");

        let error = context.prepare_call(&call).expect_err("no choices");

        assert!(
            error
                .to_string()
                .contains("No configured subagent models are available"),
            "{error}"
        );
    }

    #[test]
    fn resume_keeps_interrupt_and_resolves_the_model() {
        let context = context_with_choices(Vec::new());
        let mut call = task_call("explore");
        call.arguments["resume"] = serde_json::json!("agent-1");
        call.arguments["model"] = serde_json::json!("Qwen");
        call.arguments["interrupt"] = serde_json::json!(true);

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["model"], "qwen-hash");
        assert_eq!(prepared.arguments["interrupt"].as_bool(), Some(true));
    }

    #[test]
    fn resume_with_an_unknown_model_lists_configured_models() {
        let context = context_with_choices(Vec::new());
        let mut call = task_call("explore");
        call.arguments["resume"] = serde_json::json!("agent-1");
        call.arguments["model"] = serde_json::json!("Unknown");

        let error = context
            .prepare_call(&call)
            .expect_err("unknown resume model");

        let message = error.to_string();
        assert!(message.contains("Qwen"), "{message}");
        assert!(message.contains("DeepSeek"), "{message}");
    }

    #[test]
    fn self_resume_resolves_an_explicit_model() {
        let context = context_with_choices(Vec::new());
        let mut call = task_call("explore");
        call.arguments["resume"] = serde_json::json!("self");
        call.arguments["model"] = serde_json::json!("Qwen");

        let prepared = context.prepare_call(&call).expect("prepare Task");

        assert_eq!(prepared.arguments["model"], "qwen-hash");
        assert_eq!(prepared.arguments["resume"], "self");
    }
}

#[cfg(test)]
mod background_tests {
    use std::collections::HashMap;

    use super::*;

    fn shell_call(call_id: &str) -> ToolCall {
        ToolCall {
            index: 0,
            call_id: call_id.into(),
            model_call_id: "model-call".into(),
            name: "Shell".into(),
            arguments_text: String::new(),
            arguments: serde_json::json!({
                "command": "sleep 10",
                "working_directory": "/tmp"
            }),
            argument_error: None,
        }
    }

    fn task_call(call_id: &str) -> ToolCall {
        ToolCall {
            index: 0,
            call_id: call_id.into(),
            model_call_id: "model-call".into(),
            name: "Task".into(),
            arguments_text: String::new(),
            arguments: serde_json::json!({
                "description": "work",
                "prompt": "do work",
                "subagent_type": "generalPurpose"
            }),
            argument_error: None,
        }
    }

    fn context() -> ExecContext {
        ExecContext {
            conversation_id: "conversation".into(),
            root_conversation_id: "conversation".into(),
            default_subagent_model: "parent-model".into(),
            subagent_overrides: Vec::new(),
            subagent_models: Default::default(),
            subagent_model_choices: Default::default(),
            allow_subagents: true,
            subagents_disabled: false,
            terminals_folder: String::new(),
            admin_command_denylist: Vec::new(),
            mcp_routes: HashMap::new(),
            agent_session_id: None,
            goal: Default::default(),
        }
    }

    #[tokio::test]
    async fn standard_backgrounded_shell_survives_a_message_interrupt() {
        let runtime = CursorToolRuntime::default();
        let shell = shell_call("shell-1");
        let id = runtime.reserve_exec(&shell, &context()).await.unwrap();

        assert!(runtime.mark_backgrounded("shell-1").await);
        let aborted = runtime.interrupt_for_message().await;

        assert!(aborted.is_empty(), "backgrounded shell must not be aborted");
        assert_eq!(runtime.exec_call(id).await.unwrap().call_id, "shell-1");
        assert!(runtime.is_interrupted(id).await);
        assert!(runtime.is_backgrounded("shell-1").await);
    }

    #[tokio::test]
    async fn standard_foreground_shell_is_aborted_on_a_message_interrupt() {
        let runtime = CursorToolRuntime::default();
        let shell = shell_call("shell-1");
        let id = runtime.reserve_exec(&shell, &context()).await.unwrap();

        let aborted = runtime.interrupt_for_message().await;

        assert_eq!(aborted, vec![id]);
        assert!(runtime.exec_call(id).await.is_none());
        assert!(runtime.is_interrupted(id).await);
    }

    #[tokio::test]
    async fn standard_backgrounded_shell_is_not_aborted_during_cancel_drain() {
        let runtime = CursorToolRuntime::default();
        let backgrounded = shell_call("shell-backgrounded");
        let foreground = shell_call("shell-foreground");
        let backgrounded_id = runtime
            .reserve_exec(&backgrounded, &context())
            .await
            .unwrap();
        let foreground_id = runtime.reserve_exec(&foreground, &context()).await.unwrap();

        assert!(runtime.mark_backgrounded("shell-backgrounded").await);
        let aborted = runtime.drain_running_except_backgrounded().await;

        assert_eq!(aborted, vec![foreground_id]);
        assert_ne!(backgrounded_id, foreground_id);
        assert!(runtime.exec_call(backgrounded_id).await.is_none());
        assert!(runtime.exec_call(foreground_id).await.is_none());
        assert!(!runtime.is_backgrounded("shell-backgrounded").await);
    }

    #[tokio::test]
    async fn standard_backgrounded_task_and_shell_survive_a_run_replacement() {
        let runtime = CursorToolRuntime::default();
        let shell = shell_call("shell-backgrounded");
        let task = task_call("task-backgrounded");
        let foreground = shell_call("shell-foreground");
        let shell_id = runtime.reserve_exec(&shell, &context()).await.unwrap();
        let task_id = runtime.reserve_exec(&task, &context()).await.unwrap();
        let foreground_id = runtime.reserve_exec(&foreground, &context()).await.unwrap();

        assert!(runtime.mark_backgrounded("shell-backgrounded").await);
        assert!(runtime.mark_backgrounded("task-backgrounded").await);
        let aborted = runtime.interrupt_for_run_replacement().await;

        assert_eq!(aborted, vec![foreground_id]);
        assert!(runtime.exec_call(shell_id).await.is_none());
        assert!(runtime.exec_call(task_id).await.is_none());
        assert!(runtime.is_interrupted(shell_id).await);
        assert!(runtime.is_interrupted(task_id).await);
    }

    #[tokio::test]
    async fn non_standard_background_marker_can_arrive_before_the_exec() {
        let runtime = CursorToolRuntime::default();
        assert!(runtime.mark_backgrounded("late-shell").await);

        let shell = shell_call("late-shell");
        let id = runtime.reserve_exec(&shell, &context()).await.unwrap();
        let aborted = runtime.interrupt_for_message().await;

        assert!(aborted.is_empty());
        assert!(runtime.exec_call(id).await.is_some());
    }

    #[tokio::test]
    async fn non_standard_background_markers_are_idempotent_and_ignore_empty_ids() {
        let runtime = CursorToolRuntime::default();

        assert!(!runtime.mark_backgrounded("").await);
        assert!(runtime.mark_backgrounded("unknown-call").await);
        assert!(!runtime.mark_backgrounded("unknown-call").await);
        assert!(runtime.is_backgrounded("unknown-call").await);
        assert!(!runtime.is_backgrounded("").await);

        let shell = shell_call("shell-1");
        let id = runtime.reserve_exec(&shell, &context()).await.unwrap();
        let aborted = runtime.drain_running_except_backgrounded().await;

        assert_eq!(aborted, vec![id]);
        assert!(!runtime.is_backgrounded("unknown-call").await);
    }

    #[tokio::test]
    async fn background_marker_is_cleared_when_the_exec_completes() {
        let runtime = CursorToolRuntime::default();
        let shell = shell_call("shell-1");
        let id = runtime.reserve_exec(&shell, &context()).await.unwrap();
        assert!(runtime.mark_backgrounded("shell-1").await);

        assert!(runtime.take_exec(id).await.is_some());
        assert!(
            !runtime.is_backgrounded("shell-1").await,
            "a completed exec must not leave a reusable background marker"
        );

        // A later round can reuse the provider's call id; it must be treated as
        // a normal foreground tool, not spared by the previous marker.
        let next = shell_call("shell-1");
        let next_id = runtime.reserve_exec(&next, &context()).await.unwrap();
        let aborted = runtime.interrupt_for_message().await;

        assert_eq!(aborted, vec![next_id]);
        assert!(runtime.exec_call(next_id).await.is_none());
    }

    #[tokio::test]
    async fn background_marker_is_cleared_when_the_exec_is_discarded() {
        let runtime = CursorToolRuntime::default();
        let shell = shell_call("shell-1");
        let id = runtime.reserve_exec(&shell, &context()).await.unwrap();
        assert!(runtime.mark_backgrounded("shell-1").await);

        runtime.discard_exec(id).await;
        assert!(
            !runtime.is_backgrounded("shell-1").await,
            "a discarded exec must not leave a reusable background marker"
        );

        let next = shell_call("shell-1");
        let next_id = runtime.reserve_exec(&next, &context()).await.unwrap();
        let aborted = runtime.interrupt_for_message().await;

        assert_eq!(aborted, vec![next_id]);
    }

    #[tokio::test]
    async fn background_marker_survives_interrupt_until_the_exec_is_consumed() {
        let runtime = CursorToolRuntime::default();
        let shell = shell_call("shell-1");
        let id = runtime.reserve_exec(&shell, &context()).await.unwrap();
        assert!(runtime.mark_backgrounded("shell-1").await);

        assert!(runtime.interrupt_for_message().await.is_empty());
        assert!(runtime.is_backgrounded("shell-1").await);

        assert!(runtime.take_exec(id).await.is_some());
        assert!(!runtime.is_backgrounded("shell-1").await);
    }

    #[tokio::test]
    async fn duplicate_call_ids_are_marked_by_exec_id() {
        let runtime = CursorToolRuntime::default();
        let first = shell_call("shell-1");
        let second = shell_call("shell-1");
        let first_id = runtime.reserve_exec(&first, &context()).await.unwrap();
        let second_id = runtime.reserve_exec(&second, &context()).await.unwrap();

        assert!(runtime.mark_backgrounded("shell-1").await);
        let aborted = runtime.interrupt_for_message().await;

        assert_eq!(
            aborted,
            vec![second_id],
            "only the marked exec should survive a duplicate call id"
        );
        assert!(runtime.exec_call(first_id).await.is_some());
        assert!(runtime.exec_call(second_id).await.is_none());
    }

    #[tokio::test]
    async fn completing_the_foreground_duplicate_keeps_the_background_marker() {
        let runtime = CursorToolRuntime::default();
        let first = shell_call("shell-1");
        let second = shell_call("shell-1");
        let backgrounded_id = runtime.reserve_exec(&first, &context()).await.unwrap();
        let foreground_id = runtime.reserve_exec(&second, &context()).await.unwrap();
        assert!(runtime.mark_backgrounded("shell-1").await);

        assert!(runtime.take_exec(foreground_id).await.is_some());
        assert!(
            runtime.is_backgrounded("shell-1").await,
            "the foreground duplicate must not clear the background exec's marker"
        );
        assert!(runtime.interrupt_for_message().await.is_empty());
        assert!(runtime.exec_call(backgrounded_id).await.is_some());
    }

    #[tokio::test]
    async fn completing_the_backgrounded_duplicate_clears_only_its_marker() {
        let runtime = CursorToolRuntime::default();
        let first = shell_call("shell-1");
        let second = shell_call("shell-1");
        let backgrounded_id = runtime.reserve_exec(&first, &context()).await.unwrap();
        let foreground_id = runtime.reserve_exec(&second, &context()).await.unwrap();
        assert!(runtime.mark_backgrounded("shell-1").await);

        assert!(runtime.take_exec(backgrounded_id).await.is_some());
        assert!(!runtime.is_backgrounded("shell-1").await);
        assert_eq!(runtime.interrupt_for_message().await, vec![foreground_id]);
    }

    #[tokio::test]
    async fn pending_marker_marks_only_the_first_duplicate_exec() {
        let runtime = CursorToolRuntime::default();
        assert!(runtime.mark_backgrounded("shell-1").await);

        let first = shell_call("shell-1");
        let second = shell_call("shell-1");
        let first_id = runtime.reserve_exec(&first, &context()).await.unwrap();
        let second_id = runtime.reserve_exec(&second, &context()).await.unwrap();

        assert_eq!(
            runtime.interrupt_for_message().await,
            vec![second_id],
            "an early marker applies to the first reserved exec only"
        );
        assert!(runtime.exec_call(first_id).await.is_some());
    }
}
