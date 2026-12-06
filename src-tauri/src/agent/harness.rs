use std::collections::HashSet;
use std::future::Future;
use std::time::Duration;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::SqlitePool;

use crate::agent::tools;

const DEFAULT_BASE_URL: &str = "https://api.openai.com/v1";
const DEFAULT_MODEL: &str = "gpt-4o-mini";
const DEFAULT_MAX_STEPS: usize = 8;
const MAX_OBSERVATION_CHARS: usize = 4_000;
const REQUEST_TIMEOUT_SECS: u64 = 60;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HarnessConfig {
    pub api_key: String,
    pub base_url: String,
    pub model: String,
    pub max_steps: usize,
}

impl HarnessConfig {
    /// Load configuration from `OPENAI_API_KEY`, `OPENAI_BASE_URL`, `AGENT_MODEL`,
    /// and optional `AGENT_MAX_STEPS` environment variables.
    pub fn from_env() -> Result<Self, String> {
        let api_key = std::env::var("OPENAI_API_KEY")
            .unwrap_or_default()
            .trim()
            .to_string();
        if api_key.is_empty() {
            return Err("Error: OPENAI_API_KEY environment variable is not set.".to_string());
        }

        let base_url = std::env::var("OPENAI_BASE_URL")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_BASE_URL.to_string());

        let model = std::env::var("AGENT_MODEL")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_MODEL.to_string());

        let max_steps = std::env::var("AGENT_MAX_STEPS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_MAX_STEPS);

        Ok(Self {
            api_key,
            base_url,
            model,
            max_steps,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessResult {
    pub run_id: String,
    pub status: String,
    pub output: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct AgentRunRecord {
    pub run_id: String,
    pub task_prompt: String,
    pub time_range: String,
    pub source_filter: String,
    pub status: String,
    pub final_output: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct AgentStepRecord {
    pub step_id: i64,
    pub run_id: String,
    pub step_index: i64,
    pub display_label: String,
    pub tool_name: Option<String>,
    pub tool_args: Option<String>,
    pub observation: Option<String>,
    pub is_error: bool,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentRunTrace {
    pub run: AgentRunRecord,
    pub steps: Vec<AgentStepRecord>,
}

/// Fetch a single agent run and its ordered execution steps from SQLite.
pub async fn get_agent_run_trace(
    pool: &SqlitePool,
    run_id: &str,
) -> Result<Option<AgentRunTrace>, sqlx::Error> {
    let run = sqlx::query_as::<_, AgentRunRecord>(
        r#"
        SELECT run_id, task_prompt, time_range, source_filter, status, final_output, created_at
        FROM agent_runs
        WHERE run_id = ?1
        "#,
    )
    .bind(run_id)
    .fetch_optional(pool)
    .await?;

    let Some(run) = run else {
        return Ok(None);
    };

    let steps = sqlx::query_as::<_, AgentStepRecord>(
        r#"
        SELECT step_id, run_id, step_index, display_label, tool_name, tool_args, observation, is_error, created_at
        FROM agent_steps
        WHERE run_id = ?1
        ORDER BY step_index ASC, step_id ASC
        "#,
    )
    .bind(run_id)
    .fetch_all(pool)
    .await?;

    Ok(Some(AgentRunTrace { run, steps }))
}

#[derive(Debug, Clone)]
pub(crate) struct AssistantToolCall {
    pub id: String,
    pub name: String,
    pub raw_arguments: String,
}

#[derive(Debug, Clone)]
pub(crate) struct AssistantResponse {
    pub content: String,
    pub tool_calls: Vec<AssistantToolCall>,
    pub raw_message: Value,
}

/// Execute the bounded read-only agent harness against TaskFlow's SQLite memory
/// using an OpenAI-compatible `/chat/completions` endpoint.
pub async fn execute_harness(
    pool: &SqlitePool,
    config: &HarnessConfig,
    task: &str,
    time_range: &str,
    source_filter: &str,
) -> HarnessResult {
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
        .build()
    {
        Ok(c) => c,
        Err(err) => {
            let run_id = uuid::Uuid::new_v4().to_string();
            let msg = format!("Error: failed to construct HTTP client: {err}");
            return HarnessResult {
                run_id,
                status: "failed".to_string(),
                output: msg,
            };
        }
    };

    execute_harness_with_completion(pool, config, task, time_range, source_filter, |messages, tools| {
        let client = client.clone();
        let config = config.clone();
        async move { call_openai_chat_completions(&client, &config, &messages, &tools).await }
    })
    .await
}

pub(crate) async fn execute_harness_with_completion<F, Fut>(
    pool: &SqlitePool,
    config: &HarnessConfig,
    task: &str,
    time_range: &str,
    source_filter: &str,
    mut complete: F,
) -> HarnessResult
where
    F: FnMut(Vec<Value>, Vec<Value>) -> Fut,
    Fut: Future<Output = Result<AssistantResponse, String>>,
{
    let run_id = uuid::Uuid::new_v4().to_string();
    let created_at = Utc::now().to_rfc3339();
    let effective_time_range = if time_range.trim().is_empty() {
        "all"
    } else {
        time_range.trim()
    };
    let effective_source_filter = if source_filter.trim().is_empty() {
        "all"
    } else {
        source_filter.trim()
    };

    if let Err(err) = sqlx::query(
        r#"
        INSERT INTO agent_runs (run_id, task_prompt, time_range, source_filter, status, created_at)
        VALUES (?1, ?2, ?3, ?4, 'running', ?5)
        "#,
    )
    .bind(&run_id)
    .bind(task)
    .bind(effective_time_range)
    .bind(effective_source_filter)
    .bind(&created_at)
    .execute(pool)
    .await
    {
        return HarnessResult {
            run_id,
            status: "failed".to_string(),
            output: format!("Error: failed to record agent run start: {err}"),
        };
    }

    let system_prompt = concat!(
        "You are TaskFlow's read-only memory research assistant.\n",
        "Always use tools to gather grounded evidence before answering.\n",
        "Cite exact `[ID: <node_id>]` tags from tool outputs for every factual claim.\n",
        "Never invent IDs, files, or memories not returned by tools."
    );

    let mut messages: Vec<Value> = vec![
        json!({ "role": "system", "content": system_prompt }),
        json!({ "role": "user", "content": task }),
    ];
    let tool_schemas = tools::tool_schemas();

    let mut seen_ids: HashSet<String> = HashSet::new();
    let mut grounding_retried = false;
    let mut last_tool_signature: Option<String> = None;

    for step_index in 1..=config.max_steps {
        let response = match complete(messages.clone(), tool_schemas.clone()).await {
            Ok(resp) => resp,
            Err(err) => {
                let safe_error = format!("Agent run failed: {err}");
                let _ = update_run_status(pool, &run_id, "failed", Some(&safe_error)).await;
                return HarnessResult {
                    run_id,
                    status: "failed".to_string(),
                    output: safe_error,
                };
            }
        };

        messages.push(response.raw_message.clone());

        if response.tool_calls.is_empty() {
            let cited_ids = extract_bracket_ids(&response.content);
            let unknown_ids: Vec<String> = cited_ids
                .into_iter()
                .filter(|id| !seen_ids.contains(id))
                .collect();

            if !unknown_ids.is_empty() {
                if !grounding_retried {
                    grounding_retried = true;
                    messages.push(json!({
                        "role": "user",
                        "content": format!(
                            "Verification failed: You cited unknown IDs [{}]. Remove unverified claims or query tools again.",
                            unknown_ids.join(", ")
                        )
                    }));
                    continue;
                }

                // Never mark a run `completed` when the model still cites unverified IDs after retry.
                let unverified_msg = format!(
                    "Verification failed after retry: response still cited unverified IDs [{}].",
                    unknown_ids.join(", ")
                );
                let _ = update_run_status(pool, &run_id, "unverified", Some(&unverified_msg)).await;
                return HarnessResult {
                    run_id,
                    status: "unverified".to_string(),
                    output: unverified_msg,
                };
            }

            let _ = update_run_status(pool, &run_id, "completed", Some(&response.content)).await;
            return HarnessResult {
                run_id,
                status: "completed".to_string(),
                output: response.content,
            };
        }

        for call in &response.tool_calls {
            let signature = format!("{}:{}", call.name, call.raw_arguments);
            let (observation, is_error, args_for_label, effective_args_json) =
                if last_tool_signature.as_deref() == Some(signature.as_str()) {
                    let parsed = serde_json::from_str::<Value>(&call.raw_arguments)
                        .unwrap_or_else(|_| json!({}));
                    (
                        "Error: Duplicate tool call detected. Try a different query or synthesize your final answer."
                            .to_string(),
                        true,
                        parsed,
                        call.raw_arguments.clone(),
                    )
                } else {
                    last_tool_signature = Some(signature);
                    match serde_json::from_str::<Value>(&call.raw_arguments) {
                        Ok(mut parsed_args) => {
                            inject_scope_filters(
                                &call.name,
                                &mut parsed_args,
                                effective_time_range,
                                effective_source_filter,
                            );
                            let effective_json = serde_json::to_string(&parsed_args)
                                .unwrap_or_else(|_| call.raw_arguments.clone());
                            let raw_obs = tools::dispatch_tool(pool, &call.name, &parsed_args).await;
                            let obs = truncate_with_marker(&raw_obs, MAX_OBSERVATION_CHARS);
                            let err_flag = obs.starts_with("Error: ");
                            // Only trust `[ID: ...]` tags emitted by structured database tools,
                            // never arbitrary text from `read_workspace_file` (prevents prompt injection).
                            if matches!(
                                call.name.as_str(),
                                "search_memories" | "get_connected_nodes" | "get_recent_timeline"
                            ) {
                                for id in extract_bracket_ids(&obs) {
                                    seen_ids.insert(id);
                                }
                            }
                            (obs, err_flag, parsed_args, effective_json)
                        }
                        Err(err) => (
                            format!("Error: invalid JSON tool arguments: {err}"),
                            true,
                            json!({}),
                            call.raw_arguments.clone(),
                        ),
                    }
                };

            let display_label = tools::get_display_label(&call.name, &args_for_label);
            let step_ts = Utc::now().to_rfc3339();
            let _ = sqlx::query(
                r#"
                INSERT INTO agent_steps
                    (run_id, step_index, display_label, tool_name, tool_args, observation, is_error, created_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                "#,
            )
            .bind(&run_id)
            .bind(step_index as i64)
            .bind(&display_label)
            .bind(&call.name)
            .bind(&effective_args_json)
            .bind(&observation)
            .bind(if is_error { 1_i64 } else { 0_i64 })
            .bind(&step_ts)
            .execute(pool)
            .await;

            messages.push(json!({
                "role": "tool",
                "tool_call_id": call.id,
                "content": observation
            }));
        }
    }

    let halt_message = format!(
        "Agent halted after reaching max_steps ({}) without producing a final answer.",
        config.max_steps
    );
    let _ = update_run_status(pool, &run_id, "halted", Some(&halt_message)).await;
    HarnessResult {
        run_id,
        status: "halted".to_string(),
        output: halt_message,
    }
}

async fn update_run_status(
    pool: &SqlitePool,
    run_id: &str,
    status: &str,
    final_output: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        UPDATE agent_runs
        SET status = ?1, final_output = ?2
        WHERE run_id = ?3
        "#,
    )
    .bind(status)
    .bind(final_output)
    .bind(run_id)
    .execute(pool)
    .await?;
    Ok(())
}

fn inject_scope_filters(
    tool_name: &str,
    args: &mut Value,
    time_range: &str,
    source_filter: &str,
) {
    if !matches!(
        tool_name,
        "search_memories" | "get_connected_nodes" | "get_recent_timeline"
    ) {
        return;
    }
    if let Some(obj) = args.as_object_mut() {
        // Only override when the caller's scope is restrictive (`!= "all"`),
        // so a narrower LLM filter (e.g. `time_range: "24h"`) is never widened.
        if !time_range.eq_ignore_ascii_case("all") {
            obj.insert("time_range".to_string(), json!(time_range));
        }
        if !source_filter.eq_ignore_ascii_case("all") {
            obj.insert("source_filter".to_string(), json!(source_filter));
        }
    }
}

async fn call_openai_chat_completions(
    client: &reqwest::Client,
    config: &HarnessConfig,
    messages: &[Value],
    tools: &[Value],
) -> Result<AssistantResponse, String> {
    if config.api_key.trim().is_empty() {
        return Err("missing API key".to_string());
    }

    let url = format!("{}/chat/completions", config.base_url.trim_end_matches('/'));
    let body = json!({
        "model": config.model,
        "messages": messages,
        "tools": tools,
        "temperature": 0.2
    });

    let resp = client
        .post(&url)
        .header("Authorization", format!("Bearer {}", config.api_key))
        .header("Content-Type", "application/json")
        .json(&body)
        .send()
        .await
        .map_err(|err| format!("HTTP request failed: {err}"))?;

    if !resp.status().is_success() {
        let status = resp.status();
        let err_text = resp.text().await.unwrap_or_default();
        return Err(format!(
            "API returned status {status}: {}",
            truncate_with_marker(&err_text, 300)
        ));
    }

    let payload: Value = resp
        .json()
        .await
        .map_err(|err| format!("failed to parse API JSON response: {err}"))?;

    let message = payload
        .get("choices")
        .and_then(|c| c.get(0))
        .and_then(|first| first.get("message"))
        .cloned()
        .ok_or_else(|| "API response missing choices[0].message".to_string())?;

    let content = message
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();

    let mut tool_calls = Vec::new();
    if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
        for call in calls {
            let id = call
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let func = call.get("function");
            let name = func
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let raw_arguments = func
                .and_then(|f| f.get("arguments"))
                .and_then(Value::as_str)
                .unwrap_or("{}")
                .to_string();
            if !name.is_empty() {
                tool_calls.push(AssistantToolCall {
                    id,
                    name,
                    raw_arguments,
                });
            }
        }
    }

    Ok(AssistantResponse {
        content,
        tool_calls,
        raw_message: message,
    })
}

/// Extract all `[ID: <value>]` tags from tool observations or assistant text.
pub(crate) fn extract_bracket_ids(text: &str) -> Vec<String> {
    let mut ids = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find("[ID:") {
        let after_prefix = &rest[start + 4..];
        if let Some(end) = after_prefix.find(']') {
            let candidate = after_prefix[..end].trim();
            if !candidate.is_empty() && !candidate.contains('\n') {
                ids.push(candidate.to_string());
            }
            rest = &after_prefix[end + 1..];
        } else {
            break;
        }
    }
    ids
}

fn truncate_with_marker(text: &str, max_chars: usize) -> String {
    match text.char_indices().nth(max_chars) {
        Some((idx, _)) => format!("{}...[truncated]", &text[..idx]),
        None => text.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::schema::run_migrations;
    use sqlx::Executor;
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    async fn setup_db() -> SqlitePool {
        let db = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("in-memory sqlite");
        run_migrations(&db).await.expect("migrations");
        db
    }

    fn test_config(max_steps: usize) -> HarnessConfig {
        HarnessConfig {
            api_key: "test-key".to_string(),
            base_url: "https://example.invalid/v1".to_string(),
            model: "test-model".to_string(),
            max_steps,
        }
    }

    #[test]
    fn extract_bracket_ids_parses_multiple_tags() {
        let text = "Found [ID: r-1] and [ID: Apps/code], ignoring [ID:   ] empty.";
        assert_eq!(extract_bracket_ids(text), vec!["r-1", "Apps/code"]);
    }

    #[tokio::test]
    async fn grounding_check_retries_once_when_unknown_id_is_cited() {
        let db = setup_db().await;
        let ts = Utc::now().to_rfc3339();
        db.execute(
            "INSERT INTO tasks (id, title, source, status, created_at) VALUES \
             ('t1', 'Daily', 'memory', 'active', '2026-12-01T00:00:00+00:00')",
        )
        .await
        .expect("seed task");
        sqlx::query(
            "INSERT INTO rollups (id, task_id, window_start, window_end, title, summary_md) VALUES \
             ('r-real', 't1', ?1, ?1, 'Rust Work', 'Built agent harness')",
        )
        .bind(&ts)
        .execute(&db)
        .await
        .expect("seed rollup");

        let script = Arc::new(Mutex::new(VecDeque::from(vec![
            Ok(AssistantResponse {
                content: String::new(),
                tool_calls: vec![AssistantToolCall {
                    id: "call_1".into(),
                    name: "search_memories".into(),
                    raw_arguments: r#"{"query":"Rust"}"#.into(),
                }],
                raw_message: json!({
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "search_memories", "arguments": r#"{"query":"Rust"}"#}
                    }]
                }),
            }),
            Ok(AssistantResponse {
                content: "Claiming [ID: r-fake] happened.".into(),
                tool_calls: vec![],
                raw_message: json!({"role": "assistant", "content": "Claiming [ID: r-fake] happened."}),
            }),
            Ok(AssistantResponse {
                content: "Grounded answer: [ID: r-real] built the harness.".into(),
                tool_calls: vec![],
                raw_message: json!({"role": "assistant", "content": "Grounded answer: [ID: r-real] built the harness."}),
            }),
        ])));

        let seen_messages = Arc::new(Mutex::new(Vec::<Vec<Value>>::new()));
        let result = execute_harness_with_completion(
            &db,
            &test_config(6),
            "What did I build?",
            "all",
            "all",
            |msgs, _tools| {
                seen_messages.lock().unwrap().push(msgs);
                let next = script.lock().unwrap().pop_front().expect("scripted turn");
                async move { next }
            },
        )
        .await;

        assert_eq!(result.status, "completed");
        assert!(result.output.contains("[ID: r-real]"));

        let turns = seen_messages.lock().unwrap();
        assert_eq!(turns.len(), 3);
        let retry_prompt = turns[2].last().unwrap()["content"].as_str().unwrap();
        assert!(retry_prompt.contains("Verification failed"));
        assert!(retry_prompt.contains("r-fake"));
    }

    #[tokio::test]
    async fn duplicate_tool_call_logs_is_error_to_agent_steps() {
        let db = setup_db().await;
        let script = Arc::new(Mutex::new(VecDeque::from(vec![
            Ok(AssistantResponse {
                content: String::new(),
                tool_calls: vec![AssistantToolCall {
                    id: "call_1".into(),
                    name: "get_recent_timeline".into(),
                    raw_arguments: r#"{"limit":5}"#.into(),
                }],
                raw_message: json!({"role": "assistant", "tool_calls": []}),
            }),
            Ok(AssistantResponse {
                content: String::new(),
                tool_calls: vec![AssistantToolCall {
                    id: "call_2".into(),
                    name: "get_recent_timeline".into(),
                    raw_arguments: r#"{"limit":5}"#.into(),
                }],
                raw_message: json!({"role": "assistant", "tool_calls": []}),
            }),
            Ok(AssistantResponse {
                content: "No recent entries found.".into(),
                tool_calls: vec![],
                raw_message: json!({"role": "assistant", "content": "No recent entries found."}),
            }),
        ])));

        let result = execute_harness_with_completion(
            &db,
            &test_config(5),
            "Show timeline",
            "7d",
            "all",
            |_msgs, _tools| {
                let next = script.lock().unwrap().pop_front().expect("scripted turn");
                async move { next }
            },
        )
        .await;

        assert_eq!(result.status, "completed");

        let steps: Vec<(i64, String, i64)> = sqlx::query_as(
            "SELECT step_index, observation, is_error FROM agent_steps WHERE run_id = ?1 ORDER BY step_id ASC",
        )
        .bind(&result.run_id)
        .fetch_all(&db)
        .await
        .expect("fetch steps");

        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0].2, 0);
        assert_eq!(steps[1].2, 1);
        assert!(steps[1].1.contains("Duplicate tool call detected"));
    }

    #[tokio::test]
    async fn max_steps_exhaustion_persists_halted_status() {
        let db = setup_db().await;
        let counter = Arc::new(Mutex::new(0usize));

        let result = execute_harness_with_completion(
            &db,
            &test_config(2),
            "Keep searching",
            "all",
            "all",
            |_msgs, _tools| {
                let mut c = counter.lock().unwrap();
                *c += 1;
                let n = *c;
                async move {
                    Ok(AssistantResponse {
                        content: String::new(),
                        tool_calls: vec![AssistantToolCall {
                            id: format!("call_{n}"),
                            name: "search_memories".into(),
                            raw_arguments: format!(r#"{{"query":"q{n}"}}"#),
                        }],
                        raw_message: json!({"role": "assistant", "tool_calls": []}),
                    })
                }
            },
        )
        .await;

        assert_eq!(result.status, "halted");

        let db_status: String =
            sqlx::query_scalar("SELECT status FROM agent_runs WHERE run_id = ?1")
                .bind(&result.run_id)
                .fetch_one(&db)
                .await
                .expect("fetch run status");
        assert_eq!(db_status, "halted");
    }

    #[tokio::test]
    async fn get_agent_run_trace_returns_none_or_full_ordered_trace() {
        let db = setup_db().await;

        let missing = get_agent_run_trace(&db, "does-not-exist")
            .await
            .expect("query missing run");
        assert!(missing.is_none());

        let script = Arc::new(Mutex::new(VecDeque::from(vec![
            Ok(AssistantResponse {
                content: String::new(),
                tool_calls: vec![AssistantToolCall {
                    id: "call_1".into(),
                    name: "get_recent_timeline".into(),
                    raw_arguments: r#"{"limit":3}"#.into(),
                }],
                raw_message: json!({"role": "assistant", "tool_calls": []}),
            }),
            Ok(AssistantResponse {
                content: String::new(),
                tool_calls: vec![AssistantToolCall {
                    id: "call_2".into(),
                    name: "get_recent_timeline".into(),
                    raw_arguments: r#"{"limit":3}"#.into(),
                }],
                raw_message: json!({"role": "assistant", "tool_calls": []}),
            }),
            Ok(AssistantResponse {
                content: "Done.".into(),
                tool_calls: vec![],
                raw_message: json!({"role": "assistant", "content": "Done."}),
            }),
        ])));

        let result = execute_harness_with_completion(
            &db,
            &test_config(5),
            "Summarize recent activity",
            "7d",
            "all",
            |_msgs, _tools| {
                let next = script.lock().unwrap().pop_front().expect("scripted turn");
                async move { next }
            },
        )
        .await;

        let trace = get_agent_run_trace(&db, &result.run_id)
            .await
            .expect("query trace")
            .expect("trace exists");

        assert_eq!(trace.run.run_id, result.run_id);
        assert_eq!(trace.run.status, "completed");
        assert_eq!(trace.run.final_output.as_deref(), Some("Done."));
        assert_eq!(trace.steps.len(), 2);
        assert_eq!(trace.steps[0].step_index, 1);
        assert_eq!(trace.steps[0].tool_name.as_deref(), Some("get_recent_timeline"));
        assert_eq!(trace.steps[0].display_label, "Reviewing recent timeline (7d)");
        assert!(!trace.steps[0].is_error);
        assert_eq!(trace.steps[1].step_index, 2);
        assert!(trace.steps[1].is_error);
    }

    #[tokio::test]
    async fn persistent_hallucinated_citations_return_unverified_and_scope_does_not_widen() {
        let db = setup_db().await;

        let script = Arc::new(Mutex::new(VecDeque::from(vec![
            Ok(AssistantResponse {
                content: String::new(),
                tool_calls: vec![AssistantToolCall {
                    id: "call_1".into(),
                    name: "get_recent_timeline".into(),
                    raw_arguments: r#"{"limit":3,"time_range":"24h"}"#.into(),
                }],
                raw_message: json!({"role": "assistant", "tool_calls": []}),
            }),
            Ok(AssistantResponse {
                content: "Claiming [ID: r-hallucinated-1] happened.".into(),
                tool_calls: vec![],
                raw_message: json!({"role": "assistant", "content": "Claiming [ID: r-hallucinated-1] happened."}),
            }),
            Ok(AssistantResponse {
                content: "Still claiming [ID: r-hallucinated-2] happened.".into(),
                tool_calls: vec![],
                raw_message: json!({"role": "assistant", "content": "Still claiming [ID: r-hallucinated-2] happened."}),
            }),
        ])));

        let result = execute_harness_with_completion(
            &db,
            &test_config(6),
            "Summarize",
            "all",
            "all",
            |_msgs, _tools| {
                let next = script.lock().unwrap().pop_front().expect("scripted turn");
                async move { next }
            },
        )
        .await;

        assert_eq!(result.status, "unverified");
        assert!(result.output.contains("r-hallucinated-2"));

        let trace = get_agent_run_trace(&db, &result.run_id)
            .await
            .expect("query trace")
            .expect("trace exists");
        assert_eq!(trace.run.status, "unverified");
        // Caller passed "all", so LLM's narrower "24h" must be preserved in logged effective args
        assert_eq!(trace.steps[0].display_label, "Reviewing recent timeline (24h)");
        assert!(trace.steps[0].tool_args.as_deref().unwrap_or("").contains("24h"));
    }
}
