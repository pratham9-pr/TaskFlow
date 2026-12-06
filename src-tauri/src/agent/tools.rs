use std::path::{Path, PathBuf};

use chrono::{Duration, Utc};
use serde_json::{json, Value};
use sqlx::{FromRow, SqlitePool};

const DEFAULT_SEARCH_LIMIT: usize = 5;
const DEFAULT_TIMELINE_LIMIT: usize = 10;
const MAX_QUERY_LIMIT: usize = 50;
const MAX_SNIPPET_CHARS: usize = 300;
const MAX_FILE_CHARS: usize = 4_000;

#[derive(Debug, FromRow)]
struct MemoryRollupRow {
    id: String,
    window_end: String,
    title: String,
    summary_md: String,
    workstream_slug: Option<String>,
    source: String,
}

#[derive(Debug, FromRow)]
struct MemoryNoteRow {
    id: String,
    timestamp: String,
    content: String,
    app_name: Option<String>,
    source: String,
}

#[derive(Debug, FromRow)]
struct ConnectedEdgeRow {
    source_entity: String,
    target_entity: String,
    relation_type: String,
    weight: f64,
    last_seen: String,
}

#[derive(Debug, FromRow)]
struct TimelineRollupRow {
    id: String,
    window_start: String,
    window_end: String,
    title: String,
    summary_md: String,
    workstream_slug: Option<String>,
    source: String,
}

/// OpenAI-compatible function tool definitions exposed to the agent loop.
pub fn tool_schemas() -> Vec<Value> {
    vec![
        json!({
            "type": "function",
            "function": {
                "name": "search_memories",
                "description": "Search historical TaskFlow memory rollups and notes using case-insensitive keyword matching.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": {
                            "type": "string",
                            "description": "Search phrase or keyword to match against memory titles, summaries, and notes."
                        },
                        "limit": {
                            "type": "integer",
                            "description": "Maximum number of results to return (default 5, max 50)."
                        },
                        "time_range": {
                            "type": "string",
                            "enum": ["24h", "7d", "30d", "all"],
                            "description": "Optional time window filter (default 'all')."
                        },
                        "source_filter": {
                            "type": "string",
                            "description": "Optional task source filter (e.g. 'manual', 'memory', 'jira', or 'all')."
                        }
                    },
                    "required": ["query"]
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "get_connected_nodes",
                "description": "Retrieve 1-hop connected entities from the TaskFlow knowledge graph for a given node ID.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "node_id": {
                            "type": "string",
                            "description": "Entity identifier in graph_edges (e.g. 'Projects/TaskFlow', 'Apps/code', 'Sites/github.com')."
                        },
                        "time_range": {
                            "type": "string",
                            "enum": ["24h", "7d", "30d", "all"],
                            "description": "Optional time window filter on edge last_seen (default 'all')."
                        },
                        "source_filter": {
                            "type": "string",
                            "description": "Optional filter on neighbor entity prefix or relation type (default 'all')."
                        }
                    },
                    "required": ["node_id"]
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "get_recent_timeline",
                "description": "Fetch the most recent chronological activity rollups from TaskFlow.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "limit": {
                            "type": "integer",
                            "description": "Maximum number of timeline entries to return (default 10, max 50)."
                        },
                        "time_range": {
                            "type": "string",
                            "enum": ["24h", "7d", "30d", "all"],
                            "description": "Optional time window filter (default '7d')."
                        },
                        "source_filter": {
                            "type": "string",
                            "description": "Optional task source filter (default 'all')."
                        }
                    }
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "read_workspace_file",
                "description": "Read a UTF-8 text file relative to the TaskFlow workspace root (truncated at 4,000 characters).",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {
                            "type": "string",
                            "description": "Relative path within the workspace root."
                        }
                    },
                    "required": ["path"]
                }
            }
        }),
    ]
}

/// Dispatch a tool call by name with JSON arguments. Always returns a String;
/// failures are formatted with a leading `"Error: "`.
pub async fn dispatch_tool(pool: &SqlitePool, name: &str, args: &Value) -> String {
    match name {
        "search_memories" => {
            let query = match args.get("query").and_then(Value::as_str) {
                Some(q) => q,
                None => return "Error: missing required argument 'query'.".to_string(),
            };
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .map(|v| v as usize)
                .unwrap_or(DEFAULT_SEARCH_LIMIT);
            let time_range = args
                .get("time_range")
                .and_then(Value::as_str)
                .unwrap_or("all");
            let source_filter = args
                .get("source_filter")
                .and_then(Value::as_str)
                .unwrap_or("all");
            search_memories(pool, query, limit, time_range, source_filter).await
        }
        "get_connected_nodes" => {
            let node_id = match args.get("node_id").and_then(Value::as_str) {
                Some(id) => id,
                None => return "Error: missing required argument 'node_id'.".to_string(),
            };
            let time_range = args
                .get("time_range")
                .and_then(Value::as_str)
                .unwrap_or("all");
            let source_filter = args
                .get("source_filter")
                .and_then(Value::as_str)
                .unwrap_or("all");
            get_connected_nodes_filtered(pool, node_id, time_range, source_filter).await
        }
        "get_recent_timeline" => {
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .map(|v| v as usize)
                .unwrap_or(DEFAULT_TIMELINE_LIMIT);
            let time_range = args
                .get("time_range")
                .and_then(Value::as_str)
                .unwrap_or("7d");
            let source_filter = args
                .get("source_filter")
                .and_then(Value::as_str)
                .unwrap_or("all");
            get_recent_timeline(pool, limit, time_range, source_filter).await
        }
        "read_workspace_file" => {
            let path = match args.get("path").and_then(Value::as_str) {
                Some(p) => p,
                None => return "Error: missing required argument 'path'.".to_string(),
            };
            read_workspace_file(path)
        }
        other => format!("Error: unknown tool '{other}'."),
    }
}

/// Produce a concise, human-readable label describing a tool invocation for UI timelines.
pub fn get_display_label(tool_name: &str, args: &Value) -> String {
    match tool_name {
        "search_memories" => {
            if let Some(query) = args
                .get("query")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let short = truncate_chars(query, 48);
                format!("Searching memories for '{short}'")
            } else {
                "Searching memories".to_string()
            }
        }
        "get_connected_nodes" => {
            if let Some(node_id) = args
                .get("node_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                format!("Checking connections for node {node_id}")
            } else {
                "Checking connected nodes".to_string()
            }
        }
        "get_recent_timeline" => {
            let range = args
                .get("time_range")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
            match range {
                Some(r) => format!("Reviewing recent timeline ({r})"),
                None => "Reviewing recent timeline".to_string(),
            }
        }
        "read_workspace_file" => {
            if let Some(path) = args
                .get("path")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                format!("Reading workspace file '{path}'")
            } else {
                "Reading workspace file".to_string()
            }
        }
        other => format!("Running tool '{other}'"),
    }
}

/// Search `rollups` (and `notes` if room remains) using tokenized case-insensitive matching.
pub async fn search_memories(
    pool: &SqlitePool,
    query: &str,
    limit: usize,
    time_range: &str,
    source_filter: &str,
) -> String {
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return "Error: query must not be empty.".to_string();
    }

    let cutoff = match cutoff_timestamp(time_range) {
        Ok(c) => c,
        Err(err) => return err,
    };
    let source = normalize_source_filter(source_filter);
    let capped_limit = limit.clamp(1, MAX_QUERY_LIMIT) as i64;

    let tokens = tokenize_search_query(trimmed);
    if tokens.is_empty() {
        return "Error: query must not be empty.".to_string();
    }

    // Build parameterized AND clause across tokens so non-adjacent multi-word queries
    // (e.g. "OAuth token bug") match "Fixed OAuth refresh token expiration bug".
    let mut rollup_clauses = Vec::with_capacity(tokens.len());
    for idx in 0..tokens.len() {
        let p = idx + 1;
        rollup_clauses.push(format!(
            "(LOWER(r.title) LIKE ?{p} OR LOWER(r.summary_md) LIKE ?{p} OR LOWER(COALESCE(r.key_points, '')) LIKE ?{p} OR LOWER(COALESCE(r.workstream_slug, '')) LIKE ?{p})"
        ));
    }
    let cutoff_param = tokens.len() + 1;
    let source_param = tokens.len() + 2;
    let limit_param = tokens.len() + 3;

    let rollup_sql = format!(
        r#"
        SELECT r.id, r.window_end, r.title, r.summary_md, r.workstream_slug, t.source
        FROM rollups r
        JOIN tasks t ON r.task_id = t.id
        WHERE ({})
          AND (?{cutoff_param} IS NULL OR r.window_end >= ?{cutoff_param})
          AND (?{source_param} IS NULL OR LOWER(t.source) = LOWER(?{source_param}))
        ORDER BY r.window_end DESC
        LIMIT ?{limit_param}
        "#,
        rollup_clauses.join(" AND ")
    );

    let mut rollup_query = sqlx::query_as::<_, MemoryRollupRow>(&rollup_sql);
    for tok in &tokens {
        rollup_query = rollup_query.bind(format!("%{tok}%"));
    }
    rollup_query = rollup_query
        .bind(&cutoff)
        .bind(&source)
        .bind(capped_limit);

    let rollups = match rollup_query.fetch_all(pool).await {
        Ok(rows) => rows,
        Err(err) => return format!("Error: failed to search rollups: {err}"),
    };

    let mut lines: Vec<String> = rollups
        .iter()
        .map(|row| {
            let project = row.workstream_slug.as_deref().unwrap_or("Inbox");
            let snippet = truncate_chars(row.summary_md.trim(), MAX_SNIPPET_CHARS);
            format!(
                "[ID: {}] ({}, source: {}, project: {}) {} — {}",
                row.id, row.window_end, row.source, project, row.title, snippet
            )
        })
        .collect();

    let remaining = capped_limit - (lines.len() as i64);
    if remaining > 0 {
        let note_clauses: Vec<String> = (0..tokens.len())
            .map(|idx| format!("LOWER(n.content) LIKE ?{}", idx + 1))
            .collect();
        // Normalize SQLite `datetime('now')` space separator (0x20) to RFC-3339 `'T'` (0x54)
        // so same-day comparisons against RFC-3339 `cutoff` never silently miss today's notes.
        let note_sql = format!(
            r#"
            SELECT n.id, n.timestamp, n.content, n.app_name, t.source
            FROM notes n
            JOIN tasks t ON n.task_id = t.id
            WHERE ({})
              AND (?{cutoff_param} IS NULL OR REPLACE(n.timestamp, ' ', 'T') >= ?{cutoff_param})
              AND (?{source_param} IS NULL OR LOWER(t.source) = LOWER(?{source_param}))
            ORDER BY REPLACE(n.timestamp, ' ', 'T') DESC
            LIMIT ?{limit_param}
            "#,
            note_clauses.join(" AND ")
        );

        let mut note_query = sqlx::query_as::<_, MemoryNoteRow>(&note_sql);
        for tok in &tokens {
            note_query = note_query.bind(format!("%{tok}%"));
        }
        note_query = note_query.bind(&cutoff).bind(&source).bind(remaining);

        let notes = match note_query.fetch_all(pool).await {
            Ok(rows) => rows,
            Err(err) => return format!("Error: failed to search notes: {err}"),
        };

        for note in notes {
            let app = note.app_name.as_deref().unwrap_or("note");
            let snippet = truncate_chars(note.content.trim(), MAX_SNIPPET_CHARS);
            lines.push(format!(
                "[ID: {}] ({}, source: {}, app: {}) {}",
                note.id, note.timestamp, note.source, app, snippet
            ));
        }
    }

    if lines.is_empty() {
        "No matching memories found.".to_string()
    } else {
        lines.join("\n")
    }
}

/// Query 1-hop connected nodes from `graph_edges` for `node_id`.
pub async fn get_connected_nodes(pool: &SqlitePool, node_id: &str) -> String {
    get_connected_nodes_filtered(pool, node_id, "all", "all").await
}

/// Query 1-hop connected nodes from `graph_edges` with optional `time_range` and `source_filter`.
pub async fn get_connected_nodes_filtered(
    pool: &SqlitePool,
    node_id: &str,
    time_range: &str,
    source_filter: &str,
) -> String {
    let trimmed = node_id.trim();
    if trimmed.is_empty() {
        return "Error: node_id must not be empty.".to_string();
    }

    let cutoff = match cutoff_timestamp(time_range) {
        Ok(c) => c,
        Err(err) => return err,
    };
    let source = normalize_source_filter(source_filter);
    let source_like = source.as_ref().map(|s| format!("%{}%", s.to_lowercase()));

    let rows = match sqlx::query_as::<_, ConnectedEdgeRow>(
        r#"
        SELECT source_entity, target_entity, relation_type, weight, last_seen
        FROM graph_edges
        WHERE (source_entity = ?1 OR target_entity = ?1)
          AND (?2 IS NULL OR last_seen >= ?2)
          AND (
              ?3 IS NULL
              OR (source_entity = ?1 AND LOWER(target_entity) LIKE ?3)
              OR (target_entity = ?1 AND LOWER(source_entity) LIKE ?3)
              OR LOWER(relation_type) = LOWER(?4)
          )
        ORDER BY weight DESC, last_seen DESC
        LIMIT ?5
        "#,
    )
    .bind(trimmed)
    .bind(&cutoff)
    .bind(&source_like)
    .bind(&source)
    .bind(MAX_QUERY_LIMIT as i64)
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows,
        Err(err) => return format!("Error: failed to query connected nodes: {err}"),
    };

    if rows.is_empty() {
        return format!("No connected nodes found for '{trimmed}'.");
    }

    rows.into_iter()
        .map(|row| {
            let (neighbor, direction) = if row.source_entity == trimmed {
                (row.target_entity, "->")
            } else {
                (row.source_entity, "<-")
            };
            format!(
                "[ID: {}] {} {} (relation: {}, weight: {:.1}, last_seen: {})",
                neighbor, direction, trimmed, row.relation_type, row.weight, row.last_seen
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Fetch the most recent chronological `rollups` filtered by `time_range` and `source_filter`.
pub async fn get_recent_timeline(
    pool: &SqlitePool,
    limit: usize,
    time_range: &str,
    source_filter: &str,
) -> String {
    let cutoff = match cutoff_timestamp(time_range) {
        Ok(c) => c,
        Err(err) => return err,
    };
    let source = normalize_source_filter(source_filter);
    let capped_limit = limit.clamp(1, MAX_QUERY_LIMIT) as i64;

    let rows = match sqlx::query_as::<_, TimelineRollupRow>(
        r#"
        SELECT r.id, r.window_start, r.window_end, r.title, r.summary_md, r.workstream_slug, t.source
        FROM rollups r
        JOIN tasks t ON r.task_id = t.id
        WHERE (?1 IS NULL OR r.window_end >= ?1)
          AND (?2 IS NULL OR LOWER(t.source) = LOWER(?2))
        ORDER BY r.window_end DESC
        LIMIT ?3
        "#,
    )
    .bind(&cutoff)
    .bind(&source)
    .bind(capped_limit)
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows,
        Err(err) => return format!("Error: failed to load recent timeline: {err}"),
    };

    if rows.is_empty() {
        return "No recent timeline entries found.".to_string();
    }

    rows.into_iter()
        .map(|row| {
            let project = row.workstream_slug.as_deref().unwrap_or("Inbox");
            let snippet = truncate_chars(row.summary_md.trim(), MAX_SNIPPET_CHARS);
            format!(
                "[ID: {}] [{} .. {}] (source: {}, project: {}) {} — {}",
                row.id, row.window_start, row.window_end, row.source, project, row.title, snippet
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Read a UTF-8 file inside `TASKFLOW_WORKSPACE_ROOT` (or `current_dir()`),
/// rejecting path traversal, symlink escapes, and sensitive secret files,
/// streaming at most 32 KiB and truncating at 4,000 chars.
pub fn read_workspace_file(path: &str) -> String {
    let root = match std::env::var("TASKFLOW_WORKSPACE_ROOT") {
        Ok(val) if !val.trim().is_empty() => PathBuf::from(val),
        _ => match std::env::current_dir() {
            Ok(dir) => dir,
            Err(err) => return format!("Error: failed to determine workspace root: {err}"),
        },
    };
    read_workspace_file_in_root(&root, path)
}

fn is_sensitive_workspace_path(rel_path: &Path) -> bool {
    for component in rel_path.components() {
        let name = component.as_os_str().to_string_lossy().to_ascii_lowercase();
        if name == ".git" || name == ".ssh" || name == ".aws" {
            return true;
        }
        if name == ".env"
            || name.starts_with(".env.")
            || name == "opencode.json"
            || name == "credentials.json"
            || name == "id_rsa"
            || name == "id_ed25519"
            || name.starts_with("secrets.")
        {
            return true;
        }
        for ext in [".key", ".pem", ".p12", ".pfx", ".sqlite", ".sqlite-wal", ".sqlite-shm", ".db"] {
            if name.ends_with(ext) {
                return true;
            }
        }
    }
    false
}

fn read_workspace_file_in_root(root: &Path, path: &str) -> String {
    use std::io::Read;

    let trimmed = path.trim();
    if trimmed.is_empty() {
        return "Error: path must not be empty.".to_string();
    }

    let req_path = Path::new(trimmed);
    if req_path.is_absolute() {
        return "Error: absolute paths are not permitted; provide a relative workspace path."
            .to_string();
    }

    let canonical_root = match std::fs::canonicalize(root) {
        Ok(p) => p,
        Err(err) => return format!("Error: failed to resolve workspace root: {err}"),
    };

    let joined = canonical_root.join(req_path);
    let canonical_target = match std::fs::canonicalize(&joined) {
        Ok(p) => p,
        Err(err) => return format!("Error: failed to resolve path '{trimmed}': {err}"),
    };

    if !canonical_target.starts_with(&canonical_root) {
        return format!("Error: path '{trimmed}' escapes the workspace root.");
    }

    let rel_from_root = canonical_target
        .strip_prefix(&canonical_root)
        .unwrap_or(req_path);
    if is_sensitive_workspace_path(rel_from_root) {
        return format!("Error: reading sensitive file '{trimmed}' is not permitted.");
    }

    // Bound read to 32 KiB (+1 byte to detect truncation) so huge files cannot OOM.
    const MAX_READ_BYTES: u64 = 32 * 1024;
    let file = match std::fs::File::open(&canonical_target) {
        Ok(f) => f,
        Err(err) => return format!("Error: failed to read file '{trimmed}': {err}"),
    };
    let mut buf = Vec::new();
    if let Err(err) = file.take(MAX_READ_BYTES + 1).read_to_end(&mut buf) {
        return format!("Error: failed to read file '{trimmed}': {err}");
    }
    let byte_truncated = buf.len() as u64 > MAX_READ_BYTES;
    if byte_truncated {
        buf.truncate(MAX_READ_BYTES as usize);
    }

    if buf.contains(&0) {
        return format!("Error: file '{trimmed}' appears to be binary.");
    }

    let contents = String::from_utf8_lossy(&buf);
    let out = truncate_with_marker(&contents, MAX_FILE_CHARS);
    if byte_truncated && !out.ends_with("...[truncated]") {
        format!("{out}...[truncated]")
    } else {
        out
    }
}

fn tokenize_search_query(query: &str) -> Vec<String> {
    const STOPWORDS: &[&str] = &[
        "a", "an", "the", "in", "on", "at", "to", "for", "of", "and", "or", "is", "was",
        "with", "by", "that", "this", "it", "from", "as", "be",
    ];
    let mut tokens: Vec<String> = query
        .split_whitespace()
        .map(|w| w.trim_matches(|c: char| !c.is_alphanumeric() && !matches!(c, '_' | '-' | '.' | '/' | ':' | '#')).to_lowercase())
        .filter(|w| w.len() > 1 && !STOPWORDS.contains(&w.as_str()))
        .take(6)
        .collect();
    if tokens.is_empty() {
        let fallback = query.trim().to_lowercase();
        if !fallback.is_empty() {
            tokens.push(fallback);
        }
    }
    tokens
}

fn cutoff_timestamp(time_range: &str) -> Result<Option<String>, String> {
    let normalized = time_range.trim().to_ascii_lowercase();
    let duration = match normalized.as_str() {
        "" | "all" => return Ok(None),
        "24h" => Duration::hours(24),
        "7d" => Duration::days(7),
        "30d" => Duration::days(30),
        other => {
            return Err(format!(
                "Error: invalid time_range '{other}'. Expected one of: 24h, 7d, 30d, all."
            ))
        }
    };
    Ok(Some((Utc::now() - duration).to_rfc3339()))
}

fn normalize_source_filter(source_filter: &str) -> Option<String> {
    let trimmed = source_filter.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("all") {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    match text.char_indices().nth(max_chars) {
        Some((idx, _)) => format!("{}...", &text[..idx]),
        None => text.to_string(),
    }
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

    async fn setup_db() -> SqlitePool {
        let db = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("in-memory sqlite");
        run_migrations(&db).await.expect("migrations");
        db
    }

    #[tokio::test]
    async fn search_memories_and_recent_timeline_respect_filters() {
        let db = setup_db().await;
        let recent_ts = (Utc::now() - Duration::hours(2)).to_rfc3339();
        let old_ts = (Utc::now() - Duration::days(20)).to_rfc3339();

        db.execute(
            "INSERT INTO tasks (id, title, source, status, created_at) VALUES \
             ('t-mem', 'Daily', 'memory', 'active', '2026-12-01T00:00:00+00:00'), \
             ('t-jira', 'Jira', 'jira', 'active', '2026-12-01T00:00:00+00:00')",
        )
        .await
        .expect("seed tasks");

        sqlx::query(
            "INSERT INTO rollups (id, task_id, window_start, window_end, title, summary_md, workstream_slug) VALUES \
             ('r-recent', 't-mem', ?1, ?1, 'MCP Server Work', 'Implemented MCP read-only tools', 'TaskFlow'), \
             ('r-old', 't-jira', ?2, ?2, 'Old MCP Ticket', 'Legacy MCP investigation', 'TaskFlow')",
        )
        .bind(&recent_ts)
        .bind(&old_ts)
        .execute(&db)
        .await
        .expect("seed rollups");

        let all_res = search_memories(&db, "mcp", 5, "all", "all").await;
        assert!(all_res.contains("[ID: r-recent]"));
        assert!(all_res.contains("[ID: r-old]"));

        let filtered_res = search_memories(&db, "mcp", 5, "24h", "memory").await;
        assert!(filtered_res.contains("[ID: r-recent]"));
        assert!(!filtered_res.contains("[ID: r-old]"));

        let timeline = get_recent_timeline(&db, 10, "7d", "all").await;
        assert!(timeline.contains("[ID: r-recent]"));
        assert!(!timeline.contains("[ID: r-old]"));
    }

    #[tokio::test]
    async fn get_connected_nodes_returns_one_hop_neighbors() {
        let db = setup_db().await;
        let now = Utc::now().to_rfc3339();

        sqlx::query(
            "INSERT INTO graph_edges (source_entity, target_entity, relation_type, weight, time_bucket, last_seen) VALUES \
             ('Projects/TaskFlow', 'Apps/code', 'used_tool', 3.0, '2026-12', ?1), \
             ('Sites/github.com', 'Projects/TaskFlow', 'visited_site', 2.0, '2026-12', ?1)",
        )
        .bind(&now)
        .execute(&db)
        .await
        .expect("seed graph_edges");

        let out = get_connected_nodes(&db, "Projects/TaskFlow").await;
        assert!(out.contains("[ID: Apps/code]"));
        assert!(out.contains("[ID: Sites/github.com]"));
        assert!(out.contains("used_tool"));
        assert!(out.contains("visited_site"));
    }

    #[tokio::test]
    async fn dispatch_tool_returns_error_prefix_for_invalid_inputs() {
        let db = setup_db().await;

        let unknown = dispatch_tool(&db, "delete_everything", &json!({})).await;
        assert!(unknown.starts_with("Error: "));

        let missing_arg = dispatch_tool(&db, "search_memories", &json!({})).await;
        assert!(missing_arg.starts_with("Error: "));
    }

    #[test]
    fn read_workspace_file_blocks_traversal_and_truncates_utf8_safely() {
        let temp_dir = std::env::temp_dir().join(format!(
            "taskflow_agent_tools_test_{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&temp_dir).expect("create temp root");

        let escape_res = read_workspace_file_in_root(&temp_dir, "../outside.txt");
        assert!(
            escape_res.starts_with("Error: "),
            "expected traversal error, got: {escape_res}"
        );

        // 4,005 multi-byte UTF-8 characters ('é' is 2 bytes) to verify char-boundary truncation.
        let long_utf8: String = std::iter::repeat('é').take(4_005).collect();
        let file_path = temp_dir.join("utf8_note.txt");
        std::fs::write(&file_path, &long_utf8).expect("write utf8 file");

        let read_res = read_workspace_file_in_root(&temp_dir, "utf8_note.txt");
        assert!(read_res.ends_with("...[truncated]"));
        let prefix = read_res.strip_suffix("...[truncated]").expect("marker");
        assert_eq!(prefix.chars().count(), 4_000);

        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn get_display_label_formats_human_readable_labels() {
        assert_eq!(
            get_display_label("search_memories", &json!({"query": "MCP"})),
            "Searching memories for 'MCP'"
        );
        assert_eq!(
            get_display_label("get_connected_nodes", &json!({"node_id": "42"})),
            "Checking connections for node 42"
        );
        assert_eq!(
            get_display_label("get_recent_timeline", &json!({})),
            "Reviewing recent timeline"
        );
        assert_eq!(
            get_display_label("read_workspace_file", &json!({"path": "README.md"})),
            "Reading workspace file 'README.md'"
        );
    }

    #[test]
    fn read_workspace_file_blocks_sensitive_secret_files() {
        let temp_dir = std::env::temp_dir().join(format!(
            "taskflow_agent_secret_test_{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&temp_dir).expect("create temp root");

        for secret in [".env", ".env.local", "opencode.json", "taskflow.sqlite", "server.key"] {
            std::fs::write(temp_dir.join(secret), "SECRET_TOKEN=12345").expect("write secret");
            let res = read_workspace_file_in_root(&temp_dir, secret);
            assert!(
                res.starts_with("Error: reading sensitive file"),
                "expected secret denial for {secret}, got: {res}"
            );
        }

        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test]
    async fn search_memories_handles_multiword_and_sqlite_space_timestamps_and_neighbor_filter() {
        let db = setup_db().await;
        let now_space = Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
        let now_rfc = Utc::now().to_rfc3339();

        db.execute(
            "INSERT INTO tasks (id, title, source, status, created_at) VALUES \
             ('t1', 'Daily', 'memory', 'active', '2026-12-01T00:00:00+00:00')",
        )
        .await
        .expect("seed task");

        sqlx::query(
            "INSERT INTO rollups (id, task_id, window_start, window_end, title, summary_md, workstream_slug) VALUES \
             ('r-oauth', 't1', ?1, ?1, 'Fixed OAuth refresh token expiration bug', 'Added JWT buffer', 'AuthService')",
        )
        .bind(&now_rfc)
        .execute(&db)
        .await
        .expect("seed rollup");

        sqlx::query(
            "INSERT INTO notes (id, task_id, content, app_name, timestamp) VALUES \
             ('n-today', 't1', 'Debugged OAuth token bug in staging', 'Cursor', ?1)",
        )
        .bind(&now_space)
        .execute(&db)
        .await
        .expect("seed note");

        // Non-adjacent multi-word query must match BOTH the rollup and today's space-timestamped note under 24h
        let res = search_memories(&db, "OAuth token bug", 10, "24h", "all").await;
        assert!(res.contains("[ID: r-oauth]"), "expected rollup match: {res}");
        assert!(res.contains("[ID: n-today]"), "expected today's note match: {res}");

        // Neighbor-only source_filter must NOT match node_id itself
        sqlx::query(
            "INSERT INTO graph_edges (source_entity, target_entity, relation_type, weight, time_bucket, last_seen) VALUES \
             ('Projects/TaskFlow', 'Apps/cursor', 'used_tool', 5.0, '2026-12', ?1), \
             ('Projects/TaskFlow', 'Sites/github.com', 'visited_site', 3.0, '2026-12', ?1)",
        )
        .bind(&now_rfc)
        .execute(&db)
        .await
        .expect("seed edges");

        let only_sites = get_connected_nodes_filtered(&db, "Projects/TaskFlow", "all", "sites/").await;
        assert!(only_sites.contains("[ID: Sites/github.com]"));
        assert!(!only_sites.contains("[ID: Apps/cursor]"));

        let self_filter = get_connected_nodes_filtered(&db, "Projects/TaskFlow", "all", "taskflow").await;
        assert!(
            self_filter.starts_with("No connected nodes found"),
            "filtering by node_id itself must not match unrelated neighbors: {self_filter}"
        );
    }
}
