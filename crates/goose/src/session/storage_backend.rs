use crate::conversation::message::Message;
use crate::conversation::Conversation;
use crate::model::ModelConfig;
use crate::recipe::Recipe;
use crate::session::chat_history_search::ChatRecallResults;
use crate::session::extension_data::ExtensionData;
use crate::session::session_manager::{Session, SessionInsights, SessionType};
use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::path::PathBuf;

/// Represents a set of updates to apply to a session.
/// Extracted from `SessionUpdateBuilder` fields so it can cross trait boundaries.
#[derive(Debug, Default)]
pub struct SessionUpdate {
    pub session_id: String,
    pub name: Option<String>,
    pub user_set_name: Option<bool>,
    pub session_type: Option<SessionType>,
    pub working_dir: Option<PathBuf>,
    pub extension_data: Option<ExtensionData>,
    pub total_tokens: Option<Option<i32>>,
    pub input_tokens: Option<Option<i32>>,
    pub output_tokens: Option<Option<i32>>,
    pub accumulated_total_tokens: Option<Option<i32>>,
    pub accumulated_input_tokens: Option<Option<i32>>,
    pub accumulated_output_tokens: Option<Option<i32>>,
    pub schedule_id: Option<Option<String>>,
    pub recipe: Option<Option<Recipe>>,
    pub user_recipe_values: Option<Option<HashMap<String, String>>>,
    pub provider_name: Option<Option<String>>,
    pub model_config: Option<Option<ModelConfig>>,
}

/// Trait abstracting session storage backends (SQLite, MongoDB, etc.).
#[async_trait]
pub trait SessionStorageBackend: Send + Sync {
    async fn create_session(
        &self,
        working_dir: PathBuf,
        name: String,
        session_type: SessionType,
    ) -> Result<Session>;
    async fn get_session(&self, id: &str, include_messages: bool) -> Result<Session>;

    async fn apply_update(&self, update: SessionUpdate) -> Result<()>;

    async fn add_message(&self, session_id: &str, message: &Message) -> Result<()>;

    async fn replace_conversation(
        &self,
        session_id: &str,
        conversation: &Conversation,
    ) -> Result<()>;

    async fn list_sessions(&self) -> Result<Vec<Session>>;

    async fn list_sessions_by_types(&self, types: &[SessionType]) -> Result<Vec<Session>>;

    async fn delete_session(&self, session_id: &str) -> Result<()>;

    async fn get_insights(&self) -> Result<SessionInsights>;

    async fn export_session(&self, id: &str) -> Result<String>;

    async fn import_session(&self, json: &str) -> Result<Session>;

    async fn copy_session(&self, session_id: &str, new_name: String) -> Result<Session>;

    async fn truncate_conversation(&self, session_id: &str, timestamp: i64) -> Result<()>;

    async fn search_chat_history(
        &self,
        query: &str,
        limit: Option<usize>,
        after_date: Option<DateTime<Utc>>,
        before_date: Option<DateTime<Utc>>,
        exclude_session_id: Option<String>,
    ) -> Result<ChatRecallResults>;

    async fn update_message_metadata(
        &self,
        session_id: &str,
        message_id: &str,
        metadata_json: String,
    ) -> Result<()>;

    async fn get_conversation(&self, session_id: &str) -> Result<Conversation>;
}
