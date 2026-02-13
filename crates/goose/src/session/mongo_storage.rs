use crate::conversation::message::Message;
use crate::conversation::Conversation;
use crate::session::chat_history_search::{ChatRecallMessage, ChatRecallResult, ChatRecallResults};
use crate::session::extension_data::ExtensionData;
use crate::session::session_manager::{Session, SessionInsights, SessionType};
use crate::session::storage_backend::{SessionStorageBackend, SessionUpdate};
use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mongodb::bson::{self, doc, Bson, Document};
use mongodb::options::{FindOneAndUpdateOptions, FindOptions, ReturnDocument};
use mongodb::{Client, Collection, IndexModel};
use rmcp::model::Role;
use std::collections::HashMap;
use std::path::PathBuf;
use tracing::info;

pub struct MongoSessionStorage {
    sessions: Collection<Document>,
    messages: Collection<Document>,
    counters: Collection<Document>,
}

impl MongoSessionStorage {
    /// Convert a chrono DateTime<Utc> to bson::DateTime via milliseconds.
    fn chrono_to_bson(dt: DateTime<Utc>) -> bson::DateTime {
        bson::DateTime::from_millis(dt.timestamp_millis())
    }

    /// Convert a bson::DateTime to chrono DateTime<Utc> via milliseconds.
    fn bson_to_chrono(dt: &bson::DateTime) -> DateTime<Utc> {
        chrono::DateTime::from_timestamp_millis(dt.timestamp_millis()).unwrap_or_default()
    }

    pub async fn new(uri: &str, database: &str) -> Result<Self> {
        let client = Client::with_uri_str(uri).await?;
        let db = client.database(database);
        let sessions = db.collection("sessions");
        let messages = db.collection("messages");
        let counters = db.collection("counters");

        let storage = Self {
            sessions,
            messages,
            counters,
        };
        storage.ensure_indexes().await?;
        info!("MongoDB session storage initialized: {}/{}", uri, database);
        Ok(storage)
    }
    async fn ensure_indexes(&self) -> Result<()> {
        self.messages
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "session_id": 1 })
                    .build(),
            )
            .await?;

        self.messages
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "content_json": "text" })
                    .build(),
            )
            .await?;

        self.sessions
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "updated_at": -1 })
                    .build(),
            )
            .await?;

        self.sessions
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "session_type": 1 })
                    .build(),
            )
            .await?;

        Ok(())
    }

    async fn next_session_id(&self, date_prefix: &str) -> Result<String> {
        let opts = FindOneAndUpdateOptions::builder()
            .upsert(true)
            .return_document(ReturnDocument::After)
            .build();

        let result = self
            .counters
            .find_one_and_update(
                doc! { "_id": date_prefix },
                doc! { "$inc": { "seq": 1 } },
            )
            .with_options(opts)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Failed to generate session ID"))?;

        let seq = result.get_i64("seq").unwrap_or(1);
        Ok(format!("{}_{}", date_prefix, seq))
    }

    fn session_to_doc(session: &Session) -> Result<Document> {
        let extension_data_json = serde_json::to_string(&session.extension_data)?;
        let recipe_json = session
            .recipe
            .as_ref()
            .map(|r| serde_json::to_string(r))
            .transpose()?;
        let user_recipe_values_json = session
            .user_recipe_values
            .as_ref()
            .map(|v| serde_json::to_string(v))
            .transpose()?;
        let model_config_json = session
            .model_config
            .as_ref()
            .map(|m| serde_json::to_string(m))
            .transpose()?;

        let mut doc = doc! {
            "_id": &session.id,
            "name": &session.name,
            "user_set_name": session.user_set_name,
            "session_type": session.session_type.to_string(),
            "working_dir": session.working_dir.to_string_lossy().to_string(),
            "created_at": Self::chrono_to_bson(session.created_at),
            "updated_at": Self::chrono_to_bson(session.updated_at),
            "extension_data": &extension_data_json,
        };

        Self::set_optional_i32(&mut doc, "total_tokens", session.total_tokens);
        Self::set_optional_i32(&mut doc, "input_tokens", session.input_tokens);
        Self::set_optional_i32(&mut doc, "output_tokens", session.output_tokens);
        Self::set_optional_i32(&mut doc, "accumulated_total_tokens", session.accumulated_total_tokens);
        Self::set_optional_i32(&mut doc, "accumulated_input_tokens", session.accumulated_input_tokens);
        Self::set_optional_i32(&mut doc, "accumulated_output_tokens", session.accumulated_output_tokens);
        Self::set_optional_str(&mut doc, "schedule_id", session.schedule_id.as_deref());
        Self::set_optional_str(&mut doc, "recipe_json", recipe_json.as_deref());
        Self::set_optional_str(&mut doc, "user_recipe_values_json", user_recipe_values_json.as_deref());
        Self::set_optional_str(&mut doc, "provider_name", session.provider_name.as_deref());
        Self::set_optional_str(&mut doc, "model_config_json", model_config_json.as_deref());

        Ok(doc)
    }
    fn set_optional_i32(doc: &mut Document, key: &str, val: Option<i32>) {
        match val {
            Some(v) => { doc.insert(key, v); }
            None => { doc.insert(key, Bson::Null); }
        }
    }

    fn set_optional_str(doc: &mut Document, key: &str, val: Option<&str>) {
        match val {
            Some(v) => { doc.insert(key, v); }
            None => { doc.insert(key, Bson::Null); }
        }
    }

    fn doc_to_session(doc: &Document) -> Result<Session> {
        let id = doc.get_str("_id").unwrap_or_default().to_string();
        let name = doc.get_str("name").unwrap_or_default().to_string();
        let user_set_name = doc.get_bool("user_set_name").unwrap_or(false);
        let session_type_str = doc.get_str("session_type").unwrap_or("user");
        let session_type: SessionType = session_type_str.parse().unwrap_or_default();
        let working_dir = PathBuf::from(doc.get_str("working_dir").unwrap_or("."));

        let created_at = doc
            .get_datetime("created_at")
            .map(|d| Self::bson_to_chrono(d))
            .unwrap_or_default();
        let updated_at = doc
            .get_datetime("updated_at")
            .map(|d| Self::bson_to_chrono(d))
            .unwrap_or_default();

        let extension_data: ExtensionData = doc
            .get_str("extension_data")
            .ok()
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default();

        let total_tokens = doc.get_i32("total_tokens").ok();
        let input_tokens = doc.get_i32("input_tokens").ok();
        let output_tokens = doc.get_i32("output_tokens").ok();
        let accumulated_total_tokens = doc.get_i32("accumulated_total_tokens").ok();
        let accumulated_input_tokens = doc.get_i32("accumulated_input_tokens").ok();
        let accumulated_output_tokens = doc.get_i32("accumulated_output_tokens").ok();

        let schedule_id = doc.get_str("schedule_id").ok().map(|s| s.to_string());
        let recipe = doc
            .get_str("recipe_json")
            .ok()
            .and_then(|s| serde_json::from_str(s).ok());
        let user_recipe_values = doc
            .get_str("user_recipe_values_json")
            .ok()
            .and_then(|s| serde_json::from_str(s).ok());
        let provider_name = doc.get_str("provider_name").ok().map(|s| s.to_string());
        let model_config = doc
            .get_str("model_config_json")
            .ok()
            .and_then(|s| serde_json::from_str(s).ok());

        let message_count = doc.get_i64("message_count").unwrap_or(0) as usize;

        Ok(Session {
            id,
            working_dir,
            name,
            user_set_name,
            session_type,
            created_at,
            updated_at,
            extension_data,
            total_tokens,
            input_tokens,
            output_tokens,
            accumulated_total_tokens,
            accumulated_input_tokens,
            accumulated_output_tokens,
            schedule_id,
            recipe,
            user_recipe_values,
            conversation: None,
            message_count,
            provider_name,
            model_config,
        })
    }

    fn role_to_string(role: &Role) -> &'static str {
        match role {
            Role::User => "user",
            Role::Assistant => "assistant",
        }
    }
}
#[async_trait]
impl SessionStorageBackend for MongoSessionStorage {
    async fn create_session(
        &self,
        working_dir: PathBuf,
        name: String,
        session_type: SessionType,
    ) -> Result<Session> {
        let today = chrono::Utc::now().format("%Y%m%d").to_string();
        let id = self.next_session_id(&today).await?;
        let now = chrono::Utc::now();

        let session = Session {
            id: id.clone(),
            working_dir,
            name,
            user_set_name: false,
            session_type,
            created_at: now,
            updated_at: now,
            extension_data: ExtensionData::default(),
            total_tokens: None,
            input_tokens: None,
            output_tokens: None,
            accumulated_total_tokens: None,
            accumulated_input_tokens: None,
            accumulated_output_tokens: None,
            schedule_id: None,
            recipe: None,
            user_recipe_values: None,
            conversation: None,
            message_count: 0,
            provider_name: None,
            model_config: None,
        };

        let doc = Self::session_to_doc(&session)?;
        self.sessions.insert_one(doc).await?;
        crate::posthog::emit_session_started();
        Ok(session)
    }

    async fn get_session(&self, id: &str, include_messages: bool) -> Result<Session> {
        let doc = self
            .sessions
            .find_one(doc! { "_id": id })
            .await?
            .ok_or_else(|| anyhow::anyhow!("Session not found"))?;

        let mut session = Self::doc_to_session(&doc)?;

        if include_messages {
            let conv = self.get_conversation(&session.id).await?;
            session.message_count = conv.messages().len();
            session.conversation = Some(conv);
        } else {
            let count = self
                .messages
                .count_documents(doc! { "session_id": id })
                .await? as usize;
            session.message_count = count;
        }

        Ok(session)
    }
    async fn apply_update(&self, update: SessionUpdate) -> Result<()> {
        let mut set_doc = Document::new();

        if let Some(name) = update.name {
            set_doc.insert("name", name);
        }
        if let Some(user_set_name) = update.user_set_name {
            set_doc.insert("user_set_name", user_set_name);
        }
        if let Some(session_type) = update.session_type {
            set_doc.insert("session_type", session_type.to_string());
        }
        if let Some(wd) = update.working_dir {
            set_doc.insert("working_dir", wd.to_string_lossy().to_string());
        }
        if let Some(ed) = update.extension_data {
            set_doc.insert("extension_data", serde_json::to_string(&ed)?);
        }
        if let Some(tt) = update.total_tokens {
            match tt {
                Some(v) => { set_doc.insert("total_tokens", v); }
                None => { set_doc.insert("total_tokens", Bson::Null); }
            }
        }
        if let Some(it) = update.input_tokens {
            match it {
                Some(v) => { set_doc.insert("input_tokens", v); }
                None => { set_doc.insert("input_tokens", Bson::Null); }
            }
        }
        if let Some(ot) = update.output_tokens {
            match ot {
                Some(v) => { set_doc.insert("output_tokens", v); }
                None => { set_doc.insert("output_tokens", Bson::Null); }
            }
        }
        if let Some(att) = update.accumulated_total_tokens {
            match att {
                Some(v) => { set_doc.insert("accumulated_total_tokens", v); }
                None => { set_doc.insert("accumulated_total_tokens", Bson::Null); }
            }
        }
        if let Some(ait) = update.accumulated_input_tokens {
            match ait {
                Some(v) => { set_doc.insert("accumulated_input_tokens", v); }
                None => { set_doc.insert("accumulated_input_tokens", Bson::Null); }
            }
        }
        if let Some(aot) = update.accumulated_output_tokens {
            match aot {
                Some(v) => { set_doc.insert("accumulated_output_tokens", v); }
                None => { set_doc.insert("accumulated_output_tokens", Bson::Null); }
            }
        }
        if let Some(sid) = update.schedule_id {
            match sid {
                Some(v) => { set_doc.insert("schedule_id", v); }
                None => { set_doc.insert("schedule_id", Bson::Null); }
            }
        }
        if let Some(recipe) = update.recipe {
            match recipe {
                Some(r) => { set_doc.insert("recipe_json", serde_json::to_string(&r)?); }
                None => { set_doc.insert("recipe_json", Bson::Null); }
            }
        }
        if let Some(urv) = update.user_recipe_values {
            match urv {
                Some(v) => { set_doc.insert("user_recipe_values_json", serde_json::to_string(&v)?); }
                None => { set_doc.insert("user_recipe_values_json", Bson::Null); }
            }
        }
        if let Some(pn) = update.provider_name {
            match pn {
                Some(v) => { set_doc.insert("provider_name", v); }
                None => { set_doc.insert("provider_name", Bson::Null); }
            }
        }
        if let Some(mc) = update.model_config {
            match mc {
                Some(v) => { set_doc.insert("model_config_json", serde_json::to_string(&v)?); }
                None => { set_doc.insert("model_config_json", Bson::Null); }
            }
        }

        if set_doc.is_empty() {
            return Ok(());
        }

        set_doc.insert("updated_at", Self::chrono_to_bson(chrono::Utc::now()));

        self.sessions
            .update_one(
                doc! { "_id": &update.session_id },
                doc! { "$set": set_doc },
            )
            .await?;

        Ok(())
    }
    async fn add_message(&self, session_id: &str, message: &Message) -> Result<()> {
        let message_id = message
            .id
            .clone()
            .unwrap_or_else(|| format!("msg_{}_{}", session_id, uuid::Uuid::new_v4()));

        let metadata_json = serde_json::to_string(&message.metadata)?;

        let msg_doc = doc! {
            "message_id": &message_id,
            "session_id": session_id,
            "role": Self::role_to_string(&message.role),
            "content_json": serde_json::to_string(&message.content)?,
            "created_timestamp": message.created,
            "timestamp": Self::chrono_to_bson(chrono::Utc::now()),
            "metadata_json": &metadata_json,
        };

        self.messages.insert_one(msg_doc).await?;

        self.sessions
            .update_one(
                doc! { "_id": session_id },
                doc! { "$set": { "updated_at": Self::chrono_to_bson(chrono::Utc::now()) } },
            )
            .await?;

        Ok(())
    }

    async fn replace_conversation(
        &self,
        session_id: &str,
        conversation: &Conversation,
    ) -> Result<()> {
        self.messages
            .delete_many(doc! { "session_id": session_id })
            .await?;

        for message in conversation.messages() {
            let message_id = message
                .id
                .clone()
                .unwrap_or_else(|| format!("msg_{}_{}", session_id, uuid::Uuid::new_v4()));
            let metadata_json = serde_json::to_string(&message.metadata)?;

            let msg_doc = doc! {
                "message_id": &message_id,
                "session_id": session_id,
                "role": Self::role_to_string(&message.role),
                "content_json": serde_json::to_string(&message.content)?,
                "created_timestamp": message.created,
                "timestamp": Self::chrono_to_bson(chrono::Utc::now()),
                "metadata_json": &metadata_json,
            };

            self.messages.insert_one(msg_doc).await?;
        }

        Ok(())
    }

    async fn list_sessions(&self) -> Result<Vec<Session>> {
        self.list_sessions_by_types(&[SessionType::User, SessionType::Scheduled])
            .await
    }

    async fn list_sessions_by_types(&self, types: &[SessionType]) -> Result<Vec<Session>> {
        if types.is_empty() {
            return Ok(Vec::new());
        }

        let type_strings: Vec<String> = types.iter().map(|t| t.to_string()).collect();

        let pipeline = vec![
            doc! { "$match": { "session_type": { "$in": &type_strings } } },
            doc! {
                "$lookup": {
                    "from": "messages",
                    "localField": "_id",
                    "foreignField": "session_id",
                    "as": "msgs"
                }
            },
            doc! { "$match": { "msgs.0": { "$exists": true } } },
            doc! { "$addFields": { "message_count": { "$size": "$msgs" } } },
            doc! { "$project": { "msgs": 0 } },
            doc! { "$sort": { "updated_at": -1 } },
        ];

        let mut cursor = self.sessions.aggregate(pipeline).await?;
        let mut sessions = Vec::new();
        while cursor.advance().await? {
            let doc = cursor.deserialize_current()?;
            sessions.push(Self::doc_to_session(&doc)?);
        }
        Ok(sessions)
    }
    async fn delete_session(&self, session_id: &str) -> Result<()> {
        let result = self
            .sessions
            .delete_one(doc! { "_id": session_id })
            .await?;

        if result.deleted_count == 0 {
            return Err(anyhow::anyhow!("Session not found"));
        }

        self.messages
            .delete_many(doc! { "session_id": session_id })
            .await?;

        Ok(())
    }

    async fn get_insights(&self) -> Result<SessionInsights> {
        let pipeline = vec![doc! {
            "$group": {
                "_id": Bson::Null,
                "total_sessions": { "$sum": 1 },
                "total_tokens": {
                    "$sum": {
                        "$ifNull": [
                            "$accumulated_total_tokens",
                            { "$ifNull": ["$total_tokens", 0] }
                        ]
                    }
                }
            }
        }];

        let mut cursor = self.sessions.aggregate(pipeline).await?;
        if cursor.advance().await? {
            let doc = cursor.deserialize_current()?;
            Ok(SessionInsights {
                total_sessions: doc.get_i32("total_sessions").unwrap_or(0) as usize,
                total_tokens: doc.get_i64("total_tokens").unwrap_or(0),
            })
        } else {
            Ok(SessionInsights {
                total_sessions: 0,
                total_tokens: 0,
            })
        }
    }

    async fn export_session(&self, id: &str) -> Result<String> {
        let session = self.get_session(id, true).await?;
        serde_json::to_string_pretty(&session).map_err(Into::into)
    }

    async fn import_session(&self, json: &str) -> Result<Session> {
        let import: Session = serde_json::from_str(json)?;

        let session = self
            .create_session(
                import.working_dir.clone(),
                import.name.clone(),
                import.session_type,
            )
            .await?;

        let mut update = SessionUpdate {
            session_id: session.id.clone(),
            extension_data: Some(import.extension_data),
            total_tokens: Some(import.total_tokens),
            input_tokens: Some(import.input_tokens),
            output_tokens: Some(import.output_tokens),
            accumulated_total_tokens: Some(import.accumulated_total_tokens),
            accumulated_input_tokens: Some(import.accumulated_input_tokens),
            accumulated_output_tokens: Some(import.accumulated_output_tokens),
            schedule_id: Some(import.schedule_id),
            recipe: Some(import.recipe),
            user_recipe_values: Some(import.user_recipe_values),
            ..Default::default()
        };

        if import.user_set_name {
            let name = import.name.trim().to_string();
            if !name.is_empty() {
                update.name = Some(name);
                update.user_set_name = Some(true);
            }
        }

        self.apply_update(update).await?;

        if let Some(conversation) = import.conversation {
            self.replace_conversation(&session.id, &conversation)
                .await?;
        }

        self.get_session(&session.id, true).await
    }
    async fn copy_session(&self, session_id: &str, new_name: String) -> Result<Session> {
        let original = self.get_session(session_id, true).await?;

        let new_session = self
            .create_session(
                original.working_dir.clone(),
                new_name,
                original.session_type,
            )
            .await?;

        let mut update = SessionUpdate {
            session_id: new_session.id.clone(),
            extension_data: Some(original.extension_data),
            schedule_id: Some(original.schedule_id),
            recipe: Some(original.recipe),
            user_recipe_values: Some(original.user_recipe_values),
            ..Default::default()
        };

        if let Some(provider_name) = original.provider_name {
            update.provider_name = Some(Some(provider_name));
        }
        if let Some(model_config) = original.model_config {
            update.model_config = Some(Some(model_config));
        }

        self.apply_update(update).await?;

        if let Some(conversation) = original.conversation {
            self.replace_conversation(&new_session.id, &conversation)
                .await?;
        }

        self.get_session(&new_session.id, true).await
    }

    async fn truncate_conversation(&self, session_id: &str, timestamp: i64) -> Result<()> {
        self.messages
            .delete_many(doc! {
                "session_id": session_id,
                "created_timestamp": { "$gte": timestamp }
            })
            .await?;
        Ok(())
    }

    async fn search_chat_history(
        &self,
        query: &str,
        limit: Option<usize>,
        after_date: Option<DateTime<Utc>>,
        before_date: Option<DateTime<Utc>>,
        exclude_session_id: Option<String>,
    ) -> Result<ChatRecallResults> {
        let keywords: Vec<&str> = query.split_whitespace().collect();
        if keywords.is_empty() {
            return Ok(ChatRecallResults {
                results: vec![],
                total_matches: 0,
            });
        }

        let limit = limit.unwrap_or(10);

        // Build regex pattern for keyword matching
        let regex_pattern = keywords
            .iter()
            .map(|k| regex::escape(k))
            .collect::<Vec<_>>()
            .join("|");

        let mut filter = doc! {
            "content_json": { "$regex": &regex_pattern, "$options": "i" }
        };

        if let Some(exclude) = &exclude_session_id {
            filter.insert("session_id", doc! { "$ne": exclude });
        }

        let opts = FindOptions::builder()
            .sort(doc! { "timestamp": -1 })
            .build();

        let mut cursor = self.messages.find(filter).with_options(opts).await?;

        let mut session_messages: HashMap<String, Vec<(String, String, DateTime<Utc>)>> =
            HashMap::new();

        while cursor.advance().await? {
            let doc = cursor.deserialize_current()?;
            let session_id = doc.get_str("session_id").unwrap_or_default().to_string();
            let role = doc.get_str("role").unwrap_or_default().to_string();
            let content_json = doc.get_str("content_json").unwrap_or_default().to_string();
            let ts = doc
                .get_datetime("timestamp")
                .map(|d| Self::bson_to_chrono(d))
                .unwrap_or_default();

            // Apply date filters
            if let Some(after) = after_date {
                if ts < after {
                    continue;
                }
            }
            if let Some(before) = before_date {
                if ts > before {
                    continue;
                }
            }

            session_messages
                .entry(session_id)
                .or_default()
                .push((role, content_json, ts));
        }

        let mut results = Vec::new();
        for (session_id, msgs) in session_messages {
            let session_doc = self.sessions.find_one(doc! { "_id": &session_id }).await?;
            let (description, working_dir) = match &session_doc {
                Some(d) => (
                    d.get_str("name").unwrap_or_default().to_string(),
                    d.get_str("working_dir").unwrap_or_default().to_string(),
                ),
                None => continue,
            };

            let total_messages = self
                .messages
                .count_documents(doc! { "session_id": &session_id })
                .await? as usize;

            let messages: Vec<ChatRecallMessage> = msgs
                .iter()
                .map(|(role, content_json, ts)| {
                    let content = serde_json::from_str::<Vec<crate::conversation::message::MessageContent>>(content_json)
                        .ok()
                        .map(|contents| {
                            contents
                                .iter()
                                .filter_map(|c| {
                                    if let crate::conversation::message::MessageContent::Text(t) = c {
                                        Some(t.text.clone())
                                    } else {
                                        None
                                    }
                                })
                                .collect::<Vec<_>>()
                                .join("\n")
                        })
                        .unwrap_or_default();

                    ChatRecallMessage {
                        role: role.clone(),
                        content,
                        timestamp: *ts,
                    }
                })
                .collect();

            let last_activity = messages
                .iter()
                .map(|m| m.timestamp)
                .max()
                .unwrap_or_else(chrono::Utc::now);

            results.push(ChatRecallResult {
                session_id,
                session_description: description,
                session_working_dir: working_dir,
                last_activity,
                total_messages_in_session: total_messages,
                messages,
            });
        }

        results.sort_by(|a, b| b.last_activity.cmp(&a.last_activity));
        results.truncate(limit);

        let total_matches = results.iter().map(|r| r.messages.len()).sum();
        Ok(ChatRecallResults {
            results,
            total_matches,
        })
    }

    async fn update_message_metadata(
        &self,
        session_id: &str,
        message_id: &str,
        metadata_json: String,
    ) -> Result<()> {
        self.messages
            .update_one(
                doc! { "message_id": message_id, "session_id": session_id },
                doc! { "$set": { "metadata_json": &metadata_json } },
            )
            .await?;
        Ok(())
    }

    async fn get_conversation(&self, session_id: &str) -> Result<Conversation> {
        let opts = FindOptions::builder()
            .sort(doc! { "timestamp": 1 })
            .build();

        let mut cursor = self
            .messages
            .find(doc! { "session_id": session_id })
            .with_options(opts)
            .await?;

        let mut messages = Vec::new();
        while cursor.advance().await? {
            let doc = cursor.deserialize_current()?;
            let role_str = doc.get_str("role").unwrap_or_default();
            let role = match role_str {
                "user" => Role::User,
                "assistant" => Role::Assistant,
                _ => continue,
            };

            let content_json = doc.get_str("content_json").unwrap_or_default();
            let content = serde_json::from_str(content_json)?;

            let created_timestamp = doc.get_i64("created_timestamp").unwrap_or(0);

            let metadata = doc
                .get_str("metadata_json")
                .ok()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();

            let message_id = doc.get_str("message_id").ok().map(|s| s.to_string());

            let mut message = Message::new(role, created_timestamp, content);
            message.metadata = metadata;
            if let Some(id) = message_id {
                message = message.with_id(id);
            }
            messages.push(message);
        }

        Ok(Conversation::new_unvalidated(messages))
    }
}