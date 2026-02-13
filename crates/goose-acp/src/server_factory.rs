use anyhow::Result;
use goose::providers::provider_registry::ProviderConstructor;
use goose::session::SessionManager;
use std::sync::Arc;
use tracing::info;

use crate::server::GooseAcpAgent;

pub struct AcpServerFactoryConfig {
    pub builtins: Vec<String>,
    pub data_dir: std::path::PathBuf,
    pub config_dir: std::path::PathBuf,
}

pub struct AcpServer {
    config: AcpServerFactoryConfig,
}

impl AcpServer {
    pub fn new(config: AcpServerFactoryConfig) -> Self {
        Self { config }
    }

    pub async fn create_agent(&self) -> Result<Arc<GooseAcpAgent>> {
        let config_path = self
            .config
            .config_dir
            .join(goose::config::base::CONFIG_YAML_NAME);
        let config = goose::config::Config::new(&config_path, "goose")?;

        let goose_mode = config
            .get_goose_mode()
            .unwrap_or(goose::config::GooseMode::Auto);
        let disable_session_naming = config.get_goose_disable_session_naming().unwrap_or(false);

        let session_manager = self.create_session_manager(&config).await?;

        let config_dir = self.config.config_dir.clone();
        let provider_factory: ProviderConstructor = Arc::new(move |model_config, extensions| {
            let config_dir = config_dir.clone();
            Box::pin(async move {
                let config_path = config_dir.join(goose::config::base::CONFIG_YAML_NAME);
                let config = goose::config::Config::new(&config_path, "goose")?;
                let provider_name = config
                    .get_goose_provider()
                    .map_err(|_| anyhow::anyhow!("No provider configured"))?;
                goose::providers::create(&provider_name, model_config, extensions).await
            })
        });
        let agent = GooseAcpAgent::new(
            provider_factory,
            self.config.builtins.clone(),
            session_manager,
            self.config.config_dir.clone(),
            goose_mode,
            disable_session_naming,
        )
        .await?;
        info!("Created new ACP agent");

        Ok(Arc::new(agent))
    }

    async fn create_session_manager(
        &self,
        config: &goose::config::Config,
    ) -> Result<SessionManager> {
        let storage_config = config
            .get_goose_session_storage()
            .unwrap_or_default();

        match storage_config.backend.as_str() {
            "mongodb" => {
                let uri = storage_config
                    .mongodb_uri
                    .as_deref()
                    .unwrap_or("mongodb://localhost:27017");
                let database = storage_config
                    .mongodb_database
                    .as_deref()
                    .unwrap_or("goose");

                info!(
                    "Using MongoDB session storage: {}/{}",
                    uri, database
                );

                let backend =
                    goose::session::mongo_storage::MongoSessionStorage::new(uri, database).await?;
                Ok(SessionManager::with_backend(Arc::new(backend)))
            }
            _ => {
                info!("Using SQLite session storage");
                Ok(SessionManager::new(self.config.data_dir.clone()))
            }
        }
    }
}
