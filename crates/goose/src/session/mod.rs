pub(crate) mod chat_history_search;
mod diagnostics;
pub mod extension_data;
mod legacy;
pub mod session_manager;
pub mod sqlite_storage;
pub mod storage_backend;

#[cfg(feature = "mongodb")]
pub mod mongo_storage;

pub use diagnostics::{generate_diagnostics, get_system_info, SystemInfo};
pub use extension_data::{EnabledExtensionsState, ExtensionData, ExtensionState, TodoState};
pub use session_manager::{
    Session, SessionInsights, SessionManager, SessionType, SessionUpdateBuilder,
};
pub use storage_backend::SessionStorageBackend;
