use anyhow::Result;
use std::path::Path;

#[derive(Debug, Clone)]
pub struct Config {
    pub provider_base_url: String,
    pub api_key: String,
    pub model: String,
    pub embedding_base_url: Option<String>,
    pub embedding_model: Option<String>,
    /// Optional separate key for the embedding backend. When unset, the
    /// provider's `api_key` is reused — which only works if both endpoints
    /// share credentials (e.g. the same OpenAI account). Set this when the
    /// embedding provider is a different service.
    pub embedding_api_key: Option<String>,
    pub max_concurrency: usize,
    pub per_session_quota: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            provider_base_url: "https://api.openai.com/v1".into(),
            api_key: String::new(),
            model: "gpt-4o-mini".into(),
            embedding_base_url: None,
            embedding_model: None,
            embedding_api_key: None,
            max_concurrency: 4,
            per_session_quota: 2,
        }
    }
}

impl Config {
    pub fn load(dir: &Path) -> Result<Config> {
        let path = dir.join("config.toml");
        let mut cfg = Config::default();
        if path.exists() {
            let text = std::fs::read_to_string(&path)?;
            let parsed: toml::Value = text.parse()?;
            if let Some(p) = parsed.get("provider") {
                if let Some(v) = p.get("base_url").and_then(toml::Value::as_str) {
                    cfg.provider_base_url = v.into();
                }
                if let Some(v) = p.get("api_key").and_then(toml::Value::as_str) {
                    cfg.api_key = v.into();
                }
                if let Some(v) = p.get("model").and_then(toml::Value::as_str) {
                    cfg.model = v.into();
                }
            }
            if let Some(e) = parsed.get("embedding") {
                if let Some(v) = e.get("base_url").and_then(toml::Value::as_str) {
                    cfg.embedding_base_url = Some(v.into());
                }
                if let Some(v) = e.get("model").and_then(toml::Value::as_str) {
                    cfg.embedding_model = Some(v.into());
                }
                if let Some(v) = e.get("api_key").and_then(toml::Value::as_str) {
                    cfg.embedding_api_key = Some(v.into());
                }
            }
            if let Some(v) = parsed
                .get("max_concurrency")
                .and_then(toml::Value::as_integer)
            {
                cfg.max_concurrency = v as usize;
            }
            if let Some(v) = parsed
                .get("per_session_quota")
                .and_then(toml::Value::as_integer)
            {
                cfg.per_session_quota = v as usize;
            }
        }
        Ok(cfg)
    }
}
