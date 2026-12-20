//! Environment configuration. Secrets (the database URL, provider API keys,
//! caller tokens) are wrapped in `Secret`; `Debug` never prints them.

use std::time::Duration;

use thiserror::Error;

use crate::domain::error_class::ApiStyle;
use crate::domain::route::Route;
use crate::domain::rules::Priority;
use crate::infrastructure::postgres::queue::WorkerLimits;
use crate::interface::grpc::service::Caller;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("invalid {0}")]
    Invalid(&'static str),
    #[error("missing {0}")]
    Missing(&'static str),
}

#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Secret {
        Secret(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

/// What serves one route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProviderConfig {
    /// The scriptable echo provider; for demos and tests.
    Mock,
    Http {
        base_url: String,
        style: ApiStyle,
        api_key: Secret,
        /// Version header value of the `messages` style; empty = default.
        api_version: String,
    },
}

#[derive(Clone, Debug)]
pub struct Config {
    pub listen_host: String,
    pub health_port: u16,
    pub grpc_port: u16,
    pub json_logs: bool,
    pub database_url: Secret,
    pub pool_max: u32,
    /// Callers that may use the gRPC API, by bearer token.
    pub callers: Vec<CallerEntry>,
    /// A route without an entry has no provider: its steps are skipped as an
    /// outage.
    pub providers: Vec<(Route, ProviderConfig)>,
    /// Hosts image URLs may point at.
    pub image_hosts: Vec<String>,
    /// Applies `seed/demo.sql` at start-up (a demo deployment only).
    pub demo_seed: bool,
    pub workers: WorkerLimits,
    pub config_refresh: Duration,
    pub sweep_period: Duration,
    pub gauge_period: Duration,
}

#[derive(Clone, Debug)]
pub struct CallerEntry {
    pub name: String,
    pub token: Secret,
    pub admin: bool,
}

impl CallerEntry {
    pub fn to_caller(&self) -> Caller {
        Caller::new(&self.name, self.token.expose(), self.admin)
    }
}

struct Env<F: Fn(&str) -> Option<String>>(F);

impl<F: Fn(&str) -> Option<String>> Env<F> {
    fn get(&self, key: &str) -> Option<String> {
        (self.0)(key).filter(|value| !value.trim().is_empty())
    }

    fn text(&self, key: &str, default: &str) -> String {
        self.get(key).unwrap_or_else(|| default.to_owned())
    }

    fn required(&self, key: &'static str) -> Result<String, ConfigError> {
        self.get(key).ok_or(ConfigError::Missing(key))
    }

    fn number<T: std::str::FromStr>(
        &self,
        key: &'static str,
        default: T,
    ) -> Result<T, ConfigError> {
        match self.get(key) {
            Some(raw) => raw.trim().parse().map_err(|_| ConfigError::Invalid(key)),
            None => Ok(default),
        }
    }

    fn port(&self, key: &'static str, default: u16) -> Result<u16, ConfigError> {
        let port = self.number(key, default)?;
        if port == 0 {
            return Err(ConfigError::Invalid(key));
        }
        Ok(port)
    }

    fn flag(&self, key: &str) -> bool {
        matches!(self.get(key).as_deref(), Some("1" | "true" | "yes"))
    }
}

/// `name=token` pairs, comma separated. An `admin:` prefix on the name marks
/// an admin caller (`admin:ops=token`).
fn parse_callers(raw: &str) -> Result<Vec<CallerEntry>, ConfigError> {
    let mut callers: Vec<CallerEntry> = Vec::new();
    for pair in raw.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let (name, token) = pair
            .split_once('=')
            .ok_or(ConfigError::Invalid("CALLER_TOKENS"))?;
        let (name, admin) = match name.trim().strip_prefix("admin:") {
            Some(name) => (name, true),
            None => (name.trim(), false),
        };
        let valid_name = !name.is_empty()
            && name.len() <= 100
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
        if !valid_name || token.trim().len() < 16 || callers.iter().any(|c| c.name == name) {
            return Err(ConfigError::Invalid("CALLER_TOKENS"));
        }
        callers.push(CallerEntry {
            name: name.to_owned(),
            token: Secret::new(token.trim()),
            admin,
        });
    }
    Ok(callers)
}

fn provider_of(
    env: &Env<impl Fn(&str) -> Option<String>>,
    route: Route,
    demo: bool,
) -> Result<Option<ProviderConfig>, ConfigError> {
    let (kind_key, url_key, key_key, version_key) = match route {
        Route::Primary => (
            "PRIMARY_PROVIDER",
            "PRIMARY_BASE_URL",
            "PRIMARY_API_KEY",
            "PRIMARY_API_VERSION",
        ),
        Route::Secondary => (
            "SECONDARY_PROVIDER",
            "SECONDARY_BASE_URL",
            "SECONDARY_API_KEY",
            "SECONDARY_API_VERSION",
        ),
        Route::Local => (
            "LOCAL_PROVIDER",
            "LOCAL_BASE_URL",
            "LOCAL_API_KEY",
            "LOCAL_API_VERSION",
        ),
    };
    let default = if demo { "mock" } else { "none" };
    match env.text(kind_key, default).as_str() {
        "none" => Ok(None),
        "mock" => Ok(Some(ProviderConfig::Mock)),
        kind @ ("messages" | "chat") => {
            let style = if kind == "messages" {
                ApiStyle::Messages
            } else {
                ApiStyle::ChatCompletions
            };
            Ok(Some(ProviderConfig::Http {
                base_url: env.required(url_key)?,
                style,
                api_key: Secret::new(env.required(key_key)?),
                api_version: env.text(version_key, ""),
            }))
        }
        _ => Err(ConfigError::Invalid(kind_key)),
    }
}

impl Config {
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Config, ConfigError> {
        let env = Env(lookup);
        let pool_max = env.number("DB_POOL_MAX", 8u32)?;
        if pool_max == 0 {
            return Err(ConfigError::Invalid("DB_POOL_MAX"));
        }
        let demo = env.flag("DEMO_MODE");
        let callers = parse_callers(&env.required("CALLER_TOKENS")?)?;
        if callers.is_empty() {
            return Err(ConfigError::Invalid("CALLER_TOKENS"));
        }
        let mut providers = Vec::new();
        for route in Route::ALL {
            if let Some(provider) = provider_of(&env, route, demo)? {
                providers.push((route, provider));
            }
        }
        let image_hosts: Vec<String> = env
            .text("IMAGE_HOST_ALLOWLIST", "cdn.example.com")
            .split(',')
            .map(|host| host.trim().to_ascii_lowercase())
            .filter(|host| !host.is_empty())
            .collect();
        if image_hosts.is_empty() {
            return Err(ConfigError::Invalid("IMAGE_HOST_ALLOWLIST"));
        }
        let mut workers = WorkerLimits::default();
        for (priority, key) in [
            (Priority::Interactive, "PREFETCH_INTERACTIVE"),
            (Priority::Standard, "PREFETCH_STANDARD"),
            (Priority::Background, "PREFETCH_BACKGROUND"),
            (Priority::Bulk, "PREFETCH_BULK"),
        ] {
            let default = workers.prefetch[&priority];
            let value: usize = env.number(key, default)?;
            if value == 0 {
                return Err(ConfigError::Invalid(key));
            }
            workers.prefetch.insert(priority, value);
        }
        workers.max_deliveries = env.number("JOB_MAX_DELIVERIES", workers.max_deliveries)?;
        if workers.max_deliveries == 0 {
            return Err(ConfigError::Invalid("JOB_MAX_DELIVERIES"));
        }
        workers.visibility = Duration::from_secs(env.number("JOB_VISIBILITY_SECS", 90u64)?.max(5));
        workers.poll_interval = Duration::from_millis(env.number("JOB_POLL_MS", 250u64)?.max(20));
        Ok(Config {
            listen_host: env.text("LISTEN_HOST", "127.0.0.1"),
            health_port: env.port("HEALTH_PORT", 9090)?,
            grpc_port: env.port("GRPC_PORT", 50051)?,
            json_logs: env.get("LOG_FORMAT").as_deref() == Some("json"),
            database_url: Secret::new(env.required("DATABASE_URL")?),
            pool_max,
            callers,
            providers,
            image_hosts,
            demo_seed: demo || env.flag("APPLY_DEMO_SEED"),
            workers,
            config_refresh: Duration::from_secs(env.number("CONFIG_REFRESH_SECS", 5u64)?.max(1)),
            sweep_period: Duration::from_secs(env.number("SWEEP_PERIOD_SECS", 300u64)?.max(10)),
            gauge_period: Duration::from_secs(env.number("GAUGE_PERIOD_SECS", 60u64)?.max(5)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |key| map.get(key).cloned()
    }

    const BASE: [(&str, &str); 2] = [
        ("DATABASE_URL", "postgres://u:db-secret@localhost/gw"),
        (
            "CALLER_TOKENS",
            "app=0123456789abcdef,admin:ops=fedcba9876543210",
        ),
    ];

    #[test]
    fn defaults_apply_with_the_required_values() {
        let config = Config::from_lookup(lookup(&BASE)).unwrap();
        assert_eq!(config.health_port, 9090);
        assert_eq!(config.grpc_port, 50051);
        assert_eq!(config.listen_host, "127.0.0.1");
        assert!(config.providers.is_empty());
        assert_eq!(config.callers.len(), 2);
        assert!(config.callers[1].admin);
        assert_eq!(config.workers.prefetch[&Priority::Bulk], 2);
        assert_eq!(config.image_hosts, vec!["cdn.example.com".to_owned()]);
        assert!(!config.demo_seed);
    }

    #[test]
    fn secrets_are_never_printed() {
        let config = Config::from_lookup(lookup(&BASE)).unwrap();
        let printed = format!("{config:?}");
        assert!(!printed.contains("db-secret"));
        assert!(!printed.contains("0123456789abcdef"));
    }

    #[test]
    fn the_database_url_and_the_callers_are_required() {
        assert_eq!(
            Config::from_lookup(lookup(&[("CALLER_TOKENS", "app=0123456789abcdef")])).unwrap_err(),
            ConfigError::Missing("DATABASE_URL")
        );
        assert_eq!(
            Config::from_lookup(lookup(&[("DATABASE_URL", "postgres://x")])).unwrap_err(),
            ConfigError::Missing("CALLER_TOKENS")
        );
    }

    #[test]
    fn weak_or_duplicate_tokens_are_refused() {
        for bad in [
            "app=short",
            "app=0123456789abcdef,app=fedcba9876543210",
            "app",
        ] {
            assert_eq!(
                parse_callers(bad).unwrap_err(),
                ConfigError::Invalid("CALLER_TOKENS"),
                "{bad}"
            );
        }
    }

    #[test]
    fn demo_mode_binds_the_mock_to_every_route() {
        let config = Config::from_lookup(lookup(&[
            ("DATABASE_URL", "postgres://x"),
            ("DEMO_MODE", "1"),
            ("CALLER_TOKENS", "demo=demo-token-0123456789"),
        ]))
        .unwrap();
        assert_eq!(config.providers.len(), 3);
        assert!(config.demo_seed);
    }

    #[test]
    fn an_http_provider_needs_its_url_and_key() {
        let mut pairs = BASE.to_vec();
        pairs.push(("PRIMARY_PROVIDER", "messages"));
        assert_eq!(
            Config::from_lookup(lookup(&pairs)).unwrap_err(),
            ConfigError::Missing("PRIMARY_BASE_URL")
        );
        pairs.push(("PRIMARY_BASE_URL", "https://api.example.com"));
        pairs.push(("PRIMARY_API_KEY", "key"));
        let config = Config::from_lookup(lookup(&pairs)).unwrap();
        assert_eq!(config.providers.len(), 1);
        match &config.providers[0].1 {
            ProviderConfig::Http { api_version, .. } => assert!(api_version.is_empty()),
            other => panic!("unexpected provider {other:?}"),
        }
        pairs.push(("PRIMARY_API_VERSION", "2024-01-01"));
        let config = Config::from_lookup(lookup(&pairs)).unwrap();
        match &config.providers[0].1 {
            ProviderConfig::Http { api_version, .. } => assert_eq!(api_version, "2024-01-01"),
            other => panic!("unexpected provider {other:?}"),
        }
    }

    #[test]
    fn bad_values_are_refused() {
        let mut pairs = BASE.to_vec();
        pairs.push(("HEALTH_PORT", "x"));
        assert_eq!(
            Config::from_lookup(lookup(&pairs)).unwrap_err(),
            ConfigError::Invalid("HEALTH_PORT")
        );
        let mut pairs = BASE.to_vec();
        pairs.push(("PREFETCH_BULK", "0"));
        assert_eq!(
            Config::from_lookup(lookup(&pairs)).unwrap_err(),
            ConfigError::Invalid("PREFETCH_BULK")
        );
    }
}
