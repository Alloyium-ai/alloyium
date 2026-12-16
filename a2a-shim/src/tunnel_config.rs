//! Private IPC from the package's enrolled DB -> signed Redis config consumer.
use crate::{config::Config, ctrl::CtrlProto};
use serde::Deserialize;
use std::{
    fs::{self, OpenOptions},
    io::{self, Read},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TunnelConfig {
    pub schema: String,
    pub revision: u64,
    pub valid_until_ms: u64,
    pub config: Config,
    pub proto: CtrlProto,
    pub limits: TunnelLimits,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TunnelLimits {
    pub poll_ms: u64,
    pub stdin_queue: usize,
    pub uds_queue: usize,
    pub max_pending: usize,
    pub max_message_bytes: usize,
    pub max_header_bytes: usize,
    pub reconnect_attempts: u32,
}
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
impl TunnelConfig {
    pub fn load(path: &str, floor: u64) -> io::Result<Self> {
        let parent = Path::new(path).parent().ok_or_else(invalid)?;
        if fs::canonicalize(parent)? != parent {
            return Err(invalid());
        }
        // 0600 and 0700 are Unix private IPC permissions, not operational limits.
        // O_NOFOLLOW=0400000 is the Linux kernel ABI flag for a non-symlink leaf.
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(0o400000)
            .open(path)?;
        let stat = file.metadata()?;
        let parent_stat = fs::metadata(parent)?;
        if !stat.is_file()
            || stat.mode() & 0o077 != 0
            || parent_stat.mode() & 0o077 != 0
            || stat.uid() != parent_stat.uid()
        {
            return Err(invalid());
        }
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let value: Self = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        value.validate(floor)?;
        Ok(value)
    }
    pub fn validate(&self, floor: u64) -> io::Result<()> {
        let cfg = &self.config;
        let timers = [
            cfg.hello_timeout_ms,
            cfg.request_timeout_ms,
            cfg.mcp_request_timeout_ms,
            cfg.connect_timeout_ms,
            cfg.reconnect_min_ms,
            cfg.reconnect_max_ms,
            cfg.ping_interval_ms,
            cfg.inbox_wait_grace_ms,
            cfg.inbox_wait_max_ms,
            self.limits.poll_ms,
        ];
        // JS timers in the bridge and the frozen UDS frame size are representation
        // invariants, not fleet ceilings. Operational bounds come from live config.
        if self.schema != "alloyium.mcp.tunnel.shim-capsule.v1"
            || self.revision == 0
            || self.revision < floor
            || self.valid_until_ms <= now_ms()
            || timers.iter().any(|ms| *ms == 0 || *ms > i32::MAX as u64)
            || cfg.reconnect_min_ms > cfg.reconnect_max_ms
            || cfg.sig_alg != "ed25519"
            || !cfg.tool_only
            || cfg.inbox_db_path.is_some()
            || cfg.deployment_id.as_ref().is_none_or(String::is_empty)
            || cfg.bus_id.as_ref().is_none_or(String::is_empty)
            || cfg.host_id.as_ref().is_none_or(String::is_empty)
            || cfg.agent_id.is_empty()
            || cfg.agent_id.len() > 64
            || !cfg
                .agent_id
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
            || !Path::new(&cfg.core_sock).is_absolute()
            || !Path::new(&cfg.signing_key_path).is_absolute()
            || [
                self.limits.stdin_queue,
                self.limits.uds_queue,
                self.limits.max_pending,
                self.limits.max_message_bytes,
                self.limits.max_header_bytes,
            ]
            .contains(&0)
            || self.limits.max_message_bytes > crate::framing::MAX_FRAME - 1
        {
            return Err(invalid());
        }
        Ok(())
    }
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, "tunnel_config_invalid")
}
