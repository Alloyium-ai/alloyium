//! Request correlation and drain ownership are independent of client deadlines.
use serde_json::Value;
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

struct Pending {
    started: Instant,
    method: String,
    answered: bool,
    response_received: bool,
    work_active: bool,
}

#[derive(Default)]
pub struct Requests {
    pending: HashMap<String, Pending>,
}

impl Requests {
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn admit(&mut self, id: &Value, method: &str, maximum: usize) -> Result<(), &'static str> {
        if !(id.is_string() || id.is_number()) {
            return Err("tunnel_request_id_invalid");
        }
        let key = id.to_string();
        if self.pending.contains_key(&key) {
            return Err("tunnel_request_pending");
        }
        if self.pending.len() >= maximum {
            return Err("tunnel_capacity_unavailable");
        }
        self.pending.insert(
            key,
            Pending {
                started: Instant::now(),
                method: method.to_owned(),
                answered: false,
                response_received: false,
                work_active: false,
            },
        );
        Ok(())
    }

    /// A core response may finish client delivery while downstream work still owns the drain.
    pub fn response(&mut self, id: &Value) -> Option<(String, bool)> {
        let key = id.to_string();
        let request = self.pending.get_mut(&key)?;
        request.response_received = true;
        let emit = !request.answered;
        request.answered = true;
        let method = request.method.clone();
        if !request.work_active {
            self.pending.remove(&key);
        }
        Some((method, emit))
    }

    /// Only the authenticated core sends these internal lifecycle notifications.
    pub fn work_state(&mut self, id: &Value, state: &str) -> Result<(), &'static str> {
        let key = id.to_string();
        let Some(request) = self.pending.get_mut(&key) else {
            return Ok(());
        };
        match state {
            "started" => request.work_active = true,
            "settled" => request.work_active = false,
            "cancelled" => {
                // The SDK suppresses this response. Work settlement still owns the drain.
                request.answered = true;
                request.response_received = true;
            }
            _ => return Err("tunnel_work_state_invalid"),
        }
        if request.response_received && !request.work_active {
            self.pending.remove(&key);
        }
        Ok(())
    }

    pub fn expire(&mut self, timeout: Duration) -> Vec<Value> {
        self.pending
            .iter_mut()
            .filter_map(|(key, request)| {
                if request.answered || request.started.elapsed() < timeout {
                    return None;
                }
                request.answered = true;
                serde_json::from_str(key).ok()
            })
            .collect()
    }

    pub fn unanswered(&self) -> Vec<Value> {
        self.pending
            .iter()
            .filter_map(|(key, request)| {
                if request.answered {
                    None
                } else {
                    serde_json::from_str(key).ok()
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn completed_initialize_id_can_name_an_ordinary_request() {
        let mut requests = Requests::default();
        requests.admit(&json!(1), "initialize", 1).unwrap();
        assert_eq!(
            requests.response(&json!(1)),
            Some(("initialize".into(), true))
        );
        requests.admit(&json!(1), "tools/list", 1).unwrap();
        assert_eq!(
            requests.response(&json!(1)),
            Some(("tools/list".into(), true))
        );
        assert!(requests.is_empty());
    }

    #[test]
    fn client_timeout_and_core_timeout_both_retain_work_ownership() {
        let mut requests = Requests::default();
        requests.admit(&json!(2), "tools/call", 1).unwrap();
        requests.work_state(&json!(2), "started").unwrap();
        assert_eq!(requests.expire(Duration::ZERO), vec![json!(2)]);
        assert!(requests.expire(Duration::ZERO).is_empty());
        assert_eq!(
            requests.response(&json!(2)),
            Some(("tools/call".into(), false))
        );
        assert!(!requests.is_empty());
        assert_eq!(
            requests.admit(&json!(3), "tools/list", 1),
            Err("tunnel_capacity_unavailable")
        );
        requests.work_state(&json!(2), "settled").unwrap();
        assert!(requests.is_empty());
    }

    #[test]
    fn cancelled_sdk_response_retains_active_work_until_settlement() {
        let mut requests = Requests::default();
        requests.admit(&json!(2), "tools/call", 1).unwrap();
        requests.work_state(&json!(2), "started").unwrap();
        requests.work_state(&json!(2), "cancelled").unwrap();
        assert!(!requests.is_empty());
        assert!(requests.expire(Duration::ZERO).is_empty());
        requests.work_state(&json!(2), "settled").unwrap();
        assert!(requests.is_empty());
        requests.admit(&json!(2), "tools/call", 1).unwrap();
        requests.work_state(&json!(2), "cancelled").unwrap();
        assert!(requests.is_empty());
    }
}
