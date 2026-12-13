//! Contract-coherence broker: serves [`seamlock_core::Directory`] to remote devices.
//!
//! The broker holds only the coherence state machine. It does no git, holds no
//! repo, sees no files beyond its append-only state log. Devices compute symbol
//! changes locally and send them as events.
//!
//! Wire format matches the seamlock daemon: one JSON request per connection
//! (`{"agent": ..., "event": ..., "input": ..., "token": ...}`), one JSON
//! response (`{"stdout": ..., "exit_code": ...}`). Bearer token via
//! `SEAMLOCK_AUTH_TOKEN`.

use anyhow::{Context, Result};
use seamlock_core::{AgentId, Directory, Notice, SymbolChange, SymbolId, UseSite};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};

/// State lines kept before the log is compacted on load.
const COMPACT_LINES: usize = 1000;

/// The broker: the coherence directory plus an outbox of undelivered notices.
///
/// The outbox is ephemeral and lost on restart; the directory is durable.
pub struct Broker {
    dir: Directory,
    outbox: BTreeMap<AgentId, Vec<Notice>>,
    state_path: Option<PathBuf>,
}

impl Default for Broker {
    fn default() -> Self {
        Self {
            dir: Directory::new(),
            outbox: BTreeMap::new(),
            state_path: None,
        }
    }
}

impl Broker {
    /// Load the last directory snapshot from `path`. Missing or unreadable
    /// files start fresh. A bloated log is compacted on load.
    pub fn load(path: &Path) -> Result<Self> {
        let mut dir = Directory::new();
        let mut lines = 0usize;
        if let Ok(text) = std::fs::read_to_string(path) {
            for line in text.lines() {
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }
                lines += 1;
                if let Ok(d) = serde_json::from_str::<Directory>(line) {
                    dir = d;
                }
            }
        }
        if lines > COMPACT_LINES {
            let compact = serde_json::to_string(&dir)?;
            std::fs::write(path, format!("{compact}\n")).with_context(|| format!("compacting {}", path.display()))?;
        }
        Ok(Self {
            dir,
            outbox: BTreeMap::new(),
            state_path: Some(path.to_path_buf()),
        })
    }

    /// Append the current directory to the state log. Best-effort: a failing
    /// disk must not take the broker down.
    pub fn persist(&mut self) {
        let Some(path) = self.state_path.clone() else {
            return;
        };
        let Ok(line) = serde_json::to_string(&self.dir) else {
            return;
        };
        let write = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .and_then(|mut f| writeln!(f, "{line}"));
        if let Err(e) = write {
            eprintln!("seamlock-broker: state write failed: {e}");
        }
    }

    /// Handle one request. Returns the `stdout` payload of the response.
    pub fn handle(&mut self, agent: &str, event: &str, input: &Value) -> Value {
        let id = AgentId::new(agent);
        // Every request drains the agent's outbox: the pull delivery model.
        let mut notices = self.outbox.remove(&id).unwrap_or_default();
        let mut persisted = false;
        let resp = match event {
            "SessionStart" => {
                let task = input.get("task").and_then(Value::as_str).map(str::to_owned);
                self.dir.register_agent(&id, task);
                persisted = true;
                json!({ "notices": notices, "ok": true })
            }
            "Read" => {
                let symbols: Vec<String> =
                    serde_json::from_value(input.get("symbols").cloned().unwrap_or(Value::Null)).unwrap_or_default();
                let fresh = self.dir.observe_reads(&id, symbols.into_iter().map(SymbolId::new));
                notices.extend(self.route(&id, fresh));
                persisted = true;
                json!({ "notices": notices })
            }
            "Footprint" => {
                let changes: Vec<SymbolChange> =
                    serde_json::from_value(input.get("changes").cloned().unwrap_or(Value::Null)).unwrap_or_default();
                let uses: BTreeMap<SymbolId, Vec<UseSite>> =
                    serde_json::from_value(input.get("uses").cloned().unwrap_or(Value::Null)).unwrap_or_default();
                let fresh = self.dir.observe_footprint(&id, &changes, uses);
                notices.extend(self.route(&id, fresh));
                persisted = true;
                json!({ "notices": notices })
            }
            "Publish" => {
                let symbol = input.get("symbol").and_then(Value::as_str);
                let fresh = match symbol {
                    Some(s) => self.dir.publish(&id, &SymbolId::new(s)),
                    None => self.dir.publish_all(&id),
                };
                notices.extend(self.route(&id, fresh));
                persisted = true;
                json!({ "notices": notices })
            }
            "Negotiate" => {
                let symbol = input.get("symbol").and_then(Value::as_str).unwrap_or("");
                let proposal = input.get("proposal").and_then(Value::as_str).unwrap_or("");
                if let Some(n) = self.dir.negotiate(&id, &SymbolId::new(symbol), proposal.to_owned()) {
                    self.outbox.entry(n.to.clone()).or_default().push(n);
                }
                persisted = true;
                json!({ "notices": notices, "negotiated": true })
            }
            "Ack" => {
                let symbol = input.get("symbol").and_then(Value::as_str).unwrap_or("");
                self.dir.acknowledge(&id, &SymbolId::new(symbol));
                persisted = true;
                json!({ "notices": notices })
            }
            "Stop" => {
                let gate = self.dir.finish_gate(&id);
                let decision = if gate.is_open() { "ok" } else { "block" };
                json!({ "notices": notices, "decision": decision, "gate": gate })
            }
            "Release" => {
                self.dir.release(&id);
                persisted = true;
                json!({ "notices": notices })
            }
            "Status" => {
                json!({
                    "notices": notices,
                    "agents": self.dir.agents().count(),
                    "symbols": self.dir.symbol_count(),
                })
            }
            _ => json!({ "notices": notices }),
        };
        if persisted {
            self.persist();
        }
        resp
    }

    /// Split fresh notices: the caller's go back in the response, the rest
    /// wait in the outbox for their recipient's next request.
    fn route(&mut self, agent: &AgentId, fresh: Vec<Notice>) -> Vec<Notice> {
        let mut mine = Vec::new();
        for n in fresh {
            if &n.to == agent {
                mine.push(n);
            } else {
                self.outbox.entry(n.to.clone()).or_default().push(n);
            }
        }
        mine
    }
}

/// Serve broker requests until the process exits. Mirrors the seamlock
/// daemon's wire format, so `seamlock hook --addr` and `daemon_request`
/// clients work unchanged.
pub fn serve(listener: TcpListener, broker: std::sync::Arc<std::sync::Mutex<Broker>>, auth_token: Option<String>) {
    let token = std::sync::Arc::new(auth_token);
    for conn in listener.incoming() {
        let Ok(stream) = conn else { continue };
        let broker = broker.clone();
        let token = token.clone();
        std::thread::spawn(move || {
            let _ = serve_one(stream, &broker, token.as_deref());
        });
    }
}

/// Handle one connection: one request line in, one response line out.
pub fn serve_one(stream: TcpStream, broker: &std::sync::Mutex<Broker>, expected_token: Option<&str>) -> Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let req: Value = serde_json::from_str(&line)?;
    let mut w = stream;
    if let Some(expected) = expected_token {
        let provided = req.get("token").and_then(Value::as_str).unwrap_or("");
        if provided != expected {
            writeln!(
                w,
                "{}",
                json!({ "stdout": "{\"error\":\"unauthorized\"}", "exit_code": 1 })
            )?;
            return Ok(());
        }
    }
    let agent = req.get("agent").and_then(Value::as_str).unwrap_or("");
    let event = req.get("event").and_then(Value::as_str).unwrap_or("");
    let input = req.get("input").cloned().unwrap_or(Value::Null);
    let stdout = broker.lock().expect("broker lock").handle(agent, event, &input);
    writeln!(w, "{}", json!({ "stdout": stdout.to_string(), "exit_code": 0 }))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use seamlock_core::{ChangeKind, SymbolKind};
    use std::io::BufReader;
    use std::net::TcpStream;
    use std::sync::{Arc, Mutex};

    fn change(sym: &str, kind: ChangeKind, before: Option<&str>, after: Option<&str>) -> SymbolChange {
        SymbolChange {
            symbol: SymbolId::new(sym),
            symbol_kind: SymbolKind::Function,
            path: "x.py".into(),
            kind,
            before: before.map(|s| seamlock_core::Contract::new(s, s)),
            after: after.map(|s| seamlock_core::Contract::new(s, s)),
            compat: None,
        }
    }

    fn use_sites(sym: &str, path: &str, line: u32, from: &str, text: &str) -> BTreeMap<SymbolId, Vec<UseSite>> {
        BTreeMap::from([(
            SymbolId::new(sym),
            vec![UseSite {
                path: path.into(),
                line,
                from: SymbolId::new(from),
                text: text.into(),
                call: None,
            }],
        )])
    }

    fn footprint_input(changes: &[SymbolChange], uses: BTreeMap<SymbolId, Vec<UseSite>>) -> Value {
        json!({ "changes": changes, "uses": uses })
    }

    #[test]
    fn breaking_change_notifies_dependent_and_gates_its_finish() {
        let mut b = Broker::default();
        b.handle("a", "SessionStart", &json!({ "task": "rate-limit e-mail" }));
        b.handle("b", "SessionStart", &json!({ "task": "password reset" }));

        // B depends on send_email.
        let r = b.handle(
            "b",
            "Footprint",
            &footprint_input(
                &[change(
                    "auth.reset.request_reset",
                    ChangeKind::Added,
                    None,
                    Some("def request_reset(user)"),
                )],
                use_sites(
                    "notify.email.send_email",
                    "auth/reset.py",
                    4,
                    "auth.reset.request_reset",
                    "send_email(x)",
                ),
            ),
        );
        assert_eq!(r["notices"].as_array().map(Vec::len), Some(0));

        // A takes the contract lease: B gets a heads-up.
        b.handle(
            "a",
            "Footprint",
            &footprint_input(
                &[change(
                    "notify.email.send_email",
                    ChangeKind::ContractChanged,
                    Some("def send_email(to, body)"),
                    Some("def send_email(to, body, *, user_id)"),
                )],
                BTreeMap::new(),
            ),
        );
        let r = b.handle("b", "Status", &json!({}));
        assert_eq!(r["notices"].as_array().map(Vec::len), Some(1));

        // A publishes: B is stale and its finish gate blocks.
        b.handle("a", "Publish", &json!({ "symbol": "notify.email.send_email" }));
        let r = b.handle("b", "Stop", &json!({}));
        assert_eq!(r["decision"], "block");
        assert_eq!(r["notices"].as_array().map(Vec::len), Some(1));

        // B acknowledges the new contract: gate opens.
        b.handle("b", "Ack", &json!({ "symbol": "notify.email.send_email" }));
        let r = b.handle("b", "Stop", &json!({}));
        assert_eq!(r["decision"], "ok");
    }

    #[test]
    fn lease_contention_releases_when_owner_finishes() {
        let mut b = Broker::default();
        b.handle("a", "SessionStart", &json!({}));
        b.handle("b", "SessionStart", &json!({}));

        let c = |before: &str, after: &str| change("m.f", ChangeKind::ContractChanged, Some(before), Some(after));
        b.handle(
            "a",
            "Footprint",
            &footprint_input(&[c("def f(x)", "def f(x, y)")], BTreeMap::new()),
        );
        let r = b.handle(
            "b",
            "Footprint",
            &footprint_input(&[c("def f(x)", "def f(z)")], BTreeMap::new()),
        );
        assert_eq!(r["notices"].as_array().map(Vec::len), Some(1));

        let r = b.handle("b", "Stop", &json!({}));
        assert_eq!(r["decision"], "block");

        b.handle("a", "Release", &json!({}));
        let r = b.handle("b", "Stop", &json!({}));
        assert_eq!(r["decision"], "ok");
    }

    #[test]
    fn unknown_events_are_ignored_but_still_deliver_mail() {
        let mut b = Broker::default();
        b.handle("a", "SessionStart", &json!({}));
        b.handle("b", "SessionStart", &json!({}));
        // B depends on m.f, so A's breaking change queues B a heads-up.
        b.handle(
            "b",
            "Footprint",
            &footprint_input(
                &[change("m.g", ChangeKind::Added, None, Some("def g()"))],
                use_sites("m.f", "b.py", 3, "m.g", "f()"),
            ),
        );
        b.handle(
            "a",
            "Footprint",
            &footprint_input(
                &[change(
                    "m.f",
                    ChangeKind::ContractChanged,
                    Some("def f()"),
                    Some("def f(x)"),
                )],
                BTreeMap::new(),
            ),
        );
        // An unknown future event must still deliver B's queued mail.
        let r = b.handle("b", "FutureEvent", &json!({ "anything": 1 }));
        assert!(r["notices"].as_array().is_some_and(|a| !a.is_empty()));
    }

    #[test]
    fn state_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.jsonl");
        {
            let mut b = Broker::load(&path).unwrap();
            b.handle("a", "SessionStart", &json!({ "task": "t" }));
            b.handle(
                "a",
                "Footprint",
                &footprint_input(
                    &[change("m.f", ChangeKind::Added, None, Some("def f()"))],
                    BTreeMap::new(),
                ),
            );
        }
        let b = Broker::load(&path).unwrap();
        assert_eq!(b.dir.symbol_count(), 1);
        assert_eq!(b.dir.task_of(&AgentId::new("a")), Some("t"));
    }

    #[test]
    fn wire_types_round_trip_through_json() {
        let req = json!({
            "agent": "a",
            "event": "Footprint",
            "input": footprint_input(
                &[change("m.f", ChangeKind::BodyChanged, Some("def f()"), Some("def f()"))],
                use_sites("m.g", "y.py", 7, "m.f", "g()"),
            ),
        });
        let v: Value = serde_json::from_str(&req.to_string()).unwrap();
        let mut b = Broker::default();
        let resp = b.handle("a", v["event"].as_str().unwrap(), &v["input"]);
        assert!(resp["notices"].is_array());
    }

    #[test]
    fn token_auth_rejects_bad_credentials() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let broker = Arc::new(Mutex::new(Broker::default()));
        std::thread::spawn(move || serve(listener, broker, Some("sekrit".into())));

        // Wrong token.
        let mut s = TcpStream::connect(addr).unwrap();
        writeln!(
            s,
            "{}",
            json!({ "agent": "a", "event": "Status", "input": {}, "token": "nope" })
        )
        .unwrap();
        let mut line = String::new();
        BufReader::new(s).read_line(&mut line).unwrap();
        assert!(line.contains("unauthorized"), "{line}");

        // Right token.
        let mut s = TcpStream::connect(addr).unwrap();
        writeln!(
            s,
            "{}",
            json!({ "agent": "a", "event": "Status", "input": {}, "token": "sekrit" })
        )
        .unwrap();
        let mut line = String::new();
        BufReader::new(s).read_line(&mut line).unwrap();
        assert!(line.contains("\"exit_code\":0"), "{line}");
    }
}
