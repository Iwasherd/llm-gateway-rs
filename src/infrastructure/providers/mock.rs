//! A scriptable provider for tests and for the demo mode.
//!
//! Without a script it echoes: the answer names the model and quotes the
//! start of the prompt, usage is derived from the text lengths. A script is a
//! queue of replies consumed one per call; when it runs dry the default
//! reply is used.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;

use crate::application::ports::{
    AttemptCall, Provider, ProviderFailure, ProviderResult, ProviderSuccess,
};
use crate::domain::error_class::ErrorClass;
use crate::domain::request::Usage;

/// What one call does.
#[derive(Clone, Debug)]
pub enum Reply {
    /// Echo the prompt (the default).
    Echo,
    /// A fixed answer text with usage derived from the text lengths.
    Answer(String),
    /// A full answer with explicit usage and an optional reported cost.
    Full {
        text: String,
        usage: Usage,
        cost_micro_usd: Option<u64>,
        stop_reason: Option<String>,
        stop_class: Option<ErrorClass>,
    },
    /// The provider answered with a failure.
    Fail {
        class: ErrorClass,
        retry_after_ms: u64,
    },
    /// Refused before any provider call: nothing was billed.
    Refuse(ErrorClass),
    /// No answer: the outcome is unknown (a timeout, a reset connection).
    Lose(ErrorClass),
    /// Never returns; the gateway's timeout or a cancel ends the call.
    Hang,
}

#[derive(Debug)]
pub struct MockProvider {
    script: Mutex<VecDeque<(Duration, Reply)>>,
    default: Mutex<Reply>,
    delay: Mutex<Duration>,
    calls: AtomicU64,
    seen: Mutex<Vec<AttemptCall>>,
}

impl Default for MockProvider {
    fn default() -> Self {
        MockProvider {
            script: Mutex::new(VecDeque::new()),
            default: Mutex::new(Reply::Echo),
            delay: Mutex::new(Duration::ZERO),
            calls: AtomicU64::new(0),
            seen: Mutex::new(Vec::new()),
        }
    }
}

impl MockProvider {
    pub fn new() -> MockProvider {
        MockProvider::default()
    }

    /// Every call without a scripted reply gets `reply`.
    pub fn always(reply: Reply) -> MockProvider {
        let provider = MockProvider::default();
        *provider.default.lock().expect("mock lock") = reply;
        provider
    }

    /// Queues one reply for the next call without a reply of its own.
    pub fn push(&self, reply: Reply) -> &Self {
        self.push_after(Duration::ZERO, reply)
    }

    /// Like `push`, the reply arrives after `delay`.
    pub fn push_after(&self, delay: Duration, reply: Reply) -> &Self {
        self.script
            .lock()
            .expect("mock lock")
            .push_back((delay, reply));
        self
    }

    /// Latency added to every unscripted call.
    pub fn set_delay(&self, delay: Duration) {
        *self.delay.lock().expect("mock lock") = delay;
    }

    /// Replaces the reply of unscripted calls.
    pub fn set_default(&self, reply: Reply) {
        *self.default.lock().expect("mock lock") = reply;
    }

    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }

    /// The calls received so far, oldest first.
    pub fn seen(&self) -> Vec<AttemptCall> {
        self.seen.lock().expect("mock lock").clone()
    }
}

fn tokens(text: &str) -> u64 {
    (text.chars().count() as u64).div_ceil(4).max(1)
}

fn prompt_text(call: &AttemptCall) -> String {
    call.input
        .parts
        .iter()
        .map(|part| part.text.as_str())
        .collect::<Vec<_>>()
        .join(" ")
}

fn success(call: &AttemptCall, text: String) -> ProviderSuccess {
    let usage = Usage {
        reported: true,
        input_tokens: tokens(&call.input.system) + tokens(&prompt_text(call)),
        output_tokens: tokens(&text),
        ..Usage::default()
    };
    ProviderSuccess {
        answer_text: text,
        usage,
        served_model: call.step.model.clone(),
        latency_ms: 0,
        cost_micro_usd: None,
        stop_reason: Some("end_turn".into()),
        stop_class: None,
    }
}

#[async_trait]
impl Provider for MockProvider {
    async fn complete(&self, call: &AttemptCall) -> ProviderResult {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.seen.lock().expect("mock lock").push(call.clone());
        let scripted = self.script.lock().expect("mock lock").pop_front();
        let (delay, reply) = match scripted {
            Some(entry) => entry,
            None => (
                *self.delay.lock().expect("mock lock"),
                self.default.lock().expect("mock lock").clone(),
            ),
        };
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        match reply {
            Reply::Echo => {
                let quote: String = prompt_text(call).chars().take(60).collect();
                Ok(success(call, format!("[{}] {quote}", call.step.model)))
            }
            Reply::Answer(text) => Ok(success(call, text)),
            Reply::Full {
                text,
                usage,
                cost_micro_usd,
                stop_reason,
                stop_class,
            } => Ok(ProviderSuccess {
                answer_text: text,
                usage,
                served_model: call.step.model.clone(),
                latency_ms: 0,
                cost_micro_usd,
                stop_reason,
                stop_class,
            }),
            Reply::Fail {
                class,
                retry_after_ms,
            } => Err(ProviderFailure::answered(class, retry_after_ms)),
            Reply::Refuse(class) => Err(ProviderFailure::not_called(class)),
            Reply::Lose(class) => Err(ProviderFailure::lost(class)),
            Reply::Hang => std::future::pending().await,
        }
    }
}
