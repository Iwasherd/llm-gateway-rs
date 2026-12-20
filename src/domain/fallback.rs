//! Whether the chain moves on after a failed attempt (the policy table in
//! `proto/fixtures/error-classes.json`, `classes[].fallback`).

use super::error_class::{ErrorClass, FallbackRule};

/// What the chain remembers across attempts of one request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChainMemory {
    pub fell_back_on_invalid_output: bool,
    pub fell_back_on_invalid_request: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    TryNextStep,
    Stop,
}

/// Decides after a failure of class `class` and records the fallback.
pub fn after_failure(
    class: ErrorClass,
    rule_allows_invalid_output: bool,
    memory: &mut ChainMemory,
) -> Next {
    match class.fallback() {
        FallbackRule::Stop => Next::Stop,
        FallbackRule::NextStep => Next::TryNextStep,
        FallbackRule::Once => once(&mut memory.fell_back_on_invalid_request),
        FallbackRule::OnceIfRuleAllows if !rule_allows_invalid_output => Next::Stop,
        FallbackRule::OnceIfRuleAllows => once(&mut memory.fell_back_on_invalid_output),
    }
}

fn once(flag: &mut bool) -> Next {
    if *flag {
        Next::Stop
    } else {
        *flag = true;
        Next::TryNextStep
    }
}

/// Rebuilds the memory from the error classes of earlier attempts (a
/// redelivered job continues its chain).
pub fn memory_from(classes: impl IntoIterator<Item = ErrorClass>) -> ChainMemory {
    let mut memory = ChainMemory::default();
    for class in classes {
        match class {
            ErrorClass::InvalidOutput => memory.fell_back_on_invalid_output = true,
            ErrorClass::InvalidRequest => memory.fell_back_on_invalid_request = true,
            _ => {}
        }
    }
    memory
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refusal_and_cancel_never_fall_back() {
        let mut memory = ChainMemory::default();
        assert_eq!(
            after_failure(ErrorClass::Refusal, true, &mut memory),
            Next::Stop
        );
        assert_eq!(
            after_failure(ErrorClass::Cancelled, true, &mut memory),
            Next::Stop
        );
    }

    #[test]
    fn availability_failures_always_fall_back() {
        let mut memory = ChainMemory::default();
        for _ in 0..3 {
            assert_eq!(
                after_failure(ErrorClass::Overloaded, true, &mut memory),
                Next::TryNextStep
            );
        }
    }

    #[test]
    fn invalid_output_falls_back_once_and_only_when_allowed() {
        let mut memory = ChainMemory::default();
        assert_eq!(
            after_failure(ErrorClass::InvalidOutput, false, &mut memory),
            Next::Stop
        );
        assert_eq!(
            after_failure(ErrorClass::InvalidOutput, true, &mut memory),
            Next::TryNextStep
        );
        assert_eq!(
            after_failure(ErrorClass::InvalidOutput, true, &mut memory),
            Next::Stop
        );
    }

    #[test]
    fn invalid_request_falls_back_once() {
        let mut memory = ChainMemory::default();
        assert_eq!(
            after_failure(ErrorClass::InvalidRequest, false, &mut memory),
            Next::TryNextStep
        );
        assert_eq!(
            after_failure(ErrorClass::InvalidRequest, false, &mut memory),
            Next::Stop
        );
        let rebuilt = memory_from([ErrorClass::Timeout, ErrorClass::InvalidRequest]);
        assert!(rebuilt.fell_back_on_invalid_request);
        assert!(!rebuilt.fell_back_on_invalid_output);
    }
}
