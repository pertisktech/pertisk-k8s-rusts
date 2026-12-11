use std::any::Any;
use std::fmt;
use std::sync::Arc;

/// Shared data passed to every phase in one run.
#[derive(Clone)]
pub struct RunData {
    value: Arc<dyn Any + Send + Sync>,
}

impl RunData {
    pub fn new<T: Any + Send + Sync>(value: T) -> Self {
        Self {
            value: Arc::new(value),
        }
    }

    pub fn downcast_ref<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.value.downcast_ref::<T>()
    }
}

pub type RunFn = Arc<dyn Fn(&RunData) -> Result<(), PhaseError> + Send + Sync>;
pub type RunIfFn = Arc<dyn Fn(&RunData) -> Result<bool, PhaseError> + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhaseError {
    message: String,
}

impl PhaseError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for PhaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for PhaseError {}

/// One step in a workflow. Child phases run immediately after the parent.
#[derive(Clone)]
pub struct Phase {
    pub name: String,
    pub aliases: Vec<String>,
    pub short: String,
    pub long: String,
    pub example: String,
    pub hidden: bool,
    /// When set, this phase exists so a caller can ask to run every sibling.
    /// It must not have its own `run` or `run_if`.
    pub run_all_siblings: bool,
    pub phases: Vec<Phase>,
    pub run: Option<RunFn>,
    pub run_if: Option<RunIfFn>,
    /// Phase names that must already have run. Matched on `name`, not the full path.
    pub dependencies: Vec<String>,
}

impl Phase {
    pub fn new(name: impl Into<String>, short: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            aliases: Vec::new(),
            short: short.into(),
            long: String::new(),
            example: String::new(),
            hidden: false,
            run_all_siblings: false,
            phases: Vec::new(),
            run: None,
            run_if: None,
            dependencies: Vec::new(),
        }
    }

    pub fn append_phase(&mut self, phase: Phase) {
        self.phases.push(phase);
    }
}

/// Lowercase the phase name and drop an argument descriptor such as `[arg]`.
pub fn clean_name(name: &str) -> String {
    let lower = name.to_ascii_lowercase();
    match lower.find(' ') {
        Some(index) => lower[..index].to_string(),
        None => lower,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_phase_adds_child() {
        let mut parent = Phase::new("parent", "Parent phase");
        parent.append_phase(Phase::new("child", "Child phase"));
        assert_eq!(parent.phases.len(), 1);
        assert_eq!(parent.phases[0].name, "child");

        let data = RunData::new(42u32);
        assert_eq!(data.downcast_ref::<u32>(), Some(&42));
        assert_eq!(data.downcast_ref::<String>(), None);
    }
}
