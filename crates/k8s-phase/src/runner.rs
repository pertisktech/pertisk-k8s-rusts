use std::collections::BTreeMap;

use crate::phase::{clean_name, Phase, PhaseError, RunData};

const PHASE_SEPARATOR: &str = "/";

#[derive(Debug, Clone, Default)]
pub struct RunnerOptions {
    /// Phases to run. Empty means every phase. Descendants of a selected phase run too.
    pub filter_phases: Vec<String>,
    /// Phases to skip, including their descendants. Skip wins over filter.
    pub skip_phases: Vec<String>,
}

#[derive(Clone)]
struct PhaseRunner {
    phase: Phase,
    parent_generated: Option<String>,
    level: usize,
    generated_name: String,
    use_name: String,
}

pub struct Runner {
    pub options: RunnerOptions,
    pub phases: Vec<Phase>,
    initializer: Option<Box<dyn Fn(&[String]) -> Result<RunData, PhaseError> + Send + Sync>>,
    run_data: Option<RunData>,
    phase_runners: Vec<PhaseRunner>,
}

impl Default for Runner {
    fn default() -> Self {
        Self::new()
    }
}

impl Runner {
    pub fn new() -> Self {
        Self {
            options: RunnerOptions::default(),
            phases: Vec::new(),
            initializer: None,
            run_data: None,
            phase_runners: Vec::new(),
        }
    }

    pub fn append_phase(&mut self, phase: Phase) {
        self.phases.push(phase);
    }

    pub fn set_data_initializer<F>(&mut self, initializer: F)
    where
        F: Fn(&[String]) -> Result<RunData, PhaseError> + Send + Sync + 'static,
    {
        self.initializer = Some(Box::new(initializer));
    }

    pub fn set_run_data(&mut self, data: RunData) {
        self.run_data = Some(data);
    }

    pub fn init_data(&mut self, args: &[String]) -> Result<RunData, PhaseError> {
        if self.run_data.is_none() {
            if let Some(initializer) = &self.initializer {
                self.run_data = Some(initializer(args)?);
            }
        }
        self.run_data
            .clone()
            .ok_or_else(|| PhaseError::new("workflow data is not initialized"))
    }

    /// If `name` is a run-all-siblings marker, select its parent instead.
    pub fn expand_selector(&mut self, name: &str) -> Result<String, PhaseError> {
        self.prepare_for_execution();
        let phase = self
            .phase_runners
            .iter()
            .find(|phase| phase.generated_name == name)
            .ok_or_else(|| PhaseError::new(format!("invalid phase name: {name}")))?;
        if phase.phase.run_all_siblings {
            return phase
                .parent_generated
                .clone()
                .ok_or_else(|| PhaseError::new(format!("invalid phase name: {name}")));
        }
        Ok(phase.generated_name.clone())
    }

    pub fn run(&mut self, args: &[String]) -> Result<(), PhaseError> {
        self.prepare_for_execution();
        let flags = self.compute_phase_run_flags()?;
        self.check_dependencies(&flags)?;
        let data = if self.run_data.is_some() {
            self.run_data.clone().expect("run data")
        } else if self.initializer.is_some() {
            self.init_data(args)?
        } else {
            RunData::new(())
        };

        let runners = self.phase_runners.clone();
        for phase in &runners {
            if !flags.get(&phase.generated_name).copied().unwrap_or(false) {
                continue;
            }
            if phase.phase.run_all_siblings
                && (phase.phase.run_if.is_some() || phase.phase.run.is_some())
            {
                return Err(PhaseError::new(format!(
                    "phase marked as RunAllSiblings can not have Run functions {}",
                    phase.generated_name
                )));
            }
            if let Some(run_if) = &phase.phase.run_if {
                let ok = run_if(&data).map_err(|err| {
                    PhaseError::new(format!(
                        "error execution run condition for phase {}: {err}",
                        phase.generated_name
                    ))
                })?;
                if !ok {
                    continue;
                }
            }
            if let Some(run) = &phase.phase.run {
                run(&data).map_err(|err| {
                    PhaseError::new(format!(
                        "error execution phase {}: {err}",
                        phase.generated_name
                    ))
                })?;
            }
        }
        Ok(())
    }

    pub fn help(&mut self, cmd_use: &str) -> String {
        self.prepare_for_execution();
        let visible: Vec<&PhaseRunner> = self
            .phase_runners
            .iter()
            .filter(|phase| !phase.phase.hidden && !phase.phase.run_all_siblings)
            .collect();
        let max_length = visible
            .iter()
            .map(|phase| phase.use_name.len())
            .max()
            .unwrap_or(0);
        let offset = 2;
        let mut line = format!("The \"{cmd_use}\" command executes the following phases:\n```\n");
        for phase in visible {
            let padding = max_length - phase.use_name.len() + offset;
            line.push_str(&" ".repeat(offset * phase.level));
            line.push_str(&phase.use_name);
            line.push_str(&" ".repeat(padding));
            line.push_str(&phase.phase.short);
            line.push('\n');
        }
        line.push_str("```");
        line
    }

    fn check_dependencies(&self, flags: &BTreeMap<String, bool>) -> Result<(), PhaseError> {
        let mut missed: Vec<(String, Vec<String>)> = Vec::new();
        let mut visited: Vec<String> = Vec::new();
        for phase in &self.phase_runners {
            if !flags.get(&phase.generated_name).copied().unwrap_or(false) {
                continue;
            }
            for dependency in &phase.phase.dependencies {
                if !visited.iter().any(|seen| seen == dependency) {
                    if let Some((_, deps)) = missed
                        .iter_mut()
                        .find(|(name, _)| name == &phase.phase.name)
                    {
                        deps.push(dependency.clone());
                    } else {
                        missed.push((phase.phase.name.clone(), vec![dependency.clone()]));
                    }
                }
            }
            visited.push(phase.phase.name.clone());
        }
        if missed.is_empty() {
            return Ok(());
        }
        let mut message = String::from("unresolved dependencies:");
        for (phase, missing) in missed {
            message.push_str(&format!(
                "\n\tmissing [{}] phase(s) needed by \"{phase}\" phase",
                missing.join(" ")
            ));
        }
        Err(PhaseError::new(message))
    }

    pub(crate) fn compute_phase_run_flags(&self) -> Result<BTreeMap<String, bool>, PhaseError> {
        let mut flags = BTreeMap::new();
        let mut children: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for phase in &self.phase_runners {
            flags.insert(phase.generated_name.clone(), true);
            children.entry(phase.generated_name.clone()).or_default();
            let mut parent = phase.parent_generated.clone();
            while let Some(parent_name) = parent {
                children
                    .entry(parent_name.clone())
                    .or_default()
                    .push(phase.generated_name.clone());
                parent = self
                    .phase_runners
                    .iter()
                    .find(|candidate| candidate.generated_name == parent_name)
                    .and_then(|candidate| candidate.parent_generated.clone());
            }
        }

        if !self.options.filter_phases.is_empty() {
            for flag in flags.values_mut() {
                *flag = false;
            }
            for filter in &self.options.filter_phases {
                if !flags.contains_key(filter) {
                    return Err(PhaseError::new(format!("invalid phase name: {filter}")));
                }
                flags.insert(filter.clone(), true);
                for child in children.get(filter).into_iter().flatten() {
                    flags.insert(child.clone(), true);
                }
            }
        }

        for skip in &self.options.skip_phases {
            if !flags.contains_key(skip) {
                return Err(PhaseError::new(format!("invalid phase name: {skip}")));
            }
            flags.insert(skip.clone(), false);
            for child in children.get(skip).into_iter().flatten() {
                flags.insert(child.clone(), false);
            }
        }
        Ok(flags)
    }

    fn prepare_for_execution(&mut self) {
        self.phase_runners.clear();
        let phases = self.phases.clone();
        for phase in phases {
            // Keep run_all_siblings markers so expand_selector can resolve them;
            // help/run already skip or reject them as appropriate.
            self.add_phase_runner(None, phase);
        }
    }

    fn add_phase_runner(&mut self, parent: Option<&PhaseRunner>, phase: Phase) {
        let cleaned = clean_name(&phase.name);
        let (generated_name, use_name, self_path_len) = if let Some(parent) = parent {
            (
                format!("{}{PHASE_SEPARATOR}{cleaned}", parent.generated_name),
                format!("{PHASE_SEPARATOR}{cleaned}"),
                parent.level + 2,
            )
        } else {
            (cleaned.clone(), cleaned, 1)
        };
        let level = self_path_len - 1;
        let current = PhaseRunner {
            phase: phase.clone(),
            parent_generated: parent.map(|parent| parent.generated_name.clone()),
            level,
            generated_name,
            use_name,
        };
        self.phase_runners.push(current);
        let parent_index = self.phase_runners.len() - 1;
        for child in phase.phases {
            let parent = self.phase_runners[parent_index].clone();
            self.add_phase_runner(Some(&parent), child);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn phase(name: &str, children: Vec<Phase>) -> Phase {
        let mut phase = Phase::new(name, format!("long description for {name} ..."));
        phase.phases = children;
        phase
    }

    fn sample() -> Runner {
        let mut runner = Runner::new();
        runner.append_phase(phase("foo", vec![phase("bar", vec![]), phase("baz", vec![])]));
        runner.append_phase(phase("qux", vec![]));
        runner
    }

    #[test]
    fn filter_and_skip_honor_hierarchy() {
        let cases = [
            (vec![], vec![], true, vec![("foo", true), ("foo/bar", true), ("foo/baz", true), ("qux", true)]),
            (
                vec!["foo/baz", "qux"],
                vec![],
                true,
                vec![("foo", false), ("foo/bar", false), ("foo/baz", true), ("qux", true)],
            ),
            (
                vec!["foo"],
                vec![],
                true,
                vec![("foo", true), ("foo/bar", true), ("foo/baz", true), ("qux", false)],
            ),
            (
                vec![],
                vec!["foo/bar", "qux"],
                true,
                vec![("foo", true), ("foo/bar", false), ("foo/baz", true), ("qux", false)],
            ),
            (
                vec![],
                vec!["foo"],
                true,
                vec![("foo", false), ("foo/bar", false), ("foo/baz", false), ("qux", true)],
            ),
            (
                vec!["foo"],
                vec!["foo/bar"],
                true,
                vec![("foo", true), ("foo/bar", false), ("foo/baz", true), ("qux", false)],
            ),
            (vec!["invalid"], vec![], false, vec![]),
            (vec![], vec!["invalid"], false, vec![]),
        ];
        for (filter, skip, ok, expected) in cases {
            let mut runner = sample();
            runner.prepare_for_execution();
            runner.options.filter_phases = filter.into_iter().map(str::to_string).collect();
            runner.options.skip_phases = skip.into_iter().map(str::to_string).collect();
            let actual = runner.compute_phase_run_flags();
            assert_eq!(actual.is_ok(), ok);
            if ok {
                let actual = actual.unwrap();
                for (name, enabled) in expected {
                    assert_eq!(actual.get(name).copied(), Some(enabled), "{name}");
                }
            }
        }
    }

    #[test]
    fn run_order_respects_conditions_and_options() {
        let stack = std::sync::Arc::new(Mutex::new(Vec::new()));
        let run = |name: &'static str, stack: std::sync::Arc<Mutex<Vec<String>>>| {
            std::sync::Arc::new(move |_data: &RunData| {
                stack.lock().expect("stack").push(name.to_string());
                Ok(())
            }) as crate::phase::RunFn
        };
        let condition = |ok: bool| {
            std::sync::Arc::new(move |_data: &RunData| Ok(ok)) as crate::phase::RunIfFn
        };
        let mut foo = phase("foo", vec![]);
        foo.run = Some(run("foo", stack.clone()));
        let mut bar = phase("bar", vec![]);
        bar.run = Some(run("bar", stack.clone()));
        bar.run_if = Some(condition(true));
        let mut baz = phase("baz", vec![]);
        baz.run = Some(run("baz", stack.clone()));
        baz.run_if = Some(condition(false));
        foo.phases = vec![bar, baz];
        let mut qux = phase("qux", vec![]);
        qux.run = Some(run("qux", stack.clone()));
        qux.run_if = Some(condition(true));
        let mut runner = Runner::new();
        runner.append_phase(foo);
        runner.append_phase(qux);

        runner.run(&[]).unwrap();
        assert_eq!(stack.lock().unwrap().as_slice(), ["foo", "bar", "qux"]);

        stack.lock().unwrap().clear();
        runner.options.filter_phases = vec!["foo".into()];
        runner.options.skip_phases = vec!["foo/baz".into()];
        runner.run(&[]).unwrap();
        assert_eq!(stack.lock().unwrap().as_slice(), ["foo", "bar"]);
    }

    #[test]
    fn run_wraps_phase_and_condition_errors() {
        let pass = std::sync::Arc::new(|_data: &RunData| Ok(())) as crate::phase::RunFn;
        let fail = std::sync::Arc::new(|_data: &RunData| Err(PhaseError::new("run fails")))
            as crate::phase::RunFn;
        let yes = std::sync::Arc::new(|_data: &RunData| Ok(true)) as crate::phase::RunIfFn;
        let no = std::sync::Arc::new(|_data: &RunData| Err(PhaseError::new("run condition fails")))
            as crate::phase::RunIfFn;
        let mut foo = phase("foo", vec![]);
        foo.run = Some(pass.clone());
        foo.run_if = Some(yes.clone());
        let mut bar = phase("bar", vec![]);
        bar.run = Some(fail);
        bar.run_if = Some(yes);
        let mut baz = phase("baz", vec![]);
        baz.run = Some(pass);
        baz.run_if = Some(no);
        let mut runner = Runner::new();
        runner.phases = vec![foo, bar, baz];

        runner.options.filter_phases = vec!["foo".into()];
        assert!(runner.run(&[]).is_ok());
        runner.options.filter_phases = vec!["bar".into()];
        let err = runner.run(&[]).unwrap_err().to_string();
        assert!(err.contains("error execution phase bar"), "{err}");
        runner.options.filter_phases = vec!["baz".into()];
        let err = runner.run(&[]).unwrap_err().to_string();
        assert!(err.contains("error execution run condition for phase baz"), "{err}");
    }

    #[test]
    fn help_hides_hidden_phases_and_argument_descriptors() {
        let bar = phase("bar [arg]", vec![]);
        let mut baz = phase("baz", vec![]);
        baz.hidden = true;
        let mut runner = Runner::new();
        runner.append_phase(phase("foo", vec![bar, baz]));
        runner.append_phase(phase("qux", vec![]));
        let actual = runner.help("myCommand");
        let expected = concat!(
            "The \"myCommand\" command executes the following phases:\n```\n",
            "foo   long description for foo ...\n",
            "  /bar  long description for bar [arg] ...\n",
            "qux   long description for qux ...\n```",
        );
        assert_eq!(actual, expected);
    }

    #[test]
    fn unresolved_dependency_names_the_phase() {
        let mut second = phase("second", vec![]);
        second.dependencies = vec!["first".into()];
        second.run = Some(std::sync::Arc::new(|_: &RunData| Ok(())));
        let mut runner = Runner::new();
        runner.append_phase(second);
        let err = runner.run(&[]).unwrap_err().to_string();
        assert_eq!(
            err,
            "unresolved dependencies:\n\tmissing [first] phase(s) needed by \"second\" phase"
        );
    }

    #[test]
    fn run_all_siblings_selector_expands_to_parent() {
        let mut marker = phase("all", vec![]);
        marker.run_all_siblings = true;
        marker.short = "run siblings".into();
        let parent = phase("certs", vec![marker, phase("ca", vec![])]);
        let mut runner = Runner::new();
        runner.append_phase(parent);
        assert_eq!(runner.expand_selector("certs/all").unwrap(), "certs");
        assert_eq!(runner.expand_selector("certs/ca").unwrap(), "certs/ca");
        assert!(runner.expand_selector("missing").is_err());
        let help = runner.help("init");
        assert!(!help.contains("/all"));
        assert!(help.contains("/ca"));
    }

    #[test]
    fn default_initializer_and_run_data_paths() {
        let runner = Runner::default();
        assert!(runner.phases.is_empty());

        let mut runner = Runner::new();
        runner.set_run_data(RunData::new("seed".to_string()));
        assert_eq!(
            runner.init_data(&[]).unwrap().downcast_ref::<String>().map(String::as_str),
            Some("seed")
        );

        let mut runner = Runner::new();
        runner.set_data_initializer(|args| {
            assert_eq!(args, &[String::from("a")]);
            Ok(RunData::new(42u8))
        });
        assert_eq!(
            runner
                .init_data(&[String::from("a")])
                .unwrap()
                .downcast_ref::<u8>()
                .copied(),
            Some(42)
        );
        // Cached after first init.
        assert_eq!(
            runner.init_data(&[]).unwrap().downcast_ref::<u8>().copied(),
            Some(42)
        );

        let mut runner = Runner::new();
        match runner.init_data(&[]) {
            Err(err) => assert!(err.to_string().contains("not initialized")),
            Ok(_) => panic!("expected uninitialized error"),
        }

        let mut runner = Runner::new();
        runner.set_data_initializer(|_| Err(PhaseError::new("init failed")));
        assert!(runner.init_data(&[]).is_err());

        let mut runner = Runner::new();
        runner.set_data_initializer(|_| Ok(RunData::new(())));
        runner.append_phase(phase("only", vec![]));
        runner.run(&[]).unwrap();

        let mut runner = Runner::new();
        runner.set_run_data(RunData::new(()));
        runner.append_phase(phase("only", vec![]));
        runner.run(&[]).unwrap();
    }

    #[test]
    fn run_all_siblings_cannot_carry_run_hooks() {
        let mut marker = phase("all", vec![]);
        marker.run_all_siblings = true;
        marker.run = Some(std::sync::Arc::new(|_: &RunData| Ok(())));
        // Top-level run_all_siblings is skipped during prepare; nest under parent
        // then force-select via filter after re-adding as a real runnable child.
        let mut child = phase("all", vec![]);
        child.run_all_siblings = true;
        child.run = Some(std::sync::Arc::new(|_: &RunData| Ok(())));
        let parent = phase("certs", vec![child]);
        let mut runner = Runner::new();
        runner.append_phase(parent);
        // prepare skips run_all_siblings roots only; nested markers remain.
        runner.options.filter_phases = vec!["certs/all".into()];
        let err = runner.run(&[]).unwrap_err().to_string();
        assert!(err.contains("RunAllSiblings"), "{err}");
    }

    #[test]
    fn multiple_missing_dependencies_accumulate() {
        let mut second = phase("second", vec![]);
        second.dependencies = vec!["first".into(), "zero".into()];
        second.run = Some(std::sync::Arc::new(|_: &RunData| Ok(())));
        let mut runner = Runner::new();
        runner.append_phase(second);
        let err = runner.run(&[]).unwrap_err().to_string();
        assert!(err.contains("first"), "{err}");
        assert!(err.contains("zero"), "{err}");
    }

    #[test]
    fn expand_rejects_orphan_run_all_siblings() {
        let mut marker = phase("all", vec![]);
        marker.run_all_siblings = true;
        let mut runner = Runner::new();
        runner.append_phase(marker);
        let err = runner.expand_selector("all").unwrap_err().to_string();
        assert!(err.contains("invalid phase name"), "{err}");
    }
}
