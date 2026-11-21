//! Chaos: faults the starter injects into its own processes at random, to
//! exercise their recovery where the server runs.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde::Deserialize;
use strum::{IntoStaticStr, VariantArray};

use crate::Process;

/// The `chaos` section.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChaosConfig {
    #[serde(default)]
    pub mode: ChaosMode,
    /// Mean time between injections, which come at exponentially
    /// distributed intervals.
    #[serde(
        default = "ChaosConfig::default_interval",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub interval: Duration,
    /// How long a group runs, and the server goes without a kill under
    /// memory pressure, before a fault is injected into it.
    #[serde(
        default = "ChaosConfig::default_settle",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub settle: Duration,
    /// Seeds the choice of injections; unset, the starter draws one and
    /// reports it.
    pub seed: Option<u64>,
    /// Weight of each process in the choice of the one to kill.
    #[serde(default)]
    pub kill: HashMap<Process, u32>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Deserialize, IntoStaticStr)]
#[serde(rename_all = "lowercase")]
#[strum(serialize_all = "lowercase")]
pub enum ChaosMode {
    #[default]
    Off,
    /// Chooses and reports each injection without making it.
    Leashed,
    On,
}

impl ChaosConfig {
    fn default_interval() -> Duration {
        Duration::from_hours(1)
    }

    fn default_settle() -> Duration {
        Duration::from_mins(10)
    }

    fn weights(&self) -> Vec<(Fault, Process, u64)> {
        Process::VARIANTS
            .iter()
            .filter_map(|&process| {
                let weight = self.kill.get(&process).copied().unwrap_or(0);
                (weight > 0).then_some((Fault::Kill, process, u64::from(weight)))
            })
            .collect()
    }

    /// Checks that a mode other than off has something to inject, now and
    /// then.
    ///
    /// # Errors
    ///
    /// Returns the first setting refused.
    pub fn validate(&self) -> Result<(), ChaosError> {
        if self.mode == ChaosMode::Off {
            return Ok(());
        }
        if self.interval.is_zero() {
            return Err(ChaosError::Interval);
        }
        if self.weights().is_empty() {
            return Err(ChaosError::Nothing);
        }
        Ok(())
    }
}

impl Default for ChaosConfig {
    fn default() -> Self {
        Self {
            mode: ChaosMode::default(),
            interval: Self::default_interval(),
            settle: Self::default_settle(),
            seed: None,
            kill: HashMap::new(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ChaosError {
    #[error("chaos.interval must be longer than zero")]
    Interval,
    #[error("chaos names no fault to inject: give a process a weight in chaos.kill")]
    Nothing,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, IntoStaticStr)]
#[strum(serialize_all = "lowercase")]
pub enum Fault {
    Kill,
}

impl Fault {
    pub fn name(self) -> &'static str {
        self.into()
    }
}

/// A fault chosen for a process, numbered from 1 in the order of the run.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Injection {
    pub fault: Fault,
    pub process: Process,
    pub number: u64,
}

/// The starter's schedule of injections for one run.
pub struct Chaos {
    leashed: bool,
    mean: Duration,
    weights: Vec<(Fault, Process, u64)>,
    random: SplitMix64,
    next: Option<Instant>,
    injected: u64,
}

impl Chaos {
    /// Returns the schedule for `config` from `now`, drawing the first
    /// injection's time, or `None` when chaos is off.
    pub fn new(config: &ChaosConfig, seed: u64, now: Instant) -> Option<Self> {
        if config.mode == ChaosMode::Off {
            return None;
        }
        let mut chaos = Self {
            leashed: config.mode == ChaosMode::Leashed,
            mean: config.interval,
            weights: config.weights(),
            random: SplitMix64(seed),
            next: None,
            injected: 0,
        };
        chaos.next = chaos.after(now);
        Some(chaos)
    }

    pub fn leashed(&self) -> bool {
        self.leashed
    }

    /// Returns when the next injection is due, if one is.
    pub fn deadline(&self) -> Option<Instant> {
        self.next
    }

    /// Returns the injection due by `now`, if one is, among the processes
    /// `eligible` admits, and draws the time of the next. An injection due
    /// when no process is eligible is dropped.
    pub fn due(&mut self, now: Instant, eligible: impl Fn(Process) -> bool) -> Option<Injection> {
        if self.next.is_none_or(|next| next > now) {
            return None;
        }
        self.next = self.after(now);
        let candidates: Vec<(Fault, Process, u64)> = self
            .weights
            .iter()
            .copied()
            .filter(|&(_, process, _)| eligible(process))
            .collect();
        let total: u64 = candidates.iter().map(|&(_, _, weight)| weight).sum();
        if total == 0 {
            return None;
        }
        let mut pick = self.random.below(total);
        let &(fault, process, _) = candidates
            .iter()
            .find(|&&(_, _, weight)| {
                let found = pick < weight;
                pick = pick.saturating_sub(weight);
                found
            })
            .expect("a pick below the total falls on a candidate");
        self.injected += 1;
        Some(Injection {
            fault,
            process,
            number: self.injected,
        })
    }

    /// Stops every injection for the rest of the run.
    pub fn halt(&mut self) {
        self.next = None;
    }

    fn after(&mut self, now: Instant) -> Option<Instant> {
        let wait = self.mean.mul_f64(self.random.exponential());
        now.checked_add(wait)
    }
}

/// Steele, Lea and Flood's `SplitMix64`, "Fast splittable pseudorandom number
/// generators", OOPSLA 2014: a fixed seed replays a run's choices.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        let wide = u128::from(self.next()) * u128::from(bound);
        u64::try_from(wide >> 64).expect("the high half of a u128 fits a u64")
    }

    /// Returns a draw of the exponential distribution of mean 1, at most
    /// about 36.7.
    fn exponential(&mut self) -> f64 {
        #[expect(
            clippy::cast_precision_loss,
            reason = "53 bits, which an f64 holds exactly"
        )]
        let uniform = ((self.next() >> 11) + 1) as f64 / (1u64 << 53) as f64;
        -uniform.ln()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(text: &str) -> ChaosConfig {
        toml::from_str(text).unwrap()
    }

    fn running(text: &str, seed: u64) -> (Chaos, Instant) {
        let now = Instant::now();
        (Chaos::new(&config(text), seed, now).unwrap(), now)
    }

    #[test]
    fn chaos_is_off_unless_configured() {
        let off = ChaosConfig::default();
        assert_eq!(off.mode, ChaosMode::Off);
        assert!(off.validate().is_ok());
        assert!(Chaos::new(&off, 1, Instant::now()).is_none());
    }

    #[test]
    fn chaos_that_runs_needs_a_weight_and_an_interval() {
        assert!(matches!(
            config("mode = \"on\"").validate(),
            Err(ChaosError::Nothing)
        ));
        assert!(matches!(
            config("mode = \"leashed\"\n[kill]\nindexer = 0").validate(),
            Err(ChaosError::Nothing)
        ));
        assert!(matches!(
            config("mode = \"on\"\ninterval = \"0s\"\n[kill]\nindexer = 1").validate(),
            Err(ChaosError::Interval)
        ));
        assert!(
            config("mode = \"on\"\ninterval = \"1s\"\n[kill]\nindexer = 1")
                .validate()
                .is_ok()
        );
        assert!(toml::from_str::<ChaosConfig>("[kill]\nstarter = 1").is_err());
    }

    #[test]
    fn an_injection_comes_once_due_and_numbers_count_up() {
        let (mut chaos, now) = running("mode = \"on\"\n[kill]\nadmin = 1", 3);
        assert!(!chaos.leashed());
        let first = chaos.deadline().unwrap();
        assert!(first >= now);
        assert_eq!(
            chaos.due(first.checked_sub(Duration::from_nanos(1)).unwrap(), |_| {
                true
            }),
            None
        );
        let injection = chaos.due(first, |_| true).unwrap();
        assert_eq!(
            injection,
            Injection {
                fault: Fault::Kill,
                process: Process::Admin,
                number: 1
            }
        );
        let second = chaos.deadline().unwrap();
        assert!(second >= first);
        assert_eq!(chaos.due(second, |_| true).unwrap().number, 2);
    }

    #[test]
    fn an_injection_falls_only_on_an_eligible_process_with_a_weight() {
        let text = "mode = \"on\"\n[kill]\nindexer = 1\nadmin = 1\nquery-worker = 0";
        let (mut chaos, _) = running(text, 11);
        for _ in 0..200 {
            let at = chaos.deadline().unwrap();
            let process = chaos
                .due(at, |process| process != Process::Admin)
                .unwrap()
                .process;
            assert_eq!(process, Process::Indexer);
        }
        let at = chaos.deadline().unwrap();
        assert_eq!(
            chaos.due(at, |process| process == Process::QueryWorker),
            None
        );
        assert!(chaos.deadline().unwrap() >= at);
    }

    #[test]
    fn processes_are_chosen_by_their_weights() {
        let (mut chaos, _) = running("mode = \"on\"\n[kill]\nindexer = 3\nadmin = 1", 5);
        let mut indexer = 0;
        for _ in 0..4000 {
            let at = chaos.deadline().unwrap();
            if chaos.due(at, |_| true).unwrap().process == Process::Indexer {
                indexer += 1;
            }
        }
        assert!((2850..3150).contains(&indexer), "{indexer}");
    }

    #[test]
    fn injections_come_at_the_configured_mean_interval() {
        let (mut chaos, start) = running("mode = \"on\"\ninterval = \"1s\"\n[kill]\nadmin = 1", 9);
        let mut at = start;
        for _ in 0..4000 {
            at = chaos.deadline().unwrap();
            chaos.due(at, |_| true).unwrap();
        }
        let mean = (at - start).as_secs_f64() / 4000.0;
        assert!((0.95..1.05).contains(&mean), "{mean}");
    }

    #[test]
    fn a_seed_replays_a_run() {
        let text = "mode = \"on\"\n[kill]\nindexer = 1\nadmin = 1\ningest-worker = 1";
        let draws = |seed| {
            let (mut chaos, start) = running(text, seed);
            Vec::from_fn(50, |_| {
                let at = chaos.deadline().unwrap();
                (at - start, chaos.due(at, |_| true).unwrap().process)
            })
        };
        assert_eq!(draws(42), draws(42));
        assert_ne!(draws(42), draws(43));
    }

    #[test]
    fn a_halted_run_injects_nothing_more() {
        let (mut chaos, _) = running("mode = \"leashed\"\n[kill]\nadmin = 1", 1);
        assert!(chaos.leashed());
        let at = chaos.deadline().unwrap();
        chaos.halt();
        assert_eq!(chaos.deadline(), None);
        assert_eq!(chaos.due(at + Duration::from_hours(1), |_| true), None);
    }
}
