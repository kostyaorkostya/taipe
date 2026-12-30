use std::collections::HashMap;
use std::num::{NonZeroU16, NonZeroU64};

use serde::Deserialize;
use strum::VariantArray;
use taipe_roles::backup::Backup;
use taipe_web::{Mux, MuxConfig};
use taipe_wire::message::MAX_MESSAGE;

use crate::{Process, ServerConfig};

/// The `resources` section: the server's limits, and each process's in
/// `[resources.<process>]`.
#[derive(Debug, Default, Deserialize)]
pub struct Resources {
    /// Bytes the server's processes may hold together.
    pub memory: Option<NonZeroU64>,
    /// CPUs the server's processes may keep busy together, such as `1.5`.
    pub cpus: Option<f64>,
    #[serde(flatten)]
    processes: HashMap<Process, ProcessResources>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessResources {
    /// Bytes the process may hold, at least its floor.
    pub memory: Option<NonZeroU64>,
    /// Its part of the server's memory, above 0 and at most 1, instead of
    /// `memory`.
    pub memory_share: Option<f64>,
    /// Its weight against the others for CPU, from 1 to 10000.
    pub cpu_weight: Option<NonZeroU16>,
}

#[derive(Debug, thiserror::Error)]
pub enum ResourcesError {
    #[error("resources.cpus must be above 0 and at most {}", Resources::MAX_CPUS)]
    Cpus,
    #[error("resources.{0}.memory_share must be above 0 and at most 1")]
    Share(&'static str),
    #[error("resources.{0} sets both memory and memory_share")]
    MemoryAndShare(&'static str),
    #[error(
        "resources.{0}.cpu_weight must be at most {max}",
        max = ProcessResources::MAX_CPU_WEIGHT
    )]
    CpuWeight(&'static str),
    #[error(
        "resources.{process}.memory must be at least {floor} bytes, what its configuration lets \
         it hold"
    )]
    BelowFloor { process: &'static str, floor: u64 },
    #[error(
        "the server's memory limit of {limit} bytes is below the {floors} bytes its processes' \
         configurations let them hold"
    )]
    FloorsPastLimit { floors: u64, limit: u64 },
}

impl Resources {
    /// More CPUs than a host has, far below what `cpu.max` takes.
    pub const MAX_CPUS: f64 = 65_536.0;

    pub fn of(&self, process: Process) -> ProcessResources {
        self.processes.get(&process).copied().unwrap_or_default()
    }
}

impl ProcessResources {
    const MAX_CPU_WEIGHT: u16 = 10_000;

    fn validate(self, process: Process, floor: u64) -> Result<(), ResourcesError> {
        let name = process.name();
        if self.memory.is_some() && self.memory_share.is_some() {
            return Err(ResourcesError::MemoryAndShare(name));
        }
        if self
            .memory_share
            .is_some_and(|share| !(share > 0.0 && share <= 1.0))
        {
            return Err(ResourcesError::Share(name));
        }
        if self
            .cpu_weight
            .is_some_and(|weight| weight.get() > Self::MAX_CPU_WEIGHT)
        {
            return Err(ResourcesError::CpuWeight(name));
        }
        if self.memory.is_some_and(|memory| memory.get() < floor) {
            return Err(ResourcesError::BelowFloor {
                process: name,
                floor,
            });
        }
        Ok(())
    }

    fn limits(self, process: Process, floor: u64, total: u64, pids_max: u64) -> ProcessLimits {
        let shared = self
            .memory_share
            .or_else(|| process.memory_share())
            .map(|share| {
                #[expect(
                    clippy::cast_possible_truncation,
                    clippy::cast_sign_loss,
                    clippy::cast_precision_loss,
                    reason = "a share of at most 1 of a u64, rounded down"
                )]
                let bytes = (total as f64 * share) as u64;
                bytes
            });
        let memory = self
            .memory
            .map(NonZeroU64::get)
            .or(shared)
            .map_or(floor, |memory| memory.max(floor));
        ProcessLimits {
            memory,
            memory_low: process.protects_floor().then_some(floor),
            cpu_weight: self.cpu_weight.unwrap_or(process.cpu_weight()),
            pids_max,
        }
    }
}

impl ServerConfig {
    pub fn memory_floors(&self) -> u64 {
        self.memory_floors_for(self.listen.web.is_some())
    }

    pub(crate) fn memory_floors_for(&self, web_runs: bool) -> u64 {
        Process::VARIANTS
            .iter()
            .filter(|&&process| web_runs || process != Process::Web)
            .map(|&process| process.memory_floor_for(self, web_runs))
            .fold(0, u64::saturating_add)
    }

    #[cfg(test)]
    pub(crate) fn validate_resources(&self) -> Result<(), ResourcesError> {
        self.validate_resources_for(self.listen.web.is_some())
    }

    pub(crate) fn validate_resources_for(&self, web_runs: bool) -> Result<(), ResourcesError> {
        let resources = &self.resources;
        if resources
            .cpus
            .is_some_and(|cpus| !(cpus > 0.0 && cpus <= Resources::MAX_CPUS))
        {
            return Err(ResourcesError::Cpus);
        }
        for &process in Process::VARIANTS {
            resources
                .of(process)
                .validate(process, process.memory_floor_for(self, web_runs))?;
        }
        let floors = self.memory_floors_for(web_runs);
        match resources.memory {
            Some(limit) if limit.get() < floors => Err(ResourcesError::FloorsPastLimit {
                floors,
                limit: limit.get(),
            }),
            _ => Ok(()),
        }
    }
}

impl Process {
    /// The 13 MiB the largest idle process was measured at, rounded up.
    const IDLE_MEMORY: u64 = 16 << 20;
    /// The least a floor allows past what it counts: what the allocator
    /// keeps and the buffers a floor does not count.
    const MIN_MARGIN: u64 = 16 << 20;
    const LANE_MEMORY: u64 = 8 << 20;
    /// One message read and one kept.
    const INGEST_MESSAGES_PER_CONNECTION: u64 = 2;
    /// The connections the ingest front holds for each one its cap counts:
    /// one served, and one fenced still draining.
    const INGEST_CONNECTIONS_PER_COUNTED: u64 = 2;
    /// See `max_connections` in the query front's `Config`.
    const QUERY_MESSAGES_PER_REQUEST: u64 = 4;
    const QUERY_MESSAGES_PER_CONNECTION: u64 = 7;
    /// An entry of a backup read and its record at their largest, decoded:
    /// measured at 4.8 KiB, with a path of `MAX_PATH` bytes and a harness
    /// of `MAX_HARNESS`.
    const BACKUP_READ_ENTRY: u64 = 5 << 10;
    /// Factor on the bytes of unanswered calls (at most the larger of
    /// `in_flight_bytes` and the longest store call)
    /// that the backup server's two buffers of calls take: the one written
    /// from holds up to twice those in a `Vec` of up to twice that capacity,
    /// which the other takes over when they swap.
    const BACKUP_CALL_BUFFERS: u64 = 8;
    /// What a store's batch takes decoded at most, in its encoded bytes:
    /// measured at 8 for entries of one byte, an empty path and harness.
    const BACKUP_BATCH_DECODED: u64 = 8;
    /// The most threads a front's runtime keeps in its pool, which grows on
    /// demand: compio runs there what its poll driver cannot wait on, such as
    /// closing a socket.
    pub(crate) const RUNTIME_POOL: usize = 256;
    /// The margin a front's limit allows past its pool's, whose count compio
    /// keeps inexactly: it counts a pool thread only once it runs, and stops
    /// counting it before it exits.
    const POOL_OVERSHOOT: u64 = Self::RUNTIME_POOL as u64;
    /// Threads a process's limit allows past those it runs.
    const THREAD_HEADROOM: u64 = 4;
    const DEFAULT_CPU_WEIGHT: NonZeroU16 = NonZeroU16::new(100).unwrap();
    const INDEXER_CPU_WEIGHT: NonZeroU16 = NonZeroU16::new(50).unwrap();

    /// Returns the process's memory floor under `config`, in bytes (see
    /// Memory in docs/operations.md).
    pub fn memory_floor(self, config: &ServerConfig) -> u64 {
        self.memory_floor_for(config, config.listen.web.is_some())
    }

    /// Returns the process's memory floor under `config`, counting
    /// `web-bridge` mux buffers on `query-front` when `web_runs` is `true`.
    pub(crate) fn memory_floor_for(self, config: &ServerConfig, web_runs: bool) -> u64 {
        let message = MAX_MESSAGE as u64;
        let mux_outbound = |max_streams: usize| {
            MuxConfig::for_max_streams(max_streams)
                .map_or(u64::MAX, |cfg| cfg.max_outbound_bytes as u64)
        };
        let held = match self {
            Self::IngestFront => {
                let front = &config.ingest.front;
                (front.max_connections.get() as u64)
                    .saturating_mul(Self::INGEST_CONNECTIONS_PER_COUNTED)
                    .saturating_mul(Self::INGEST_MESSAGES_PER_CONNECTION * message)
                    .saturating_add(front.memory_budget)
            }
            Self::QueryFront => {
                let front = &config.query.front;
                let messages = u64::from(front.max_in_flight.get())
                    .saturating_mul(Self::QUERY_MESSAGES_PER_REQUEST)
                    .saturating_add(Self::QUERY_MESSAGES_PER_CONNECTION);
                let base = (front.max_connections.get() as u64)
                    .saturating_mul(messages)
                    .saturating_mul(message);
                if web_runs {
                    let streams = config.web.max_connections.get();
                    let mux_recv =
                        (streams as u64).saturating_mul(u64::from(Mux::DEFAULT_INITIAL_WINDOW));
                    base.saturating_add(mux_recv)
                        .saturating_add(mux_outbound(streams))
                } else {
                    base
                }
            }
            Self::Web => {
                let streams = config.web.max_connections.get();
                let per_stream = u64::from(Mux::DEFAULT_INITIAL_WINDOW)
                    .saturating_add(Mux::DEFAULT_MAX_DATA_CHUNK as u64);
                (streams as u64)
                    .saturating_mul(per_stream)
                    .saturating_add(mux_outbound(streams))
            }
            Self::Indexer | Self::Verifier => config
                .indexer
                .batch_bytes
                .saturating_add(config.ingest.front.line_ceiling.get()),
            Self::QueryWorker => {
                (config.query.worker.lanes.get() as u64).saturating_mul(Self::LANE_MEMORY)
            }
            Self::Backup => {
                let line = config.ingest.front.line_ceiling.get();
                let record = crate::backup::max_record(line);
                let call = config.backup.longest_call(record);
                let unanswered = config
                    .backup
                    .in_flight_bytes
                    .max(call)
                    .saturating_mul(Self::BACKUP_CALL_BUFFERS);
                let entries = Backup::READ_ENTRIES as u64 * Self::BACKUP_READ_ENTRY;
                let read = (Backup::READ_BYTES + entries).saturating_add(line);
                let store = call
                    .saturating_mul(Self::BACKUP_BATCH_DECODED)
                    .saturating_add(record);
                unanswered.saturating_add(read.max(store))
            }
            Self::IngestWorker
            | Self::IngestAcl
            | Self::QueryAcl
            | Self::IngestKeyHolder
            | Self::QueryKeyHolder
            | Self::Admin
            | Self::Metrics => 0,
        };
        let margin = (held / 10).max(Self::MIN_MARGIN);
        Self::IDLE_MEMORY
            .saturating_add(held)
            .saturating_add(margin)
    }

    /// Returns the most threads the process may run under `config`, its
    /// `pids.max`: the threads it runs, and a headroom; for a front, also its
    /// pool's overshoot.
    #[must_use]
    pub fn max_threads(self, config: &ServerConfig) -> u64 {
        let threads = match self {
            Self::IngestFront | Self::QueryFront => {
                2 + Self::RUNTIME_POOL as u64 + Self::POOL_OVERSHOOT
            }
            Self::Indexer => 3,
            Self::IngestWorker | Self::Verifier => 2,
            Self::QueryWorker => 1 + config.query.worker.lanes.get() as u64,
            Self::IngestAcl
            | Self::QueryAcl
            | Self::IngestKeyHolder
            | Self::QueryKeyHolder
            | Self::Admin
            | Self::Backup
            | Self::Metrics
            | Self::Web => 1,
        };
        threads.saturating_add(Self::THREAD_HEADROOM)
    }

    fn memory_share(self) -> Option<f64> {
        match self {
            Self::Indexer | Self::QueryWorker => Some(0.4),
            Self::IngestWorker => Some(0.2),
            _ => None,
        }
    }

    fn cpu_weight(self) -> NonZeroU16 {
        match self {
            Self::Indexer => Self::INDEXER_CPU_WEIGHT,
            _ => Self::DEFAULT_CPU_WEIGHT,
        }
    }

    /// Returns whether the process's floor is its `memory.low`.
    fn protects_floor(self) -> bool {
        self == Self::IngestWorker
    }
}

#[derive(Debug, PartialEq)]
pub struct Limits {
    processes: [ProcessLimits; Process::VARIANTS.len()],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProcessLimits {
    pub memory: u64,
    pub memory_low: Option<u64>,
    pub cpu_weight: NonZeroU16,
    pub pids_max: u64,
}

impl Limits {
    /// Returns the limits of `config`'s processes, given the supervisor's
    /// `memory.max` and the host's memory.
    ///
    /// # Errors
    ///
    /// Returns [`ResourcesError::FloorsPastLimit`] if the processes' floors
    /// do not fit within the supervisor's limit.
    #[cfg(test)]
    pub fn new(
        config: &ServerConfig,
        supervisor_memory: Option<u64>,
        host_memory: u64,
    ) -> Result<Self, ResourcesError> {
        Self::new_for(
            config,
            config.listen.web.is_some(),
            supervisor_memory,
            host_memory,
        )
    }

    /// Returns the limits of `config`'s processes, gating `web` and
    /// `query-front`'s `web-bridge` mux floors on `web_runs`.
    pub(crate) fn new_for(
        config: &ServerConfig,
        web_runs: bool,
        supervisor_memory: Option<u64>,
        host_memory: u64,
    ) -> Result<Self, ResourcesError> {
        let resources = &config.resources;
        for &process in Process::VARIANTS {
            resources
                .of(process)
                .validate(process, process.memory_floor_for(config, web_runs))?;
        }
        let floors = config.memory_floors_for(web_runs);
        if let Some(limit) = resources.memory
            && floors > limit.get()
        {
            return Err(ResourcesError::FloorsPastLimit {
                floors,
                limit: limit.get(),
            });
        }
        if let Some(limit) = supervisor_memory
            && floors > limit
        {
            return Err(ResourcesError::FloorsPastLimit { floors, limit });
        }
        let total = [resources.memory.map(NonZeroU64::get), supervisor_memory]
            .into_iter()
            .flatten()
            .fold(host_memory, u64::min);
        let processes = std::array::from_fn(|at| {
            let process = Process::VARIANTS[at];
            resources.of(process).limits(
                process,
                process.memory_floor_for(config, web_runs),
                total,
                process.max_threads(config),
            )
        });
        Ok(Self { processes })
    }

    pub fn of(&self, process: Process) -> ProcessLimits {
        self.processes[process as usize]
    }

    /// Returns the server's `memory.low`: its processes' together.
    pub fn memory_low(&self) -> u64 {
        self.processes
            .iter()
            .filter_map(|limits| limits.memory_low)
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KIB: u64 = 1 << 10;
    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;
    const MESSAGE: u64 = 64 << 10;

    fn config(extra: &str) -> ServerConfig {
        ServerConfig::for_test(extra)
    }

    fn floor_of(held: u64) -> u64 {
        16 * MIB + held + (held / 10).max(16 * MIB)
    }

    #[test]
    fn a_floor_is_what_a_process_holds_idle_and_what_its_configuration_lets_it() {
        let config = config("");
        let floor = |process: Process| process.memory_floor(&config);
        assert_eq!(
            floor(Process::IngestFront),
            floor_of(256 * MIB + 2 * 4096 * 2 * MESSAGE)
        );
        assert_eq!(
            floor(Process::QueryFront),
            floor_of(128 * (4 * 2 + 7) * MESSAGE)
        );
        assert_eq!(floor(Process::Indexer), floor_of(8 * MIB + MIB));
        assert_eq!(floor(Process::QueryWorker), floor_of(16 * MIB));
        assert_eq!(floor(Process::Admin), 32 * MIB);
        assert_eq!(floor(Process::Metrics), 32 * MIB);
        assert_eq!(
            Process::Metrics.memory_floor(&self::config("[starter]\nmetrics_max_topics = 0\n")),
            32 * MIB
        );
        assert_eq!(
            Process::Metrics.memory_floor(&self::config("[starter]\nmetrics_max_topics = 64\n")),
            32 * MIB
        );
        assert_eq!(
            Process::Metrics.memory_floor(&self::config("[starter]\nmetrics_max_topics = 128\n")),
            32 * MIB
        );
        assert_eq!(floor(Process::IngestKeyHolder), 32 * MIB);
        assert_eq!(floor(Process::QueryKeyHolder), 32 * MIB);
        let small = self::config("[ingest.front]\nmemory_budget = 4194304\nmax_connections = 16\n");
        assert_eq!(
            Process::IngestFront.memory_floor(&small),
            floor_of(4 * MIB + 2 * 16 * 2 * MESSAGE)
        );
    }

    #[test]
    fn a_floor_allows_16_mib_past_what_it_counts_up_to_160_mib_and_a_tenth_past_that() {
        let indexer = |batch: u64| {
            Process::Indexer.memory_floor(&config(&format!("[indexer]\nbatch_bytes = {batch}\n")))
        };
        assert_eq!(indexer(9 * MIB), 16 * MIB + 10 * MIB + 16 * MIB);
        assert_eq!(indexer(159 * MIB), 16 * MIB + 160 * MIB + 16 * MIB);
        assert_eq!(indexer(169 * MIB), 16 * MIB + 170 * MIB + 17 * MIB);
        assert_eq!(indexer(1023 * MIB), 16 * MIB + 1024 * MIB + 1024 * MIB / 10);
    }

    #[test]
    fn the_backup_servers_floor_grows_with_its_calls_in_flight_and_its_batches() {
        let record = MIB + 8 * KIB;
        let read = 4 * MIB + 8192 * 5 * KIB + MIB;
        let floor = |extra: &str| Process::Backup.memory_floor(&config(extra));
        let call = config("").backup_frame() as u64;
        assert!(8 * call + record < read, "{call}");
        assert_eq!(floor(""), floor_of(8 * 4 * MIB + read));
        assert_eq!(
            floor("[backup]\nin_flight_bytes = 67108864\n"),
            floor_of(8 * 64 * MIB + read)
        );
        assert_eq!(
            floor("[backup]\nbatch_bytes = 8388608\nin_flight_bytes = 67108864\n"),
            floor_of(8 * 64 * MIB + 8 * 8 * MIB + record)
        );
        let small = "[backup]\nbatch_bytes = 1\nin_flight_bytes = 2\n";
        let call = config(small).backup_frame() as u64;
        assert!(call > record, "{call}");
        assert_eq!(floor(small), floor_of(8 * call + read));
    }

    #[test]
    fn a_floor_saturates_rather_than_wraps() {
        let connections = "[query.front]\nmax_connections = 1125899906842624\n";
        let huge = config(connections);
        assert_eq!(Process::QueryFront.memory_floor(&huge), u64::MAX);
        assert_eq!(huge.memory_floors(), u64::MAX);
        let capped = config(&format!("{connections}[resources]\nmemory = {GIB}\n"));
        let error = capped.validate_resources().unwrap_err();
        assert!(
            matches!(
                error,
                ResourcesError::FloorsPastLimit {
                    floors: u64::MAX,
                    ..
                }
            ),
            "{error}"
        );
    }

    #[test]
    fn processes_whose_memory_grows_with_the_topics_take_shares_of_the_host() {
        let config = config("");
        let limits = Limits::new(&config, None, 16 * GIB).unwrap();
        assert_eq!(limits.of(Process::Indexer).memory, 16 * GIB * 2 / 5);
        assert_eq!(limits.of(Process::QueryWorker).memory, 16 * GIB * 2 / 5);
        let ingest = limits.of(Process::IngestWorker);
        assert_eq!(ingest.memory, 16 * GIB / 5);
        let floor = Process::IngestWorker.memory_floor(&config);
        assert_eq!(ingest.memory_low, Some(floor));
        assert_eq!(limits.memory_low(), floor);
        let front = limits.of(Process::IngestFront);
        assert_eq!(front.memory, Process::IngestFront.memory_floor(&config));
        assert_eq!(front.memory_low, None);
        assert_eq!(limits.of(Process::Indexer).cpu_weight.get(), 50);
        assert_eq!(limits.of(Process::QueryWorker).cpu_weight.get(), 100);
    }

    #[test]
    fn a_process_may_run_its_threads_and_four_more() {
        let pids_max = |extra: &str| {
            let config = config(extra);
            let limits = Limits::new(&config, None, 16 * GIB).unwrap();
            Process::VARIANTS
                .iter()
                .map(|&process| (process, limits.of(process).pids_max))
                .collect::<Vec<_>>()
        };
        let threads = |process| match process {
            Process::IngestFront | Process::QueryFront => 2 + 256 + 256,
            Process::Indexer | Process::QueryWorker => 3,
            Process::IngestWorker | Process::Verifier => 2,
            _ => 1,
        };
        for (process, pids_max) in pids_max("") {
            assert_eq!(pids_max, threads(process) + 4, "{process:?}");
        }
        let lanes = pids_max("[query.worker]\nlanes = 7\n");
        assert!(lanes.contains(&(Process::QueryWorker, 12)), "{lanes:?}");
        let all = pids_max("");
        let without_web: u64 = all
            .iter()
            .filter(|(p, _)| *p != Process::Web)
            .map(|(_, max)| *max)
            .sum();
        let with_web: u64 = all.iter().map(|(_, max)| *max).sum();
        assert_eq!(without_web, 1097);
        assert_eq!(with_web, 1102);
    }

    #[test]
    fn web_and_query_front_mux_floors_count_only_when_web_runs() {
        let no_web = config("");
        let with_web = config("[listen]\nweb = \"/tmp/taipe-web.sock\"\n");
        let base_qf = floor_of(128 * (4 * 2 + 7) * MESSAGE);
        let mux_qf = floor_of(128 * (4 * 2 + 7) * MESSAGE + 64 * 64 * KIB + 512 * KIB);
        let web_floor = floor_of(64 * 80 * KIB + 512 * KIB);

        assert_eq!(Process::QueryFront.memory_floor(&no_web), base_qf);
        assert_eq!(Process::QueryFront.memory_floor(&with_web), mux_qf);
        assert_eq!(Process::Web.memory_floor(&with_web), web_floor);
        assert_eq!(
            with_web.memory_floors(),
            no_web.memory_floors() - base_qf + mux_qf + web_floor
        );

        let activated = Limits::new_for(&no_web, true, None, 16 * GIB).unwrap();
        assert_eq!(activated.of(Process::QueryFront).memory, mux_qf);
        assert_eq!(activated.of(Process::Web).memory, web_floor);

        let tight = config(&format!(
            "[resources]\nmemory = {}\n",
            no_web.memory_floors()
        ));
        tight.validate().unwrap();
        assert!(Limits::new_for(&tight, false, None, 16 * GIB).is_ok());
        assert!(matches!(
            Limits::new_for(&tight, true, None, 16 * GIB),
            Err(ResourcesError::FloorsPastLimit { .. })
        ));

        let restore_with_web = config(&format!(
            "[listen]\nweb = \"/tmp/taipe-web.sock\"\n\
             [resources]\nmemory = {}\n\
             [resources.query-front]\nmemory = {base_qf}\n",
            no_web.memory_floors()
        ));
        assert!(restore_with_web.validate().is_err());
        assert!(restore_with_web.validate_for(false).is_ok());
        assert!(Limits::new_for(&restore_with_web, false, None, 16 * GIB).is_ok());
    }

    #[test]
    fn the_units_tasks_max_is_above_the_processes_limits_and_the_starter_by_default() {
        let config = config("");
        let starter = 1;
        let needed = Process::VARIANTS
            .iter()
            .map(|&process| process.max_threads(&config))
            .sum::<u64>()
            + starter;
        for (name, unit) in [
            (
                "taipe-server.service",
                include_str!("../../../packaging/systemd/taipe-server.service"),
            ),
            (
                "taipe-server-restore.service",
                include_str!("../../../packaging/systemd/taipe-server-restore.service"),
            ),
        ] {
            let max: u64 = unit
                .lines()
                .find_map(|line| line.strip_prefix("TasksMax="))
                .unwrap()
                .parse()
                .unwrap();
            assert!(max >= needed, "{name}: TasksMax={max} below {needed}");
        }
    }

    #[test]
    fn the_tightest_of_the_limits_is_shared() {
        let config = config(&format!("[resources]\nmemory = {}\n", 4 * GIB));
        let tight = Limits::new(&config, Some(2 * GIB), 16 * GIB).unwrap();
        assert_eq!(tight.of(Process::Indexer).memory, 2 * GIB * 2 / 5);
        let host = Limits::new(&config, None, 3 * GIB).unwrap();
        assert_eq!(host.of(Process::QueryWorker).memory, 3 * GIB * 2 / 5);
        let configured = Limits::new(&config, None, 16 * GIB).unwrap();
        assert_eq!(configured.of(Process::QueryWorker).memory, 4 * GIB * 2 / 5);
    }

    #[test]
    fn a_process_set_explicitly_or_short_of_its_floor_is_given_that() {
        let config = config(&format!(
            "[resources.indexer]\nmemory = {}\ncpu_weight = 7\n\
             [resources.query-worker]\nmemory_share = 0.001\n\
             [resources.admin]\nmemory_share = 0.5\n",
            100 * MIB
        ));
        config.validate().unwrap();
        let limits = Limits::new(&config, None, 4 * GIB).unwrap();
        let indexer = limits.of(Process::Indexer);
        assert_eq!((indexer.memory, indexer.cpu_weight.get()), (100 * MIB, 7));
        assert_eq!(
            limits.of(Process::QueryWorker).memory,
            Process::QueryWorker.memory_floor(&config)
        );
        assert_eq!(limits.of(Process::Admin).memory, 2 * GIB);
    }

    #[test]
    fn a_memory_at_its_floor_is_taken() {
        let floor = Process::Indexer.memory_floor(&config(""));
        let config = config(&format!("[resources.indexer]\nmemory = {floor}\n"));
        config.validate().unwrap();
        let limits = Limits::new(&config, None, 16 * GIB).unwrap();
        assert_eq!(limits.of(Process::Indexer).memory, floor);
    }

    #[test]
    fn floors_past_the_servers_limit_are_refused() {
        let config = config(&format!("[resources]\nmemory = {}\n", 256 * MIB));
        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains("268435456 bytes is below"), "{error}");
        let unset = self::config("");
        let error = Limits::new(&unset, Some(256 * MIB), 16 * GIB).unwrap_err();
        assert!(
            matches!(error, ResourcesError::FloorsPastLimit { floors, limit }
                if floors == unset.memory_floors() && limit == 256 * MIB),
            "{error}"
        );
        assert!(Limits::new(&unset, None, 256 * MIB).is_ok());
    }

    #[test]
    fn settings_out_of_range_are_refused() {
        for (extra, expected) in [
            ("[resources]\ncpus = 0.0\n", "resources.cpus"),
            ("[resources]\ncpus = nan\n", "resources.cpus"),
            ("[resources]\ncpus = 65537.0\n", "resources.cpus"),
            (
                "[resources.indexer]\nmemory_share = 1.5\n",
                "resources.indexer.memory_share",
            ),
            (
                "[resources.query-acl]\nmemory_share = 0.0\n",
                "resources.query-acl.memory_share",
            ),
            (
                "[resources.indexer]\nmemory = 1073741824\nmemory_share = 0.5\n",
                "resources.indexer sets both",
            ),
            (
                "[resources.admin]\ncpu_weight = 10001\n",
                "resources.admin.cpu_weight",
            ),
            (
                "[resources.ingest-front]\nmemory = 1048576\n",
                "resources.ingest-front.memory",
            ),
        ] {
            let config = config(extra);
            let error = config.validate().unwrap_err().to_string();
            assert!(error.starts_with(expected), "{extra}: {error}");
        }
        let fits = config(
            "[resources]\ncpus = 65536.0\n[resources.admin]\ncpu_weight = 10000\nmemory_share = 1.0\n",
        );
        fits.validate().unwrap();
    }

    #[test]
    fn a_process_the_server_does_not_run_is_refused() {
        let error = toml::from_str::<ServerConfig>(
            "data = \"/data\"\nkey = \"key\"\n[ingest.worker]\nrules = []\n\
             [resources.indexr]\nmemory = 1\n",
        )
        .unwrap_err();
        assert!(error.to_string().contains("indexr"), "{error}");
    }
}
