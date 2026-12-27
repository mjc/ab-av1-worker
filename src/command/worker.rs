use crate::command::worker_protocol::{
    ActiveJobPayload, AnnouncePayload, CRF_SEARCH_TOPIC, CancelPayload, Capabilities, ClientEvent,
    ClientFrame, ControlAction, ControlPayload, ControlState, ControlStatePayload,
    CrfSearchCompletedPayload, CrfSearchProgressPayload, CrfSearchResultPayload,
    EncodeCompletedPayload, EncodeProgressPayload, ErrorReplyPayload, FailureReportPayload,
    HeartbeatPayload, JobAssignedPayload, JobKind, JobTimingPayload, PullWorkPayload, ReplyBody,
    ServerPushFrame, ServerReply, TransferFailurePayload, TransferProgressPayload, TransferSpec,
    TransferStage, TransferStartedPayload, WorkStatus,
};
use crate::command::worker_timing::JobClock;
use crate::command::worker_transfer::{Chunk, ChunkReceiver};
use crate::command::{crf_search, encode, sample_encode};
use crate::ffprobe::Ffprobe;
use crate::process::{ProcessExitError, managed::ProcessScope};
use anyhow::{Context, Result, anyhow, bail};
use clap::{Parser, ValueEnum};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    any::Any,
    collections::{HashMap, VecDeque},
    fs, io,
    io::Read,
    num::NonZeroU64,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use sysinfo::{Disks, Pid, ProcessesToUpdate, System};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{Error as WsError, Message},
    tungstenite::{client::IntoClientRequest, http::header::ORIGIN, protocol::WebSocketConfig},
};
use tracing::{debug, info, trace, warn};

const PHOENIX_VSN: &str = "2.0.0";
const SUPPORTED_PROTOCOL_VERSION: u64 = 1;
const RECONNECT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const TRANSFER_CHUNK_MAGIC: &[u8; 4] = b"RAV1";
const TRANSFER_CHUNK_VERSION: u8 = 1;
const TRANSFER_CHUNK_TYPE: u8 = 1;
const TRANSFER_CHUNK_HEADER_LEN: usize = 52;
const MAX_TRANSFER_FRAME_BYTES: usize = 640 * 1024 * 1024;
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
const EVENT_ACK_TIMEOUT: Duration = Duration::from_secs(30);
const HTTP_TRANSFER_PROGRESS_INTERVAL: Duration = Duration::from_millis(500);
const HTTP_TRANSFER_RESPONSE_TIMEOUT: Duration = Duration::from_secs(30);
const HTTP_TRANSFER_BODY_GRACE_SECS: u64 = 300;
const HTTP_TRANSFER_MIN_BYTES_PER_SECOND: u64 = 1024 * 1024;
const HTTP_TRANSFER_MAX_ATTEMPTS: u32 = 5;
const HTTP_TRANSFER_RETRY_DELAY: Duration = Duration::from_millis(500);
static HEARTBEAT_SYSTEM: OnceLock<Mutex<System>> = OnceLock::new();

fn reconnect_handshake_timeout(offline_job_timeout: Duration) -> Duration {
    offline_job_timeout.min(RECONNECT_HANDSHAKE_TIMEOUT)
}

#[derive(Debug)]
struct TransferGate {
    state: Mutex<ControlState>,
    changed: Condvar,
}

impl TransferGate {
    fn running() -> Self {
        Self {
            state: Mutex::new(ControlState::Running),
            changed: Condvar::new(),
        }
    }

    fn set(&self, state: ControlState) {
        *self.state.lock().expect("transfer gate lock") = state;
        self.changed.notify_all();
    }

    fn wait_until_running(&self) -> io::Result<()> {
        let mut state = self.state.lock().expect("transfer gate lock");
        while *state == ControlState::Paused {
            state = self.changed.wait(state).expect("transfer gate wait");
        }
        if *state == ControlState::Stopped {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "worker transfer stopped",
            ));
        }
        Ok(())
    }
}

struct ControlledReader<R> {
    inner: R,
    gate: Arc<TransferGate>,
}

#[derive(Debug, thiserror::Error)]
#[error("worker output delivery failed")]
struct OutputDeliveryFailure;

// ureq's body timeout is a total budget, not an idle timeout; budget large media at 1 MiB/s.
fn http_transfer_body_timeout(size_bytes: u64) -> Duration {
    let minimum_transfer_seconds = size_bytes.div_ceil(HTTP_TRANSFER_MIN_BYTES_PER_SECOND);
    Duration::from_secs(minimum_transfer_seconds.saturating_add(HTTP_TRANSFER_BODY_GRACE_SECS))
}

fn worker_http_agent(body_size_bytes: u64) -> ureq::Agent {
    let body_timeout = Some(http_transfer_body_timeout(body_size_bytes));

    ureq::Agent::config_builder()
        .timeout_recv_response(Some(HTTP_TRANSFER_RESPONSE_TIMEOUT))
        .timeout_recv_body(body_timeout)
        .timeout_send_body(body_timeout)
        .build()
        .into()
}

fn retry_http_transfer(attempt: u32, error: &ureq::Error) -> bool {
    if attempt >= HTTP_TRANSFER_MAX_ATTEMPTS {
        return false;
    }
    match error {
        ureq::Error::StatusCode(status) => *status == 429 || *status >= 500,
        ureq::Error::Io(_) | ureq::Error::Timeout(_) | ureq::Error::ConnectionFailed => true,
        _ => false,
    }
}

fn retry_http_error(attempt: u32, error: &anyhow::Error, gate: &TransferGate) -> bool {
    if attempt >= HTTP_TRANSFER_MAX_ATTEMPTS {
        return false;
    }
    if *gate.state.lock().expect("transfer gate lock") == ControlState::Stopped {
        return false;
    }
    if let Some(error) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<ureq::Error>())
    {
        return retry_http_transfer(attempt, error);
    }
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<io::Error>())
        .is_some_and(|error| {
            matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::UnexpectedEof
                    | io::ErrorKind::TimedOut
                    | io::ErrorKind::BrokenPipe
            )
        })
}

fn wait_http_retry(attempt: u32, gate: &TransferGate) -> io::Result<()> {
    let multiplier = 1_u32 << attempt.saturating_sub(1).min(4);
    let mut state = gate.state.lock().expect("transfer gate lock");
    let deadline = std::time::Instant::now() + HTTP_TRANSFER_RETRY_DELAY * multiplier;
    loop {
        if *state == ControlState::Stopped {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "worker transfer stopped",
            ));
        }
        if *state == ControlState::Paused {
            state = gate.changed.wait(state).expect("transfer gate wait");
            continue;
        }
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return Ok(());
        }
        let (next_state, _) = gate
            .changed
            .wait_timeout(state, remaining)
            .expect("transfer gate wait");
        state = next_state;
    }
}

impl<R: Read> Read for ControlledReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.gate.wait_until_running()?;
        self.inner.read(buffer)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BytesPerSecond(Option<NonZeroU64>);

impl BytesPerSecond {
    #[must_use]
    fn from_elapsed(received_bytes: u64, elapsed: Duration) -> Self {
        let elapsed_secs = elapsed.as_secs().max(1);
        Self(NonZeroU64::new(received_bytes / elapsed_secs))
    }

    #[must_use]
    fn get(self) -> u64 {
        self.0.map_or(0, NonZeroU64::get)
    }

    #[must_use]
    fn eta(self, remaining_bytes: u64) -> Option<u64> {
        self.0
            .map(|bytes_per_second| remaining_bytes / bytes_per_second.get())
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct TransferProgressMetrics {
    received_bytes: u64,
    expected_bytes: u64,
    percent: f64,
    bytes_per_second: BytesPerSecond,
    eta: Option<u64>,
}

impl TransferProgressMetrics {
    #[must_use]
    fn new(expected_bytes: u64, received_bytes: u64, elapsed: Duration) -> Self {
        let bytes_per_second = BytesPerSecond::from_elapsed(received_bytes, elapsed);
        let remaining_bytes = expected_bytes.saturating_sub(received_bytes);
        let percent = if expected_bytes == 0 {
            100.0
        } else {
            100.0 * received_bytes as f64 / expected_bytes as f64
        };

        Self {
            received_bytes,
            expected_bytes,
            percent,
            bytes_per_second,
            eta: bytes_per_second.eta(remaining_bytes),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[value(rename_all = "kebab-case")]
pub(crate) enum WorkerMode {
    #[default]
    CrfSearch,
    Encode,
    Both,
    Weighted,
}

impl WorkerMode {
    #[must_use]
    const fn as_str(self) -> &'static str {
        match self {
            Self::CrfSearch => "crf-search",
            Self::Encode => "encode",
            Self::Both => "both",
            Self::Weighted => "weighted",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WorkerCapacity {
    logical_cpus: usize,
    mode: WorkerMode,
    max_active_jobs: Option<std::num::NonZeroUsize>,
}

impl WorkerCapacity {
    #[must_use]
    const fn new(
        logical_cpus: usize,
        mode: WorkerMode,
        max_active_jobs: Option<std::num::NonZeroUsize>,
    ) -> Self {
        Self {
            logical_cpus,
            mode,
            max_active_jobs,
        }
    }

    #[must_use]
    fn detect(mode: WorkerMode, max_active_jobs: Option<std::num::NonZeroUsize>) -> Self {
        let logical_cpus =
            std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        Self::new(logical_cpus, mode, max_active_jobs)
    }

    #[must_use]
    const fn max_active_jobs(self) -> usize {
        if matches!(self.mode, WorkerMode::Weighted) {
            return 1;
        }
        if let Some(max_active_jobs) = self.max_active_jobs {
            return max_active_jobs.get();
        }

        match self.mode {
            WorkerMode::CrfSearch | WorkerMode::Encode | WorkerMode::Weighted => 1,
            WorkerMode::Both => {
                if self.logical_cpus > 8 {
                    2
                } else {
                    1
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WorkScheduler {
    crf_searches_per_encode: std::num::NonZeroUsize,
    crf_searches_since_encode: usize,
}

impl WorkScheduler {
    const fn new(crf_searches_per_encode: std::num::NonZeroUsize) -> Self {
        Self {
            crf_searches_per_encode,
            crf_searches_since_encode: 0,
        }
    }

    const fn preferred(self) -> JobKind {
        if self.crf_searches_since_encode < self.crf_searches_per_encode.get() {
            JobKind::CrfSearch
        } else {
            JobKind::Encode
        }
    }

    const fn record_assignment(&mut self, job_type: JobKind) {
        match job_type {
            JobKind::CrfSearch => {
                self.crf_searches_since_encode = self.crf_searches_since_encode.saturating_add(1);
            }
            JobKind::Encode => self.crf_searches_since_encode = 0,
        }
    }
}

/// Connect to a Reencodarr websocket worker endpoint and request one job.
#[derive(Parser, Debug, Clone)]
pub struct Args {
    /// Reencodarr base URL, e.g. http://127.0.0.1:4000
    #[arg(long, env = "REENCODARR_WORKER_CONNECT_URL")]
    connect: String,

    /// Worker authentication token.
    #[arg(long, env = "REENCODARR_WORKER_TOKEN")]
    token: String,

    /// Client worker id announced to Reencodarr.
    #[arg(long, env = "REENCODARR_WORKER_ID")]
    worker_id: String,

    /// Worker version announced to Reencodarr.
    #[arg(long, default_value = env!("CARGO_PKG_VERSION"))]
    version: String,

    /// Protocol version announced to Reencodarr.
    #[arg(long, default_value_t = SUPPORTED_PROTOCOL_VERSION)]
    protocol_version: u64,

    /// Exit after the first work poll instead of running as a long-lived worker.
    #[arg(long)]
    once: bool,

    /// Use a local file instead of waiting for the server to transfer one over the socket.
    #[arg(long)]
    local_path: Option<PathBuf>,

    /// Job kinds this worker accepts.
    #[arg(long = "worker-mode", alias = "mode", default_value = "both")]
    worker_mode: WorkerMode,

    /// Maximum jobs to run concurrently (not supported in weighted mode).
    #[arg(long, env = "AB_AV1_WORKER_MAX_ACTIVE_JOBS")]
    max_active_jobs: Option<std::num::NonZeroUsize>,

    /// CRF search jobs selected for each encode job in weighted mode.
    #[arg(long, env = "AB_AV1_WORKER_CRF_SEARCHES_PER_ENCODE")]
    crf_searches_per_encode: Option<std::num::NonZeroUsize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerConfig {
    connect: String,
    token: String,
    worker_id: String,
    version: String,
    protocol_version: u64,
    once: bool,
    local_path: Option<PathBuf>,
    worker_mode: WorkerMode,
    max_active_jobs: Option<std::num::NonZeroUsize>,
    crf_searches_per_encode: Option<std::num::NonZeroUsize>,
}

impl TryFrom<Args> for WorkerConfig {
    type Error = anyhow::Error;

    fn try_from(
        Args {
            connect,
            token,
            worker_id,
            version,
            protocol_version,
            once,
            local_path,
            worker_mode,
            max_active_jobs,
            crf_searches_per_encode,
        }: Args,
    ) -> Result<Self> {
        if worker_mode != WorkerMode::Weighted && crf_searches_per_encode.is_some() {
            bail!("--crf-searches-per-encode requires --worker-mode weighted");
        }
        if worker_mode == WorkerMode::Weighted && crf_searches_per_encode.is_none() {
            bail!("--worker-mode weighted requires --crf-searches-per-encode");
        }
        if worker_mode == WorkerMode::Weighted && max_active_jobs.is_some() {
            bail!(
                "--max-active-jobs is not supported with --worker-mode weighted; \
                 run multiple worker processes for parallel weighted workers"
            );
        }

        Ok(Self {
            connect,
            token,
            worker_id,
            version,
            protocol_version,
            once,
            local_path,
            worker_mode,
            max_active_jobs,
            crf_searches_per_encode,
        })
    }
}

impl WorkerConfig {
    fn crf_searches_per_encode(&self) -> std::num::NonZeroUsize {
        self.crf_searches_per_encode
            .unwrap_or(std::num::NonZeroUsize::MIN)
    }
}

#[must_use]
fn initial_pull_work_payload(mode: WorkerMode) -> PullWorkPayload {
    PullWorkPayload {
        input_missing: false,
        job_type: Some(match mode {
            WorkerMode::CrfSearch | WorkerMode::Both | WorkerMode::Weighted => JobKind::CrfSearch,
            WorkerMode::Encode => JobKind::Encode,
        }),
    }
}

#[derive(Debug, PartialEq)]
pub struct WorkerSession {
    pub assigned_worker_id: String,
    pub negotiated_protocol_version: u64,
    pub work_status: String,
    pub assigned_job: Option<crate::command::worker_protocol::JobAssignedPayload>,
}

#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug, Clone)]
struct WorkerJob {
    assignment: crate::command::worker_protocol::JobAssignedPayload,
    input_dir: PathBuf,
    input_path: PathBuf,
    clock: Arc<Mutex<JobClock>>,
    /// Shared with the running task. Replay stops requesting a chunk restart once this is set.
    input_ready: Arc<AtomicBool>,
}

#[cfg_attr(not(test), allow(dead_code))]
impl WorkerJob {
    fn new(
        assignment: crate::command::worker_protocol::JobAssignedPayload,
        input_dir: PathBuf,
        input_path: PathBuf,
    ) -> Self {
        let accumulated = Duration::from_millis(assignment.active_milliseconds);
        Self {
            assignment,
            input_dir,
            input_path,
            clock: Arc::new(Mutex::new(JobClock::restore(accumulated, Instant::now()))),
            input_ready: Arc::new(AtomicBool::new(false)),
        }
    }

    fn input_path(&self) -> &Path {
        &self.input_path
    }

    fn set_clock_state(&self, state: ControlState) {
        self.clock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .set_state(state, Instant::now());
    }

    fn timing_payload(&self) -> JobTimingPayload {
        let elapsed = self
            .clock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .elapsed(Instant::now());
        JobTimingPayload {
            job_id: self.assignment.job_id.clone(),
            video_id: self.assignment.video_id,
            job_type: self.assignment.job_type,
            active_milliseconds: elapsed
                .as_millis()
                .min(9_223_372_036_854_775_807)
                .try_into()
                .unwrap_or(9_223_372_036_854_775_807),
        }
    }

    fn crf_search_config(&self) -> Result<crf_search::CrfSearchConfig> {
        let mut argv = self.assignment.crf_search_args.clone();
        if argv.is_empty() {
            bail!(
                "job {} missing crf_search_args; server must provide CRF search arguments",
                self.assignment.job_id
            );
        }

        if argv.first().is_some_and(|arg| arg == "ab-av1") {
            argv.remove(0);
        }
        if argv.first().is_some_and(|arg| arg == "crf-search") {
            argv.remove(0);
        }
        argv.insert(0, "crf-search".into());

        let mut config = crf_search::CrfSearchConfig::from(crf_search::Args::try_parse_from(argv)?);
        config.args.input = self.input_path().to_path_buf();
        config.sample.temp_dir = Some(self.input_dir.clone());
        Ok(config)
    }

    fn encode_config(&self) -> Result<encode::EncodeConfig> {
        let mut argv = self.assignment.encode_args.clone();
        if argv.is_empty() {
            bail!(
                "job {} missing encode_args; server must provide encode arguments",
                self.assignment.job_id
            );
        }
        if argv.first().is_some_and(|arg| arg == "ab-av1") {
            argv.remove(0);
        }
        if argv.first().is_none_or(|arg| arg != "encode") {
            argv.insert(0, "encode".into());
        }

        let input = self.input_path().display().to_string();
        if let Some(index) = argv.iter().position(|arg| arg == "--input" || arg == "-i") {
            let value = argv
                .get_mut(index + 1)
                .context("encode_args input flag has no value")?;
            *value = input;
        } else {
            argv.extend(["--input".into(), input]);
        }
        let shared_output = self.assignment.output_shared_path.clone();
        if let Some(index) = argv.iter().position(|arg| arg == "--output" || arg == "-o") {
            let value = argv
                .get_mut(index + 1)
                .context("encode_args output flag has no value")?;
            let output_path = if let Some(shared_output) = shared_output.as_deref() {
                PathBuf::from(shared_output)
            } else {
                let output_name = Path::new(value)
                    .file_name()
                    .context("encode_args output path has no filename")?;
                self.input_dir.join(output_name)
            };
            *value = output_path.display().to_string();
        } else if let Some(shared_output) = shared_output {
            argv.extend(["--output".into(), shared_output]);
        }

        Ok(encode::EncodeConfig::from(encode::Args::try_parse_from(
            argv,
        )?))
    }

    fn local_output_path(&self) -> Option<PathBuf> {
        if self.assignment.job_type != JobKind::Encode {
            return None;
        }

        if let Some(value) = flagged_arg(&self.assignment.encode_args, &["--output", "-o"]) {
            return Path::new(value)
                .file_name()
                .map(|name| self.input_dir.join(name));
        }

        // Cleanup has no probe, so an omitted --output keeps the non-image default beside the input.
        let encoder_name =
            flagged_arg(&self.assignment.encode_args, &["--encoder", "-e"]).unwrap_or("libsvtav1");
        let encoder: crate::command::args::Encoder = encoder_name.parse().ok()?;
        let file_name = encode::default_output_name(self.input_path(), &encoder, false)
            .file_name()?
            .to_owned();
        Some(self.input_dir.join(file_name))
    }

    fn progress_payload(
        &self,
        crf: f32,
        status: &sample_encode::Status,
    ) -> CrfSearchProgressPayload {
        CrfSearchProgressPayload {
            job_id: self.assignment.job_id.clone(),
            video_id: self.assignment.video_id,
            percent: (status.progress.clamp(0.0, 1.0) * 100.0),
            filename: self.assignment.source_name.clone(),
            eta: None,
            fps: status.fps,
            crf,
            sample_num: status.sample,
            total_samples: status.samples,
        }
    }

    fn crf_result_payload(
        &self,
        sample: &crf_search::Sample,
        chosen: bool,
    ) -> CrfSearchResultPayload {
        CrfSearchResultPayload {
            job_id: self.assignment.job_id.clone(),
            video_id: self.assignment.video_id,
            source_name: self.assignment.source_name.clone(),
            crf: sample.crf,
            vmaf_score: sample.enc.vmaf_score,
            xpsnr_score: sample.enc.xpsnr_score,
            predicted_encode_size: sample.enc.predicted_encode_size,
            encode_percent: sample.enc.encode_percent,
            predicted_encode_time_secs: sample.enc.predicted_encode_time.as_secs_f64(),
            from_cache: sample.enc.from_cache,
            score: sample.enc.single_score(),
            percent: sample.enc.encode_percent,
            size: sample.enc.predicted_encode_size,
            time: sample.enc.predicted_encode_time.as_secs_f64(),
            params: json!({ "encoder": "libsvtav1", "preset": 8 }),
            target: self.assignment.target_vmaf,
            chosen,
        }
    }

    fn failure_payload(&self, error: &anyhow::Error) -> FailureReportPayload {
        let exit_code = error
            .chain()
            .find_map(|cause| cause.downcast_ref::<ProcessExitError>())
            .and_then(ProcessExitError::code)
            .unwrap_or(crate::FAILURE_EXIT_CODE);
        let no_good_crf =
            error
                .chain()
                .find_map(|cause| match cause.downcast_ref::<crf_search::Error>() {
                    Some(crf_search::Error::NoGoodCrf { last }) => Some(last),
                    Some(crf_search::Error::Other(_)) | None => None,
                });
        let max_encoded_percent = self
            .crf_search_config()
            .ok()
            .map(|config| config.max_encoded_percent.get());
        let category = match (no_good_crf, max_encoded_percent) {
            (Some(last), Some(max)) if last.enc.encode_percent > max => "size_limits",
            (Some(_), _) => "crf_optimization",
            (None, _) => "process_failure",
        };
        let code = match category {
            "size_limits" => "SIZE_LIMIT".to_owned(),
            "crf_optimization" => "CRF_NOT_FOUND".to_owned(),
            _ => format!("EXIT_{exit_code}"),
        };
        let argv = match self.assignment.job_type {
            JobKind::CrfSearch => &self.assignment.crf_search_args,
            JobKind::Encode => &self.assignment.encode_args,
        };

        FailureReportPayload {
            job_id: self.assignment.job_id.clone(),
            video_id: self.assignment.video_id,
            stage: match self.assignment.job_type {
                JobKind::CrfSearch => "crf_search",
                JobKind::Encode => "encoding",
            }
            .into(),
            category: category.into(),
            message: error.to_string(),
            code,
            context: json!({
                "job_id": self.assignment.job_id,
                "source_name": self.assignment.source_name,
                "exit_code": exit_code,
                "error_chain": format!("{error:#}"),
                "argv": argv,
                "encode_percent": no_good_crf.map(|last| last.enc.encode_percent),
                "max_encoded_percent": max_encoded_percent,
            }),
            retriable: false,
            stderr_excerpt: Some(format!("{error:#}")),
        }
    }

    fn control_state_payload(
        &self,
        control: &ControlPayload,
        state: ControlState,
    ) -> ControlStatePayload {
        ControlStatePayload {
            state,
            active_video_id: Some(self.assignment.video_id),
            job_id: Some(self.assignment.job_id.clone()),
            command_id: control.command_id.clone(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct WorkerJobReportState {
    #[serde(skip_serializing_if = "Option::is_none")]
    control_state: Option<ControlStatePayload>,
    #[serde(skip_serializing_if = "Option::is_none")]
    heartbeat: Option<HeartbeatPayload>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transfer_progress: Option<TransferProgressPayload>,
    #[serde(skip_serializing_if = "Option::is_none")]
    crf_progress: Option<CrfSearchProgressPayload>,
    #[serde(skip_serializing_if = "Option::is_none")]
    encode_progress: Option<crate::command::worker_protocol::EncodeProgressPayload>,
    #[serde(skip_serializing_if = "Option::is_none")]
    encode_completed: Option<EncodeCompletedPayload>,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure: Option<FailureReportPayload>,
    #[serde(skip_serializing_if = "Option::is_none")]
    crf_completed: Option<CrfSearchCompletedPayload>,
    crf_results: Vec<CrfSearchResultPayload>,
    /// Chunks replaced the HTTP download and have not arrived. Reconnect still asks while the old file is on disk.
    #[serde(skip)]
    chunk_restart: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerJobOutcome {
    Completed,
    Stopped,
}

#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
struct PendingJob {
    job: WorkerJob,
    receiver: Option<ChunkReceiver>,
    transfer_started_at: Instant,
}

#[cfg_attr(not(test), allow(dead_code))]
impl PendingJob {
    fn waiting(job: WorkerJob) -> Self {
        Self {
            job,
            receiver: None,
            transfer_started_at: Instant::now(),
        }
    }

    fn input_path(&self) -> &Path {
        self.job.input_path()
    }

    fn ensure_receiver(&mut self, chunk_size_bytes: u64) -> Result<()> {
        if self.receiver.is_some() {
            return Ok(());
        }

        self.open_receiver(chunk_size_bytes)
    }

    fn restart_receiver(&mut self, chunk_size_bytes: u64) -> Result<()> {
        self.receiver.take();
        self.open_receiver(chunk_size_bytes)
    }

    fn open_receiver(&mut self, chunk_size_bytes: u64) -> Result<()> {
        let input_path = self.job.input_path().to_path_buf();
        let input_dir = self.job.input_dir.clone();
        let size_bytes = self.job.assignment.size_bytes;
        self.receiver = Some(
            ChunkReceiver::new(input_path, &input_dir, Some(size_bytes), chunk_size_bytes)
                .context("prepare worker input transfer")?,
        );
        self.transfer_started_at = Instant::now();
        Ok(())
    }

    fn apply_raw_chunk(&mut self, chunk: TransferChunk) -> Result<()> {
        if chunk.transfer_id != self.job.assignment.job_id {
            bail!(
                "chunk transfer job mismatch: expected {}, got {}",
                self.job.assignment.job_id,
                chunk.transfer_id
            );
        }
        if chunk.video_id != self.job.assignment.video_id {
            bail!(
                "chunk transfer video mismatch: expected {}, got {}",
                self.job.assignment.video_id,
                chunk.video_id
            );
        }
        if chunk.total_bytes != self.job.assignment.size_bytes {
            bail!(
                "chunk transfer size mismatch: expected {}, got {}",
                self.job.assignment.size_bytes,
                chunk.total_bytes
            );
        }
        if self.receiver.is_none() {
            self.ensure_receiver(chunk.bytes.len() as u64)
                .context("prepare worker input transfer from first chunk")?;
        }
        let offset = self
            .receiver
            .as_ref()
            .expect("pending receiver")
            .received_bytes();
        if offset.saturating_add(chunk.bytes.len() as u64) != chunk.bytes_sent {
            bail!(
                "chunk {} size mismatch: expected cumulative {}, got {}",
                chunk.chunk_index,
                chunk.bytes_sent,
                offset.saturating_add(chunk.bytes.len() as u64)
            );
        }

        let receiver = self.receiver.as_mut().expect("pending receiver");
        receiver.push(Chunk {
            index: chunk.chunk_index,
            offset,
            bytes: chunk.bytes,
            checksum: chunk.crc32,
        })?;
        Ok(())
    }

    fn transfer_progress_payload(
        &self,
        chunk_index: u64,
        total_chunks: u64,
    ) -> TransferProgressPayload {
        let received_bytes = self
            .receiver
            .as_ref()
            .map(ChunkReceiver::received_bytes)
            .unwrap_or(self.job.assignment.size_bytes);
        let progress = TransferProgressMetrics::new(
            self.job.assignment.size_bytes,
            received_bytes,
            self.transfer_started_at.elapsed(),
        );

        TransferProgressPayload {
            job_id: self.job.assignment.job_id.clone(),
            transfer_id: self.job.assignment.job_id.clone(),
            video_id: self.job.assignment.video_id,
            filename: self.job.assignment.source_name.clone(),
            received_bytes: progress.received_bytes,
            expected_bytes: Some(progress.expected_bytes),
            percent: progress.percent,
            bytes_per_second: progress.bytes_per_second.get(),
            eta: progress.eta,
            chunk_index,
            total_chunks,
        }
    }

    fn finish(&mut self) -> Result<()> {
        let final_path = self.input_path().to_path_buf();
        let receiver = self.receiver.take().context("missing chunk receiver")?;
        let written = receiver
            .finish(Some(self.job.assignment.size_bytes), None)
            .context("finalize worker input transfer")?;
        if written != final_path {
            bail!(
                "transfer finished at unexpected path: expected {}, got {}",
                final_path.display(),
                written.display()
            );
        }
        Ok(())
    }
}

fn flagged_arg<'a>(args: &'a [String], flags: &[&str]) -> Option<&'a str> {
    args.windows(2)
        .rev()
        .find(|pair| flags.contains(&pair[0].as_str()))
        .map(|pair| pair[1].as_str())
}

fn heartbeat_payload(path: &Path, active_video_id: Option<u64>) -> HeartbeatPayload {
    let system = HEARTBEAT_SYSTEM.get_or_init(|| {
        let mut system = System::new_all();
        system.refresh_cpu_all();
        Mutex::new(system)
    });
    let mut system = system.lock().expect("heartbeat system lock");
    system.refresh_cpu_all();
    system.refresh_memory();

    let pid = Pid::from_u32(std::process::id());
    system.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
    let memory_rss_bytes = system.process(pid).map(|process| process.memory());

    let disks = Disks::new_with_refreshed_list();
    let disk = disks
        .iter()
        .filter(|disk| path.starts_with(disk.mount_point()))
        .max_by_key(|disk| disk.mount_point().as_os_str().len());

    HeartbeatPayload {
        cpu_percent: Some(system.global_cpu_usage()),
        memory_rss_bytes,
        memory_total_bytes: Some(system.total_memory()),
        disk_free_bytes: disk.map(|disk| disk.available_space()),
        disk_total_bytes: disk.map(|disk| disk.total_space()),
        active_video_id,
    }
}

fn worker_job_input_dir(job_id: &str) -> PathBuf {
    std::env::temp_dir().join(format!("ab-av1-worker-{}", job_id))
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
struct JoinResponse {
    worker_id: String,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
struct AnnounceResponse {
    accepted: bool,
    protocol_version: u64,
}

#[derive(Debug, Clone, Copy)]
struct WorkerRuntime {
    reconnect_base_delay: Duration,
    reconnect_max_delay: Duration,
    offline_job_timeout: Duration,
    max_pulls: Option<usize>,
}

impl Default for WorkerRuntime {
    fn default() -> Self {
        Self {
            reconnect_base_delay: Duration::from_secs(1),
            reconnect_max_delay: Duration::from_secs(30),
            offline_job_timeout: Duration::from_secs(90),
            max_pulls: None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ReconnectBackoff {
    current: Duration,
    base: Duration,
    max: Duration,
}

impl ReconnectBackoff {
    fn new(base: Duration, max: Duration) -> Self {
        Self {
            current: base,
            base,
            max,
        }
    }

    fn next_delay(&mut self) -> Duration {
        let delay = self.current;
        self.current = self.current.saturating_mul(2).min(self.max);
        delay
    }

    fn reset(&mut self) {
        self.current = self.base;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerJobPhase {
    AwaitingInput(InputDelivery),
    InputReady,
    CrfSearching,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InputDelivery {
    Http,
    Resend,
    Websocket,
}

fn worker_job_phase(job: &WorkerJob, local_path: Option<&Path>) -> Result<WorkerJobPhase> {
    if job.input_path().exists() {
        return match job.assignment.status {
            WorkStatus::JobAssigned => Ok(WorkerJobPhase::InputReady),
            WorkStatus::JobInProgress => Ok(WorkerJobPhase::CrfSearching),
            WorkStatus::NoWork => bail!(
                "assigned job {} has invalid no_work status",
                job.assignment.job_id
            ),
        };
    }

    if local_path.is_some() {
        bail!(
            "local input path does not exist: {}",
            job.input_path().display()
        );
    }

    if job.assignment.transfer.is_some() {
        return Ok(WorkerJobPhase::AwaitingInput(InputDelivery::Http));
    }

    match job.assignment.status {
        WorkStatus::JobAssigned => Ok(WorkerJobPhase::AwaitingInput(InputDelivery::Websocket)),
        WorkStatus::JobInProgress => Ok(WorkerJobPhase::AwaitingInput(InputDelivery::Resend)),
        WorkStatus::NoWork => bail!(
            "assigned job {} has invalid no_work status",
            job.assignment.job_id
        ),
    }
}

#[derive(Debug)]
enum WorkerPush {
    Cancel(CancelPayload),
    Control(ControlPayload),
    Started(TransferStartedPayload),
    TransferFailed(TransferFailurePayload),
}

#[derive(Debug)]
enum WorkerFrame {
    Push(WorkerPush),
    Text(String),
    Binary(Vec<u8>),
    Ping(Vec<u8>),
}

#[derive(Debug)]
struct TransferChunk {
    transfer_id: String,
    video_id: u64,
    chunk_index: u64,
    total_chunks: u64,
    bytes_sent: u64,
    total_bytes: u64,
    crc32: u64,
    bytes: Vec<u8>,
}

type WorkerWriter = SplitSink<WorkerSocket, Message>;
type WorkerReader = SplitStream<WorkerSocket>;

#[derive(Debug)]
enum JobCommand {
    TransferStarted(TransferStartedPayload),
    TransferChunk(TransferChunk),
    ReplaceHttpInput {
        transfer: TransferSpec,
        size_bytes: u64,
    },
    TransferFailed(TransferFailurePayload),
    Control(ControlPayload),
    Cancel(CancelPayload),
}

enum MultiplexOutput {
    Event {
        job_id: String,
        event: ClientEvent,
        name: &'static str,
    },
    Done {
        job_id: String,
        result: anyhow::Result<WorkerJobOutcome>,
    },
    RequestInputResend {
        job_id: String,
    },
    /// Input phase finished, so a chunk restart no longer applies.
    InputReady {
        job_id: String,
    },
}

struct MultiplexJob {
    job: WorkerJob,
    command: UnboundedSender<JobCommand>,
    state: WorkerJobReportState,
    finished: bool,
    /// The coordinator discarded this attempt. The id stays reserved until its task finishes.
    cancelling: bool,
    replacement: Option<JobAssignedPayload>,
}

#[derive(Debug, Clone)]
struct PendingEventAck {
    job_id: String,
    name: &'static str,
    sent_at: Instant,
}

impl PendingEventAck {
    fn new(job_id: impl Into<String>, name: &'static str) -> Self {
        Self {
            job_id: job_id.into(),
            name,
            sent_at: Instant::now(),
        }
    }

    fn deadline(&self, timeout: Duration) -> Instant {
        self.sent_at + timeout
    }
}

struct MultiplexedWorker {
    next_ref: u64,
    writer: WorkerWriter,
    reader: WorkerReader,
    pending_frames: VecDeque<WorkerFrame>,
}

impl MultiplexedWorker {
    fn from_connected(worker: ConnectedWorker) -> Self {
        let ConnectedWorker {
            next_ref,
            socket,
            pending_frames,
            assigned_worker_id: _,
            negotiated_protocol_version: _,
        } = worker;
        let (writer, reader) = socket.split();
        Self {
            next_ref,
            writer,
            reader,
            pending_frames,
        }
    }

    async fn send_event(&mut self, event: ClientEvent) -> Result<String> {
        let reference = self.next_ref;
        self.next_ref += 1;
        send_json(&mut self.writer, ClientFrame::new(reference, event)).await?;
        Ok(reference.to_string())
    }

    async fn send_pull(&mut self, payload: PullWorkPayload) -> Result<String> {
        let reference = self.next_ref;
        self.next_ref += 1;
        send_json(
            &mut self.writer,
            ClientFrame::new(reference, ClientEvent::PullWork(payload)),
        )
        .await?;
        Ok(reference.to_string())
    }

    async fn send_pong(&mut self, payload: Vec<u8>) -> Result<()> {
        self.writer
            .send(Message::Pong(payload.into()))
            .await
            .context("send websocket pong")
    }

    async fn next_frame(&mut self) -> Result<WorkerFrame> {
        if let Some(frame) = self.pending_frames.pop_front() {
            return Ok(frame);
        }

        loop {
            match decode_worker_frame(self.reader.next().await)? {
                Some(WorkerFrame::Ping(payload)) => self.send_pong(payload).await?,
                Some(frame) => return Ok(frame),
                None => {}
            }
        }
    }
}

fn multiplex_event(
    output: &UnboundedSender<MultiplexOutput>,
    job_id: &str,
    event: ClientEvent,
    name: &'static str,
) -> bool {
    output
        .send(MultiplexOutput::Event {
            job_id: job_id.to_owned(),
            event,
            name,
        })
        .is_ok()
}

async fn run_multiplex_job(
    job: WorkerJob,
    mut commands: UnboundedReceiver<JobCommand>,
    output: UnboundedSender<MultiplexOutput>,
) {
    let job_id = job.assignment.job_id.clone();
    let mut cleanup_guard = WorkerInputCleanup::new(&job);
    let process_scope = ProcessScope::new(job_id.clone());
    let result = observe_multiplex_job(
        &process_scope,
        run_multiplex_job_inner(&job, &mut commands, &output),
    )
    .await;
    job.set_clock_state(ControlState::Stopped);
    if result.is_err() {
        let _ = process_scope.stop();
    }
    match cleanup_multiplex_worker_input(&job, &result) {
        Ok(()) => cleanup_guard.disarm(),
        Err(error) => {
            debug!(
                job_id = %job.assignment.job_id,
                error = %error,
                "failed to remove completed multiplexed worker job directory"
            );
        }
    }
    let _ = output.send(MultiplexOutput::Done { job_id, result });
}

async fn observe_multiplex_job<F>(
    process_scope: &ProcessScope,
    future: F,
) -> Result<WorkerJobOutcome>
where
    F: std::future::Future<Output = Result<WorkerJobOutcome>>,
{
    match AssertUnwindSafe(process_scope.run(future))
        .catch_unwind()
        .await
    {
        Ok(result) => result,
        Err(payload) => Err(anyhow!(
            "worker job panicked: {}",
            panic_message(payload.as_ref())
        )),
    }
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown panic")
        .to_owned()
}

struct WorkerInputCleanup {
    input_dir: Option<PathBuf>,
}

impl WorkerInputCleanup {
    fn new(job: &WorkerJob) -> Self {
        let input_dir = (job.input_dir == worker_job_input_dir(&job.assignment.job_id))
            .then(|| job.input_dir.clone());
        Self { input_dir }
    }

    fn disarm(&mut self) {
        self.input_dir = None;
    }
}

impl Drop for WorkerInputCleanup {
    fn drop(&mut self) {
        if let Some(input_dir) = self.input_dir.take() {
            let _ = fs::remove_dir_all(input_dir);
        }
    }
}

fn cleanup_multiplex_worker_input(
    job: &WorkerJob,
    outcome: &Result<WorkerJobOutcome>,
) -> Result<()> {
    if outcome.is_err() {
        if job.assignment.job_type == JobKind::Encode
            && outcome
                .as_ref()
                .unwrap_err()
                .chain()
                .any(|cause| cause.is::<OutputDeliveryFailure>())
            && job.assignment.output_transfer.is_some()
            && let Some(output_path) = job.local_output_path()
            && output_path.starts_with(&job.input_dir)
            && output_path.exists()
        {
            return remove_worker_input_except(job, &output_path);
        }
        return remove_worker_input(job);
    }
    if matches!(outcome, Ok(WorkerJobOutcome::Stopped)) {
        return remove_worker_input(job);
    }

    if matches!(outcome, Ok(WorkerJobOutcome::Completed)) {
        let retain_local_output = job.assignment.job_type == JobKind::Encode
            && job.assignment.output_transfer.is_none()
            && job.assignment.output_shared_path.is_none();
        if retain_local_output {
            if let Some(output_path) = job.local_output_path() {
                if output_path.starts_with(&job.input_dir) {
                    remove_worker_input_except(job, &output_path)?;
                } else {
                    remove_worker_input(job)?;
                }
            } else {
                remove_worker_input(job)?;
            }
        } else {
            remove_worker_input(job)?;
        }
    }
    Ok(())
}

fn apply_job_control(
    job: &WorkerJob,
    control: &ControlPayload,
    output: &UnboundedSender<MultiplexOutput>,
    process_scope: Option<&ProcessScope>,
    paused: &mut bool,
) -> Result<Option<WorkerJobOutcome>> {
    let (state, outcome) = match control.action {
        ControlAction::Pause => {
            if let Some(scope) = process_scope {
                scope.pause()?;
            }
            *paused = true;
            (ControlState::Paused, None)
        }
        ControlAction::Resume | ControlAction::Start => {
            if let Some(scope) = process_scope {
                scope.resume()?;
            }
            *paused = false;
            (ControlState::Running, None)
        }
        ControlAction::Stop => {
            if let Some(scope) = process_scope {
                scope.stop()?;
            }
            (ControlState::Stopped, Some(WorkerJobOutcome::Stopped))
        }
    };
    job.set_clock_state(state);
    let _ = multiplex_event(
        output,
        &job.assignment.job_id,
        ClientEvent::ControlState(job.control_state_payload(control, state)),
        "control_state",
    );
    Ok(outcome)
}

fn apply_transfer_control(
    job: &WorkerJob,
    control: &ControlPayload,
    output: &UnboundedSender<MultiplexOutput>,
    gate: &TransferGate,
    paused: &mut bool,
) -> Result<Option<WorkerJobOutcome>> {
    let outcome = apply_job_control(job, control, output, None, paused)?;
    gate.set(match control.action {
        ControlAction::Pause => ControlState::Paused,
        ControlAction::Resume | ControlAction::Start => ControlState::Running,
        ControlAction::Stop => ControlState::Stopped,
    });
    Ok(outcome)
}

async fn run_multiplex_job_inner(
    job: &WorkerJob,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
) -> Result<WorkerJobOutcome> {
    let phase = worker_job_phase(job, None)?;
    if matches!(phase, WorkerJobPhase::AwaitingInput(InputDelivery::Resend)) {
        let _ = output.send(MultiplexOutput::RequestInputResend {
            job_id: job.assignment.job_id.clone(),
        });
    }

    let awaiting_input = matches!(phase, WorkerJobPhase::AwaitingInput(_));
    if matches!(phase, WorkerJobPhase::AwaitingInput(InputDelivery::Http)) {
        let transfer = job
            .assignment
            .transfer
            .as_ref()
            .context("HTTP input transfer metadata missing")?;
        if let Some(outcome) = download_multiplex_input(
            job,
            transfer,
            job.assignment.size_bytes,
            commands,
            output,
            false,
        )
        .await?
        {
            return Ok(outcome);
        }
    } else if matches!(phase, WorkerJobPhase::AwaitingInput(_))
        && let Some(outcome) = receive_multiplex_input(job, commands, output).await?
    {
        return Ok(outcome);
    }
    job.input_ready.store(true, Ordering::Release);
    if awaiting_input {
        let _ = output.send(MultiplexOutput::InputReady {
            job_id: job.assignment.job_id.clone(),
        });
    }

    let probe = match probe_multiplex_input(job, commands, output).await? {
        Ok(probe) => probe,
        Err(outcome) => return Ok(outcome),
    };
    match job.assignment.job_type {
        JobKind::CrfSearch => run_multiplex_crf(job, probe, commands, output).await,
        JobKind::Encode => run_multiplex_encode(job, probe, commands, output).await,
    }
}

async fn probe_multiplex_input(
    job: &WorkerJob,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
) -> Result<std::result::Result<Arc<Ffprobe>, WorkerJobOutcome>> {
    let input = job.input_path().to_path_buf();
    let probe = async move { Arc::new(crate::ffprobe::probe_managed(&input).await) };
    drive_multiplex_probe(job, commands, output, probe).await
}

async fn drive_multiplex_probe<F>(
    job: &WorkerJob,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
    probe: F,
) -> Result<std::result::Result<Arc<Ffprobe>, WorkerJobOutcome>>
where
    F: std::future::Future<Output = Arc<Ffprobe>>,
{
    let process_scope = ProcessScope::new(job.assignment.job_id.clone());
    let probe = process_scope.run(probe);
    tokio::pin!(probe);
    let mut paused = false;
    loop {
        tokio::select! {
            result = &mut probe, if !paused => {
                return Ok(Ok(result));
            }
            command = commands.recv() => match command {
                Some(JobCommand::Control(control)) => {
                    if let Some(outcome) =
                        apply_job_control(job, &control, output, Some(&process_scope), &mut paused)?
                    {
                        if outcome == WorkerJobOutcome::Stopped
                            && process_scope.has_active_processes()
                        {
                            let _ = (&mut probe).await;
                        }
                        return Ok(Err(outcome));
                    }
                }
                Some(JobCommand::Cancel(cancel)) => {
                    process_scope.stop()?;
                    if process_scope.has_active_processes() {
                        let _ = (&mut probe).await;
                    }
                    bail!("worker job {} canceled: {}", cancel.job_id, cancel.reason);
                }
                Some(
                    JobCommand::TransferStarted(_)
                    | JobCommand::TransferChunk(_)
                    | JobCommand::ReplaceHttpInput { .. },
                ) => {}
                Some(JobCommand::TransferFailed(failure)) => {
                    bail!("worker input transfer failed for job {} at {:?}: {}", failure.job_id, failure.stage, failure.reason);
                }
                None => {
                    process_scope.stop()?;
                    if process_scope.has_active_processes() {
                        let _ = (&mut probe).await;
                    }
                    bail!("worker command channel closed while probing input");
                }
            }
        }
    }
}

enum InputStep {
    Done(Option<WorkerJobOutcome>),
    Http {
        transfer: TransferSpec,
        size_bytes: u64,
        paused: bool,
    },
    Websocket {
        paused: bool,
        started: Option<TransferStartedPayload>,
    },
}

async fn download_multiplex_input(
    job: &WorkerJob,
    transfer: &TransferSpec,
    expected_size: u64,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
    start_paused: bool,
) -> Result<Option<WorkerJobOutcome>> {
    drive_input_transfer(
        job,
        commands,
        output,
        InputStep::Http {
            transfer: transfer.clone(),
            size_bytes: expected_size,
            paused: start_paused,
        },
    )
    .await
}

async fn receive_multiplex_input(
    job: &WorkerJob,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
) -> Result<Option<WorkerJobOutcome>> {
    drive_input_transfer(
        job,
        commands,
        output,
        InputStep::Websocket {
            paused: false,
            started: None,
        },
    )
    .await
}

async fn drive_input_transfer(
    job: &WorkerJob,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
    mut step: InputStep,
) -> Result<Option<WorkerJobOutcome>> {
    loop {
        step = match step {
            InputStep::Done(outcome) => return Ok(outcome),
            InputStep::Http {
                transfer,
                size_bytes,
                paused,
            } => download_http_once(job, transfer, size_bytes, commands, output, paused).await?,
            InputStep::Websocket { paused, started } => {
                receive_chunks_once(job, commands, output, paused, started).await?
            }
        };
    }
}

async fn download_http_once(
    job: &WorkerJob,
    transfer: TransferSpec,
    expected_size: u64,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
    start_paused: bool,
) -> Result<InputStep> {
    let parent = job
        .input_path()
        .parent()
        .context("worker input has no parent")?;
    fs::create_dir_all(parent).context("create worker input directory")?;
    let part_path = parent.join(".ab-av1-http.part");
    let input_path = job.input_path().to_path_buf();
    let job_id = job.assignment.job_id.clone();
    let received = Arc::new(AtomicU64::new(0));
    let gate = Arc::new(TransferGate::running());
    if start_paused {
        gate.set(ControlState::Paused);
    }
    let copy_received = Arc::clone(&received);
    let copy_gate = Arc::clone(&gate);
    let copy_job_id = job_id.clone();
    let download_part = part_path.clone();
    let download_input = input_path.clone();
    let copy = tokio::task::spawn_blocking(move || -> Result<u64> {
        let mut attempt = 1;
        let bytes = loop {
            let result = (|| -> std::result::Result<u64, anyhow::Error> {
                copy_gate
                    .wait_until_running()
                    .context("wait to download worker input")?;
                let response = worker_http_agent(expected_size)
                    .get(&transfer.url)
                    .header(&transfer.auth.header, &transfer.auth.value)
                    .call()
                    .map_err(anyhow::Error::new)
                    .with_context(|| format!("HTTP input download failed for job {copy_job_id}"))?;
                let reader = ControlledReader {
                    inner: CountingReader {
                        inner: response.into_body().into_reader(),
                        received: Arc::clone(&copy_received),
                    },
                    gate: Arc::clone(&copy_gate),
                };
                let mut output_file = fs::File::create(&download_part)
                    .context("create HTTP worker input part file")?;
                let bytes = io::copy(&mut reader.take(expected_size), &mut output_file)
                    .context("write HTTP worker input")?;
                if expected_size > 0 && bytes != expected_size {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        format!("HTTP input download for job {copy_job_id} wrote {bytes} bytes, expected {expected_size}"),
                    ).into());
                }
                Ok(bytes)
            })();
            match result {
                Ok(bytes) => break bytes,
                Err(error) if retry_http_error(attempt, &error, &copy_gate) => {
                    // A partial body is safe to discard; each retry starts from byte zero.
                    let _ = fs::remove_file(&download_part);
                    copy_received.store(0, Ordering::Relaxed);
                    wait_http_retry(attempt, &copy_gate)
                        .context("wait before retrying HTTP input")?;
                    attempt += 1;
                    debug!(job_id = %copy_job_id, attempt, error = %error, "retrying HTTP input transfer");
                }
                Err(error) => return Err(error),
            }
        };
        fs::rename(&download_part, &download_input).context("move HTTP worker input into place")?;
        Ok(bytes)
    });
    let started_at = Instant::now();
    let mut progress = tokio::time::interval(HTTP_TRANSFER_PROGRESS_INTERVAL);
    progress.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tokio::pin!(copy);
    let mut paused = start_paused;
    // Hold a finished copy while the job is paused. Resume is what lets probe start.
    let mut finished_copy = false;
    loop {
        tokio::select! {
            biased;
            command = commands.recv() => match command {
                Some(JobCommand::Control(control)) => {
                    if let Some(outcome) =
                        apply_transfer_control(job, &control, output, &gate, &mut paused)?
                    {
                        if !finished_copy {
                            let _ = (&mut copy).await;
                        }
                        return Ok(InputStep::Done(Some(outcome)));
                    }
                    if finished_copy && !paused {
                        return Ok(InputStep::Done(None));
                    }
                }
                Some(JobCommand::Cancel(cancel)) => {
                    gate.set(ControlState::Stopped);
                    if !finished_copy {
                        let _ = (&mut copy).await;
                    }
                    bail!("worker job {} canceled: {}", cancel.job_id, cancel.reason);
                }
                Some(JobCommand::TransferChunk(_)) => {}
                Some(JobCommand::ReplaceHttpInput {
                    transfer,
                    size_bytes,
                }) => {
                    gate.set(ControlState::Stopped);
                    if !finished_copy {
                        let _ = (&mut copy).await;
                    }
                    let _ = fs::remove_file(&part_path);
                    let _ = fs::remove_file(&input_path);
                    return Ok(InputStep::Http {
                        transfer,
                        size_bytes,
                        paused,
                    });
                }
                Some(JobCommand::TransferStarted(started)) => {
                    gate.set(ControlState::Stopped);
                    if !finished_copy {
                        let _ = (&mut copy).await;
                    }
                    let _ = fs::remove_file(&part_path);
                    let _ = fs::remove_file(&input_path);
                    return Ok(InputStep::Websocket {
                        paused,
                        started: Some(started),
                    });
                }
                Some(JobCommand::TransferFailed(failure)) => {
                    gate.set(ControlState::Stopped);
                    if !finished_copy {
                        let _ = (&mut copy).await;
                    }
                    bail!("worker input transfer failed for job {} at {:?}: {}", failure.job_id, failure.stage, failure.reason);
                }
                None => {
                    gate.set(ControlState::Stopped);
                    if !finished_copy {
                        let _ = (&mut copy).await;
                    }
                    bail!("worker command channel closed while downloading input");
                }
            },
            _ = progress.tick() => {
                let bytes = received.load(Ordering::Relaxed);
                let _ = multiplex_event(
                    output,
                    &job_id,
                    ClientEvent::TransferProgress(http_transfer_progress_payload(
                        &job_id,
                        job.assignment.video_id,
                        &job.assignment.source_name,
                        expected_size,
                        bytes,
                        started_at,
                    )),
                    "transfer_progress",
                );
            },
            result = &mut copy, if !finished_copy => {
                result.context("join HTTP worker input download task")??;
                if paused {
                    finished_copy = true;
                } else {
                    return Ok(InputStep::Done(None));
                }
            }
        }
    }
}

async fn receive_chunks_once(
    job: &WorkerJob,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
    mut paused: bool,
    started: Option<TransferStartedPayload>,
) -> Result<InputStep> {
    let mut pending = PendingJob::waiting(job.clone());
    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut deferred = VecDeque::new();
    if let Some(started) = started {
        let command = JobCommand::TransferStarted(started);
        if paused {
            deferred.push_back(command);
        } else if apply_input_command(&mut pending, command, output)? {
            return Ok(InputStep::Done(None));
        }
    }

    loop {
        let deferred_command = (!paused).then(|| deferred.pop_front()).flatten();
        if let Some(command) = deferred_command {
            if apply_input_command(&mut pending, command, output)? {
                return Ok(InputStep::Done(None));
            }
            continue;
        }

        tokio::select! {
            command = commands.recv() => match command {
                Some(command @ (JobCommand::TransferStarted(_) | JobCommand::TransferChunk(_)))
                    if paused =>
                {
                    deferred.push_back(command);
                }
                Some(command @ (JobCommand::TransferStarted(_) | JobCommand::TransferChunk(_))) => {
                    if apply_input_command(&mut pending, command, output)? {
                        return Ok(InputStep::Done(None));
                    }
                }
                Some(JobCommand::Cancel(cancel)) => {
                    bail!("worker job {} canceled: {}", cancel.job_id, cancel.reason);
                }
                Some(JobCommand::Control(control)) => {
                    if let Some(outcome) =
                        apply_job_control(job, &control, output, None, &mut paused)?
                    {
                        return Ok(InputStep::Done(Some(outcome)));
                    }
                }
                Some(JobCommand::ReplaceHttpInput {
                    transfer,
                    size_bytes,
                }) => {
                    pending.receiver.take();
                    return Ok(InputStep::Http {
                        transfer,
                        size_bytes,
                        paused,
                    });
                }
                Some(JobCommand::TransferFailed(failure)) => {
                    bail!("worker input transfer failed for job {} at {:?}: {}", failure.job_id, failure.stage, failure.reason);
                }
                None => bail!("worker command channel closed while receiving input"),
            }
        }
    }
}

fn apply_input_command(
    pending: &mut PendingJob,
    command: JobCommand,
    output: &UnboundedSender<MultiplexOutput>,
) -> Result<bool> {
    match command {
        JobCommand::TransferStarted(started) => {
            pending.restart_receiver(started.chunk_size_bytes)?;
        }
        JobCommand::TransferChunk(chunk) => {
            let chunk_index = chunk.chunk_index;
            let total_chunks = chunk.total_chunks;
            pending.apply_raw_chunk(chunk)?;
            let progress = pending.transfer_progress_payload(chunk_index, total_chunks);
            let _ = multiplex_event(
                output,
                &pending.job.assignment.job_id,
                ClientEvent::TransferProgress(progress),
                "transfer_progress",
            );
            if pending.receiver.as_ref().is_some_and(|receiver| {
                receiver.received_bytes() == pending.job.assignment.size_bytes
            }) {
                pending.finish()?;
                return Ok(true);
            }
        }
        JobCommand::TransferFailed(failure) => {
            bail!(
                "worker input transfer failed for job {} at {:?}: {}",
                failure.job_id,
                failure.stage,
                failure.reason
            );
        }
        JobCommand::ReplaceHttpInput { .. } | JobCommand::Cancel(_) | JobCommand::Control(_) => {
            unreachable!("only input transfer commands are deferred")
        }
    }
    Ok(false)
}

async fn run_multiplex_crf(
    job: &WorkerJob,
    probe: Arc<Ffprobe>,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
) -> Result<WorkerJobOutcome> {
    let process_scope = ProcessScope::new(job.assignment.job_id.clone());
    process_scope
        .run(run_multiplex_crf_inner(
            job,
            probe,
            commands,
            output,
            &process_scope,
        ))
        .await
}

async fn run_multiplex_crf_inner(
    job: &WorkerJob,
    probe: Arc<Ffprobe>,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
    process_scope: &ProcessScope,
) -> Result<WorkerJobOutcome> {
    let mut crf_config = job.crf_search_config()?;
    crf_config.process_scope = Some(process_scope.clone());
    let mut run = std::pin::pin!(crf_search::run(crf_config, probe));
    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut paused = false;

    loop {
        tokio::select! {
            biased;
            command = commands.recv() => match command {
                Some(JobCommand::Cancel(cancel)) => {
                    process_scope.stop()?;
                    if process_scope.has_active_processes() {
                        while run.next().await.is_some() {}
                    }
                    bail!("worker job {} canceled: {}", cancel.job_id, cancel.reason);
                }
                Some(JobCommand::Control(control)) => {
                    if let Some(outcome) =
                        apply_job_control(job, &control, output, Some(process_scope), &mut paused)?
                    {
                        if outcome == WorkerJobOutcome::Stopped
                            && process_scope.has_active_processes()
                        {
                            while run.next().await.is_some() {}
                        }
                        return Ok(outcome);
                    }
                }
               Some(
                    JobCommand::TransferStarted(_)
                    | JobCommand::TransferChunk(_)
                    | JobCommand::ReplaceHttpInput { .. },
                ) => {}
                Some(JobCommand::TransferFailed(failure)) => {
                    bail!("worker input transfer failed for job {} at {:?}: {}", failure.job_id, failure.stage, failure.reason);
                }
               None => bail!("worker command channel closed while running CRF search"),
            },
            update = run.next(), if !paused => {
                match update {
                    Some(Ok(crf_search::Update::Done(best))) => {
                        job.set_clock_state(ControlState::Stopped);
                        let payload = job.crf_result_payload(&best, true);
                        let _ = multiplex_event(
                            output,
                            &job.assignment.job_id,
                            ClientEvent::CrfSearchResult(payload),
                            "crf_result",
                        );
                        let _ = multiplex_event(
                            output,
                            &job.assignment.job_id,
                            ClientEvent::CrfSearchCompleted(CrfSearchCompletedPayload {
                                job_id: job.assignment.job_id.clone(),
                                video_id: job.assignment.video_id,
                                result: "ok".into(),
                                chosen_crf: best.crf,
                                results: Vec::new(),
                            }),
                            "crf_search_completed",
                        );
                        return Ok(WorkerJobOutcome::Completed);
                    }
                    Some(Ok(crf_search::Update::Status { crf, sample, .. })) => {
                        let payload = job.progress_payload(crf, &sample);
                        let _ = multiplex_event(
                            output,
                            &job.assignment.job_id,
                            ClientEvent::CrfSearchProgress(payload),
                            "crf_progress",
                        );
                    }
                    Some(Ok(crf_search::Update::RunResult(sample))) => {
                        let payload = job.crf_result_payload(&sample, false);
                        let _ = multiplex_event(
                            output,
                            &job.assignment.job_id,
                            ClientEvent::CrfSearchResult(payload),
                            "crf_run_result",
                        );
                    }
                    Some(Ok(crf_search::Update::SampleResult { .. }))
                    | Some(Ok(crf_search::Update::SampleEncodeDone(_))) => {}
                    Some(Err(error)) => return Err(error.into()),
                    None => bail!("CRF search ended without a result"),
                }
            }
        }
    }
}

async fn run_multiplex_encode(
    job: &WorkerJob,
    probe: Arc<Ffprobe>,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
) -> Result<WorkerJobOutcome> {
    run_multiplex_encode_with_heartbeat_interval(job, probe, commands, output, HEARTBEAT_INTERVAL)
        .await
}

async fn run_multiplex_encode_with_heartbeat_interval(
    job: &WorkerJob,
    probe: Arc<Ffprobe>,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
    heartbeat_interval: Duration,
) -> Result<WorkerJobOutcome> {
    let process_scope = ProcessScope::new(job.assignment.job_id.clone());
    process_scope
        .run(run_multiplex_encode_inner(
            job,
            probe,
            commands,
            output,
            heartbeat_interval,
            &process_scope,
        ))
        .await
}

async fn run_multiplex_encode_inner(
    job: &WorkerJob,
    probe: Arc<Ffprobe>,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
    heartbeat_interval: Duration,
    process_scope: &ProcessScope,
) -> Result<WorkerJobOutcome> {
    let config = job.encode_config()?;
    let _ = multiplex_event(
        output,
        &job.assignment.job_id,
        ClientEvent::EncodeProgress(EncodeProgressPayload {
            job_id: job.assignment.job_id.clone(),
            video_id: job.assignment.video_id,
            percent: 0.0,
            fps: 0.0,
            eta: None,
            output_bytes: 0,
            output_percent: 0.0,
            throughput: None,
        }),
        "encode_progress",
    );

    let duration = probe.duration.as_ref().ok().copied();
    let input_bytes = fs::metadata(job.input_path())
        .map(|metadata| metadata.len())
        .unwrap_or_default();
    let progress_output = output.clone();
    let progress_job_id = job.assignment.job_id.clone();
    let progress_video_id = job.assignment.video_id;
    let run = encode::run_worker_with_progress(config, probe, move |fps, time, output_path| {
        let output_bytes = fs::metadata(output_path)
            .map(|metadata| metadata.len())
            .unwrap_or_default();
        let percent = duration.map_or(0.0, |duration| {
            (100.0 * time.as_secs_f64() / duration.as_secs_f64().max(0.001)).min(100.0)
        });
        let output_percent = if input_bytes == 0 {
            0.0
        } else {
            100.0 * output_bytes as f64 / input_bytes as f64
        };
        let _ = multiplex_event(
            &progress_output,
            &progress_job_id,
            ClientEvent::EncodeProgress(EncodeProgressPayload {
                job_id: progress_job_id.clone(),
                video_id: progress_video_id,
                percent,
                fps,
                eta: None,
                output_bytes,
                output_percent,
                throughput: Some(format!("{fps:.2} fps")),
            }),
            "encode_progress",
        );
    });
    let run_started = Arc::new(AtomicBool::new(false));
    let run_started_for_future = Arc::clone(&run_started);
    let run = async move {
        run_started_for_future.store(true, Ordering::Release);
        run.await
    };
    tokio::pin!(run);
    let mut heartbeat = tokio::time::interval(heartbeat_interval);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut paused = false;
    loop {
        tokio::select! {
            biased;
            command = commands.recv() => match command {
                Some(JobCommand::Cancel(cancel)) => {
                    process_scope.stop()?;
                    if process_scope.has_active_processes() {
                        let _ = (&mut run).await;
                    }
                    bail!("worker job {} canceled: {}", cancel.job_id, cancel.reason);
                }
                Some(JobCommand::Control(control)) => {
                    if let Some(outcome) =
                        apply_job_control(job, &control, output, Some(process_scope), &mut paused)?
                    {
                        if outcome == WorkerJobOutcome::Stopped
                            && process_scope.has_active_processes()
                        {
                            let _ = (&mut run).await;
                        }
                        return Ok(outcome);
                    }
                }
                Some(
                    JobCommand::TransferStarted(_)
                    | JobCommand::TransferChunk(_)
                    | JobCommand::ReplaceHttpInput { .. },
                ) => {}
                Some(JobCommand::TransferFailed(failure)) => {
                    bail!("worker input transfer failed for job {} at {:?}: {}", failure.job_id, failure.stage, failure.reason);
                }
                None => bail!("worker command channel closed while running encode"),
            },
            _ = heartbeat.tick() => {
                let _ = multiplex_event(
                    output,
                    &job.assignment.job_id,
                    ClientEvent::Heartbeat(heartbeat_payload(&job.input_dir, Some(job.assignment.video_id))),
                    "heartbeat",
                );
            }
            result = &mut run, if !paused || run_started.load(Ordering::Acquire) => {
                let (output_path, finished) = result?;
                let output_bytes = finished.metrics.output_bytes;
                let output_percent = finished.metrics.percent;
                let progress = EncodeProgressPayload {
                    job_id: job.assignment.job_id.clone(),
                    video_id: job.assignment.video_id,
                    percent: 100.0,
                    fps: 0.0,
                    eta: Some(0),
                    output_bytes,
                    output_percent,
                    throughput: None,
                };
                if let Some(transfer) = &job.assignment.output_transfer
                    && let Some(outcome) = upload_multiplex_output(
                        job,
                        &output_path,
                        transfer,
                        output_bytes,
                        commands,
                        output,
                        paused,
                    )
                    .await?
                    {
                        return Ok(outcome);
                    }
                job.set_clock_state(ControlState::Stopped);
                let _ = multiplex_event(
                    output,
                    &job.assignment.job_id,
                    ClientEvent::EncodeProgress(progress),
                    "encode_progress",
                );
                let _ = multiplex_event(
                    output,
                    &job.assignment.job_id,
                    ClientEvent::EncodeCompleted(EncodeCompletedPayload {
                        job_id: job.assignment.job_id.clone(),
                        video_id: job.assignment.video_id,
                        source_name: job.assignment.source_name.clone(),
                        output_path: output_path.display().to_string(),
                        output_bytes,
                        output_percent,
                    }),
                    "encode_completed",
                );
                return Ok(WorkerJobOutcome::Completed);
            }
        }
    }
}

async fn upload_multiplex_output(
    job: &WorkerJob,
    output_path: &Path,
    transfer: &crate::command::worker_protocol::TransferSpec,
    output_bytes: u64,
    commands: &mut UnboundedReceiver<JobCommand>,
    output: &UnboundedSender<MultiplexOutput>,
    initially_paused: bool,
) -> Result<Option<WorkerJobOutcome>> {
    let output_path = output_path.to_path_buf();
    let transfer = transfer.clone();
    let job_id = job.assignment.job_id.clone();
    let gate = Arc::new(TransferGate::running());
    if initially_paused {
        gate.set(ControlState::Paused);
    }
    let copy_gate = Arc::clone(&gate);
    let upload = tokio::task::spawn_blocking(move || -> Result<()> {
        let mut attempt = 1;
        loop {
            // Reopen the encoded file for every attempt so a failed request never resumes
            // from an uncertain body offset.
            copy_gate
                .wait_until_running()
                .context("wait to upload worker output")?;
            let file = fs::File::open(&output_path).with_context(|| {
                format!(
                    "open encoded output for upload for job {job_id}: {}",
                    output_path.display()
                )
            })?;
            let reader = ControlledReader {
                inner: file,
                gate: Arc::clone(&copy_gate),
            };
            match worker_http_agent(output_bytes)
                .put(&transfer.url)
                .header(&transfer.auth.header, &transfer.auth.value)
                .header("Content-Length", output_bytes.to_string())
                .send(ureq::SendBody::from_owned_reader(reader))
            {
                Ok(_) => break,
                Err(error)
                    if retry_http_transfer(attempt, &error)
                        && *copy_gate.state.lock().expect("transfer gate lock")
                            != ControlState::Stopped =>
                {
                    wait_http_retry(attempt, &copy_gate)
                        .context("wait before retrying HTTP output")?;
                    attempt += 1;
                    debug!(job_id = %job_id, attempt, error = %error, "retrying HTTP output transfer");
                }
                Err(error) => {
                    return Err(anyhow!(
                        "HTTP output upload failed for job {job_id}: {error}"
                    ));
                }
            }
        }
        Ok(())
    });
    tokio::pin!(upload);
    let mut paused = false;
    loop {
        tokio::select! {
            result = &mut upload => {
                if let Err(error) = result.context("join HTTP output upload task")? {
                    return Err(error.context(OutputDeliveryFailure));
                }
                return Ok(None);
            }
            command = commands.recv() => match command {
                Some(JobCommand::Control(control)) => {
                    if let Some(outcome) =
                        apply_transfer_control(job, &control, output, &gate, &mut paused)?
                    {
                        let _ = (&mut upload).await;
                        return Ok(Some(outcome));
                    }
                }
                Some(JobCommand::Cancel(cancel)) => {
                    gate.set(ControlState::Stopped);
                    let _ = (&mut upload).await;
                    bail!("worker job {} canceled: {}", cancel.job_id, cancel.reason);
                }
               Some(
                    JobCommand::TransferStarted(_)
                    | JobCommand::TransferChunk(_)
                    | JobCommand::ReplaceHttpInput { .. },
                ) => {}
                Some(JobCommand::TransferFailed(failure)) => {
                    bail!("worker input transfer failed for job {} at {:?}: {}", failure.job_id, failure.stage, failure.reason);
                }
               None => {
                    gate.set(ControlState::Stopped);
                    let _ = (&mut upload).await;
                    bail!("worker command channel closed while uploading output");
                }
            }
        }
    }
}

type WorkerSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct ConnectedWorker {
    assigned_worker_id: String,
    negotiated_protocol_version: u64,
    next_ref: u64,
    socket: WorkerSocket,
    pending_frames: VecDeque<WorkerFrame>,
}

impl ConnectedWorker {
    async fn connect(config: &WorkerConfig) -> Result<Self> {
        let capacity = WorkerCapacity::detect(config.worker_mode, config.max_active_jobs);
        let request_url = worker_websocket_url(&config.connect, &config.token)?;
        let mut request = request_url
            .clone()
            .into_client_request()
            .context("build websocket request")?;
        request.headers_mut().insert(
            ORIGIN,
            config
                .connect
                .trim_end_matches('/')
                .parse()
                .context("build websocket origin")?,
        );
        let (mut socket, _) = tokio_tungstenite::connect_async_with_config(
            request,
            Some(worker_websocket_config()),
            false,
        )
        .await
        .map_err(|error| websocket_connect_error(&request_url, error))?;

        let mut pending_frames = VecDeque::new();
        send_json(&mut socket, ClientFrame::new(1, ClientEvent::Join)).await?;
        let join: JoinResponse =
            expect_reply(&mut socket, "1", "phx_join", &mut pending_frames).await?;

        send_json(
            &mut socket,
            ClientFrame::new(
                2,
                ClientEvent::Announce(AnnouncePayload {
                    worker_id: config.worker_id.clone(),
                    hostname: local_hostname(),
                    protocol_version: config.protocol_version,
                    version: config.version.clone(),
                    capabilities: Capabilities {
                        crf_search: matches!(
                            config.worker_mode,
                            WorkerMode::CrfSearch | WorkerMode::Both | WorkerMode::Weighted
                        ),
                        encode: matches!(
                            config.worker_mode,
                            WorkerMode::Encode | WorkerMode::Both | WorkerMode::Weighted
                        ),
                        mode: config.worker_mode.as_str().into(),
                        logical_cpus: capacity.logical_cpus,
                        max_active_jobs: capacity.max_active_jobs(),
                        crf_searches_per_encode: config
                            .crf_searches_per_encode
                            .map(std::num::NonZeroUsize::get),
                    },
                }),
            ),
        )
        .await?;
        let announce: AnnounceResponse =
            expect_reply(&mut socket, "2", "announce", &mut pending_frames).await?;
        if !announce.accepted {
            bail!("worker announcement was not accepted");
        }

        Ok(Self {
            assigned_worker_id: join.worker_id,
            negotiated_protocol_version: announce.protocol_version,
            next_ref: 3,
            socket,
            pending_frames,
        })
    }

    async fn request_work(&mut self) -> Result<ServerReply> {
        self.request_work_with(PullWorkPayload::default()).await
    }

    async fn request_work_kind(&mut self, job_type: JobKind) -> Result<ServerReply> {
        self.request_work_with(PullWorkPayload {
            input_missing: false,
            job_type: Some(job_type),
        })
        .await
    }

    async fn request_work_with(&mut self, payload: PullWorkPayload) -> Result<ServerReply> {
        let request_ref = self.next_ref;
        self.next_ref += 1;
        let frame = ClientFrame::new(request_ref, ClientEvent::PullWork(payload));
        debug!(
            request_ref = request_ref,
            frame = %serde_json::to_string(&frame).context("serialize pull_work frame")?,
            "sending pull_work"
        );

        send_json(&mut self.socket, frame).await?;
        let expected_ref = request_ref.to_string();
        loop {
            match self.next_frame().await? {
                WorkerFrame::Push(WorkerPush::Control(_)) => {}
                WorkerFrame::Text(text) => {
                    if let Some(reply) = decode_expected_reply(&text, &expected_ref, "pull_work")? {
                        return reply;
                    }
                }
                WorkerFrame::Push(_) | WorkerFrame::Binary(_) | WorkerFrame::Ping(_) => {}
            }
        }
    }

    async fn next_frame(&mut self) -> Result<WorkerFrame> {
        if let Some(frame) = self.pending_frames.pop_front() {
            return Ok(frame);
        }

        loop {
            match decode_worker_frame(self.socket.next().await)? {
                Some(WorkerFrame::Ping(payload)) => {
                    self.socket
                        .send(Message::Pong(payload.into()))
                        .await
                        .context("send websocket pong")?;
                }
                Some(frame) => return Ok(frame),
                None => {}
            }
        }
    }
}

fn local_hostname() -> Option<String> {
    std::env::var("HOSTNAME").ok().or_else(|| {
        std::fs::read_to_string("/proc/sys/kernel/hostname")
            .ok()
            .map(|hostname| hostname.trim().to_owned())
            .filter(|hostname| !hostname.is_empty())
    })
}

fn remove_worker_input(job: &WorkerJob) -> Result<()> {
    if job.input_dir != worker_job_input_dir(&job.assignment.job_id) || !job.input_dir.exists() {
        return Ok(());
    }

    debug!(
        job_id = %job.assignment.job_id,
        input = %job.input_path().display(),
        "removing worker input"
    );
    fs::remove_dir_all(&job.input_dir)
        .with_context(|| format!("remove worker input directory {}", job.input_dir.display()))?;
    Ok(())
}

fn remove_worker_input_except(job: &WorkerJob, retained_path: &Path) -> Result<()> {
    if job.input_dir != worker_job_input_dir(&job.assignment.job_id) || !job.input_dir.exists() {
        return Ok(());
    }

    for entry in fs::read_dir(&job.input_dir)
        .with_context(|| format!("read worker input directory {}", job.input_dir.display()))?
    {
        let path = entry
            .with_context(|| format!("read worker input directory {}", job.input_dir.display()))?
            .path();
        if path == retained_path {
            continue;
        }

        if path.is_dir() {
            fs::remove_dir_all(&path)
                .with_context(|| format!("remove worker artifact {}", path.display()))?;
        } else {
            fs::remove_file(&path)
                .with_context(|| format!("remove worker artifact {}", path.display()))?;
        }
    }

    Ok(())
}

fn build_worker_job(
    assignment: crate::command::worker_protocol::JobAssignedPayload,
    local_path: Option<&Path>,
) -> Result<WorkerJob> {
    let input_dir = worker_job_input_dir(&assignment.job_id);
    fs::create_dir_all(&input_dir).context("create worker job dir")?;
    let input_path = local_path
        .map(Path::to_path_buf)
        .map(Ok)
        .unwrap_or_else(|| {
            offered_local_input(&assignment)
                .map(Ok)
                .unwrap_or_else(|| worker_job_input_path(&input_dir, &assignment))
        })?;
    Ok(WorkerJob::new(assignment, input_dir, input_path))
}

fn websocket_input_restart(job: &WorkerJob) -> JobCommand {
    let chunk_size = job.assignment.chunk_size_bytes.max(1);
    JobCommand::TransferStarted(TransferStartedPayload {
        chunk_size_bytes: chunk_size,
        size_bytes: job.assignment.size_bytes,
        source_name: job.assignment.source_name.clone(),
        status: job.assignment.status.as_str().into(),
        total_bytes: job.assignment.size_bytes,
        total_chunks: job.assignment.size_bytes.div_ceil(chunk_size),
        transfer_id: job.assignment.job_id.clone(),
        video_id: job.assignment.video_id,
    })
}

fn input_replacement_command(job: &WorkerJob, assignment: &JobAssignedPayload) -> JobCommand {
    match assignment.transfer.clone() {
        Some(transfer) => JobCommand::ReplaceHttpInput {
            transfer,
            size_bytes: assignment.size_bytes,
        },
        None => {
            let chunk_size = assignment.chunk_size_bytes.max(1);
            JobCommand::TransferStarted(TransferStartedPayload {
                chunk_size_bytes: chunk_size,
                size_bytes: assignment.size_bytes,
                source_name: assignment.source_name.clone(),
                status: assignment.status.as_str().into(),
                total_bytes: assignment.size_bytes,
                total_chunks: assignment.size_bytes.div_ceil(chunk_size),
                transfer_id: job.assignment.job_id.clone(),
                video_id: job.assignment.video_id,
            })
        }
    }
}

fn spawn_multiplex_job(
    assignment: JobAssignedPayload,
    jobs: &mut HashMap<String, MultiplexJob>,
    scheduler: &mut WorkScheduler,
    output: &UnboundedSender<MultiplexOutput>,
    local_path: Option<&Path>,
) -> Result<()> {
    scheduler.record_assignment(assignment.job_type);
    let job = build_worker_job(assignment, local_path)?;
    let job_id = job.assignment.job_id.clone();
    info!(
        %job_id,
        video_id = job.assignment.video_id,
        job_type = ?job.assignment.job_type,
        source_name = %job.assignment.source_name,
        "worker job assigned"
    );
    let (command, commands) = mpsc::unbounded_channel();
    let _ = multiplex_event(
        output,
        &job_id,
        ClientEvent::Heartbeat(heartbeat_payload(
            &job.input_dir,
            Some(job.assignment.video_id),
        )),
        "heartbeat",
    );
    tokio::task::spawn_local(run_multiplex_job(job.clone(), commands, output.clone()));
    jobs.insert(
        job_id,
        MultiplexJob {
            job,
            command,
            state: WorkerJobReportState::default(),
            finished: false,
            cancelling: false,
            replacement: None,
        },
    );
    Ok(())
}

fn accept_multiplex_assignment(
    assignment: JobAssignedPayload,
    resend_for: Option<String>,
    jobs: &mut HashMap<String, MultiplexJob>,
    scheduler: &mut WorkScheduler,
    output: &UnboundedSender<MultiplexOutput>,
    local_path: Option<&Path>,
) -> Result<()> {
    if let Some(job_id) = resend_for {
        if jobs.get(&job_id).is_some_and(|job| job.cancelling) {
            if let Some(job) = jobs.get_mut(&job_id) {
                job.replacement = Some(assignment);
            }
            return Ok(());
        }
        if let Some(job) = jobs.get_mut(&job_id) {
            if job.finished {
                return Ok(());
            }
            let command = input_replacement_command(&job.job, &assignment);
            if job.command.send(command).is_err() {
                return Ok(());
            }
            if job.job.input_ready.load(Ordering::Acquire) {
                job.state.chunk_restart = false;
            } else {
                job.state.chunk_restart = assignment.transfer.is_none();
            }
            job.job.assignment.transfer = assignment.transfer.clone();
        }
        return Ok(());
    }

    let job_id = assignment.job_id.clone();
    if jobs.get(&job_id).is_some_and(|job| job.cancelling) {
        if let Some(job) = jobs.get_mut(&job_id) {
            job.replacement = Some(assignment);
        }
        return Ok(());
    }
    if jobs.contains_key(&job_id) {
        return Ok(());
    }
    spawn_multiplex_job(assignment, jobs, scheduler, output, local_path)
}

fn release_cancelled_job(
    job_id: &str,
    jobs: &mut HashMap<String, MultiplexJob>,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
    scheduler: &mut WorkScheduler,
    output: &UnboundedSender<MultiplexOutput>,
    local_path: Option<&Path>,
) -> Result<bool> {
    if !jobs.get(job_id).is_some_and(|job| job.cancelling) {
        return Ok(false);
    }
    let replacement = jobs.get_mut(job_id).and_then(|job| job.replacement.take());
    jobs.remove(job_id);
    pending.retain(|_, (_, resend)| resend.as_deref() != Some(job_id));
    if let Some(assignment) = replacement {
        spawn_multiplex_job(assignment, jobs, scheduler, output, local_path)?;
    }
    Ok(true)
}

fn offered_local_input(
    assignment: &crate::command::worker_protocol::JobAssignedPayload,
) -> Option<PathBuf> {
    let args = match assignment.job_type {
        JobKind::CrfSearch => &assignment.crf_search_args,
        JobKind::Encode => &assignment.encode_args,
    };
    let path = args
        .windows(2)
        .find_map(|args| (args[0] == "--input").then(|| PathBuf::from(&args[1])))?;
    let metadata = path.metadata().ok()?;
    (metadata.is_file() && metadata.len() == assignment.size_bytes).then_some(path)
}

fn worker_job_input_path(
    input_dir: &Path,
    assignment: &crate::command::worker_protocol::JobAssignedPayload,
) -> Result<PathBuf> {
    let source_name = worker_source_file_name(assignment)?;
    let expected = input_dir.join(&source_name);
    if expected.exists() {
        return Ok(expected);
    }

    let mut candidates = Vec::new();
    for entry in fs::read_dir(input_dir).context("read worker job dir")? {
        let entry = entry.context("read worker job dir entry")?;
        let path = entry.path();
        let metadata = entry
            .metadata()
            .context("read worker job dir entry metadata")?;
        debug!(
            job_id = %assignment.job_id,
            path = %path.display(),
            is_file = metadata.is_file(),
            len = metadata.len(),
            expected_len = assignment.size_bytes,
            "found worker input dir entry"
        );
        if !metadata.is_file() || metadata.len() != assignment.size_bytes {
            continue;
        }
        if path
            .file_name()
            .is_some_and(|name| name == ".ab-av1-worker.part")
        {
            continue;
        }
        candidates.push(path);
    }

    match candidates.as_slice() {
        [path] => {
            debug!(
                job_id = %assignment.job_id,
                input = %path.display(),
                expected = %expected.display(),
                source_name = %assignment.source_name,
                "using existing completed worker input"
            );
            Ok(path.clone())
        }
        [] => {
            debug!(
                job_id = %assignment.job_id,
                expected = %expected.display(),
                source_name = %assignment.source_name,
                "no existing completed worker input found"
            );
            Ok(expected)
        }
        _ => {
            debug!(
                job_id = %assignment.job_id,
                expected = %expected.display(),
                source_name = %assignment.source_name,
                candidates = candidates.len(),
                "multiple existing worker inputs matched expected size"
            );
            Ok(expected)
        }
    }
}

fn worker_source_file_name(
    assignment: &crate::command::worker_protocol::JobAssignedPayload,
) -> Result<PathBuf> {
    let args = match assignment.job_type {
        JobKind::CrfSearch => &assignment.crf_search_args,
        JobKind::Encode => &assignment.encode_args,
    };
    Path::new(&assignment.source_name)
        .file_name()
        .map(PathBuf::from)
        .or_else(|| {
            args.windows(2)
                .find(|args| args[0] == "--input")
                .and_then(|args| Path::new(&args[1]).file_name().map(PathBuf::from))
        })
        .with_context(|| {
            format!(
                "job {} has no source filename in source_name or crf_search_args --input",
                assignment.job_id
            )
        })
}

struct CountingReader<R> {
    inner: R,
    received: Arc<AtomicU64>,
}

impl<R: Read> Read for CountingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(buf)?;
        self.received.fetch_add(read as u64, Ordering::Relaxed);
        Ok(read)
    }
}

fn http_transfer_progress_payload(
    job_id: &str,
    video_id: u64,
    filename: &str,
    expected_size: u64,
    received_bytes: u64,
    started_at: Instant,
) -> TransferProgressPayload {
    let progress =
        TransferProgressMetrics::new(expected_size, received_bytes, started_at.elapsed());

    TransferProgressPayload {
        job_id: job_id.to_owned(),
        transfer_id: job_id.to_owned(),
        video_id,
        filename: filename.to_owned(),
        received_bytes: progress.received_bytes,
        expected_bytes: Some(progress.expected_bytes),
        percent: progress.percent,
        bytes_per_second: progress.bytes_per_second.get(),
        eta: progress.eta,
        chunk_index: 0,
        total_chunks: 0,
    }
}

async fn wait_for_shutdown(shutdown: &mut tokio::sync::watch::Receiver<Option<&'static str>>) -> &'static str {
    loop {
        if let Some(reason) = *shutdown.borrow() {
            return reason;
        }
        if shutdown.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

pub async fn worker(
    config: WorkerConfig,
    mut shutdown: tokio::sync::watch::Receiver<Option<&'static str>>,
) -> Result<()> {
    if config.once {
        let session = tokio::select! {
            result = run_worker_session(&config) => result?,
            reason = wait_for_shutdown(&mut shutdown) => {
                info!(signal = reason, "worker shutting down cleanly");
                return Ok(());
            }
        };
        println!(
            "connected worker {} via {} and received {}",
            session.assigned_worker_id, session.negotiated_protocol_version, session.work_status
        );
        return Ok(());
    }

    run_worker_until_with_shutdown(&config, WorkerRuntime::default(), shutdown).await?;
    Ok(())
}

#[cfg(test)]
async fn run_worker_until(config: &WorkerConfig, runtime: WorkerRuntime) -> Result<()> {
    let (_tx, rx) = tokio::sync::watch::channel(None);
    run_worker_until_with_shutdown(config, runtime, rx).await
}

async fn run_worker_until_with_shutdown(
    config: &WorkerConfig,
    runtime: WorkerRuntime,
    mut shutdown: tokio::sync::watch::Receiver<Option<&'static str>>,
) -> Result<()> {
    let mut completed_pulls = 0usize;
    let mut reconnect_backoff =
        ReconnectBackoff::new(runtime.reconnect_base_delay, runtime.reconnect_max_delay);

    loop {
        if shutdown.borrow().is_some() {
            return Ok(());
        }
        match run_connected_worker(config, runtime, &mut completed_pulls, &mut shutdown).await {
            Ok(()) => {
                reconnect_backoff.reset();
                return Ok(());
            }
            Err(error) => {
                if shutdown.borrow().is_some() {
                    return Ok(());
                }
                eprintln!("worker connection lost: {error:#}");
                tokio::select! {
                    _ = tokio::time::sleep(reconnect_backoff.next_delay()) => {}
                    _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
                }
            }
        }
    }
}

async fn run_connected_worker(
    config: &WorkerConfig,
    runtime: WorkerRuntime,
    completed_pulls: &mut usize,
    shutdown: &mut tokio::sync::watch::Receiver<Option<&'static str>>,
) -> Result<()> {
    run_multiplexed_worker(config, runtime, completed_pulls, shutdown).await
}

async fn run_multiplexed_worker(
    config: &WorkerConfig,
    runtime: WorkerRuntime,
    completed_pulls: &mut usize,
    shutdown: &mut tokio::sync::watch::Receiver<Option<&'static str>>,
) -> Result<()> {
    let connected = tokio::select! {
        result = ConnectedWorker::connect(config) => result?,
        reason = wait_for_shutdown(shutdown) => {
            info!(signal = reason, "worker shutting down cleanly");
            return Ok(());
        }
    };
    let capacity = WorkerCapacity::detect(config.worker_mode, config.max_active_jobs);
    info!(
        worker_id = %connected.assigned_worker_id,
        protocol_version = connected.negotiated_protocol_version,
        mode = %config.worker_mode.as_str(),
        max_active_jobs = capacity.max_active_jobs(),
        "worker connected"
    );
    let mut connection = Some(MultiplexedWorker::from_connected(connected));
    let (output, mut outputs) = mpsc::unbounded_channel();
    let mut jobs: HashMap<String, MultiplexJob> = HashMap::new();
    let mut pending: HashMap<String, (JobKind, Option<String>)> = HashMap::new();
    let mut pending_acks: HashMap<String, PendingEventAck> = HashMap::new();
    let mut no_work = HashMap::new();
    // The ratio survives websocket reconnects but intentionally resets when the worker process does.
    let mut scheduler = WorkScheduler::new(config.crf_searches_per_encode());
    let mut reconnect = tokio::time::interval(runtime.reconnect_base_delay);
    reconnect.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    heartbeat.tick().await;
    let mut offline_deadline = None;
    loop {
        let schedule_ok = if let Some(worker) = connection.as_mut() {
            schedule_multiplex_pulls(
                worker,
                config.worker_mode,
                capacity.max_active_jobs(),
                &scheduler,
                &jobs,
                &mut pending,
                &no_work,
                &mut *completed_pulls,
                runtime.max_pulls,
            )
            .await?
        } else {
            true
        };

        let mut connection_lost = !schedule_ok;
        if schedule_ok && let Some(worker) = connection.as_mut() {
            let event_ack_deadline = next_event_ack_deadline(&pending_acks, EVENT_ACK_TIMEOUT);
            tokio::select! {
                    item = outputs.recv() => {
                        connection_lost = !handle_multiplex_output(
                            worker,
                            item,
                            &mut jobs,
                            &mut pending,
                            &mut pending_acks,
                            &mut scheduler,
                            &output,
                            config.local_path.as_deref(),
                        ).await?;
                    }
                    frame = worker.next_frame() => {
                        connection_lost = !handle_multiplex_frame(
                            frame,
                            &mut jobs,
                            &mut pending,
                            &mut no_work,
                            &mut pending_acks,
                            &mut scheduler,
                            &output,
                            completed_pulls,
                            config.local_path.as_deref(),
                        )?;
                    }
                    _ = heartbeat.tick() => {
                        connection_lost = !send_multiplex_heartbeat(
                            worker,
                            &jobs,
                            &mut pending_acks,
                        ).await;
                    }
                    _ = wait_for_deadline(event_ack_deadline) => {
                        warn!("worker channel acknowledgement timed out; reconnecting");
                        connection_lost = true;
                    }
                    _ = reconnect.tick() => {
                        no_work.clear();
                    }
                    reason = wait_for_shutdown(shutdown) => {
                        info!(signal = reason, active_jobs = jobs.len(), "worker shutting down cleanly");
                        cancel_and_drain_jobs(
                            &mut jobs,
                            &mut pending,
                            &mut outputs,
                            &mut scheduler,
                            &output,
                            config.local_path.as_deref(),
                            &format!("worker shutting down on {reason}"),
                            true,
                        )
                        .await?;
                        return Ok(());
                    }
            }
        }

        if schedule_ok && connection.is_none() {
            tokio::select! {
                item = outputs.recv() => {
                    let Some(item) = item else {
                        bail!("multiplexed worker output channel closed");
                    };
                    handle_multiplex_output_offline(
                        item,
                        &mut jobs,
                        &mut pending,
                        &mut scheduler,
                        &output,
                        config.local_path.as_deref(),
                    )?;
                }
                _ = reconnect.tick() => {
                    let handshake_timeout = reconnect_handshake_timeout(runtime.offline_job_timeout);
                    match tokio::time::timeout(handshake_timeout, ConnectedWorker::connect(config)).await {
                        Err(_) => {
                            trace!(?handshake_timeout, "multiplexed worker reconnect handshake timed out");
                        }
                        Ok(Ok(candidate)) => {
                            let worker_id = candidate.assigned_worker_id.clone();
                            let mut candidate = MultiplexedWorker::from_connected(candidate);
                            pending_acks.clear();
                            if replay_multiplex_jobs(
                                &mut candidate,
                                &jobs,
                                &mut pending,
                                &mut pending_acks,
                            )
                            .await
                            {
                                info!(
                                    %worker_id,
                                    active_jobs = jobs.len(),
                                    "worker reconnected"
                                );
                                connection = Some(candidate);
                                offline_deadline = None;
                                reconnect = tokio::time::interval(runtime.reconnect_base_delay);
                                reconnect.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                                heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
                                heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                                heartbeat.tick().await;
                            }
                        }
                        Ok(Err(error)) => {
                            trace!(error = %error, "multiplexed worker reconnect attempt failed");
                        }
                    }
                }
                _ = wait_for_deadline(offline_deadline) => {
                    expire_offline_jobs(
                        &mut jobs,
                        &mut pending,
                        &mut outputs,
                        &mut scheduler,
                        &output,
                        config.local_path.as_deref(),
                    )
                    .await?;
                    bail!("coordinator unavailable until worker job lease expired");
                }
                reason = wait_for_shutdown(shutdown) => {
                    info!(signal = reason, active_jobs = jobs.len(), "worker shutting down cleanly while offline");
                    cancel_and_drain_jobs(
                        &mut jobs,
                        &mut pending,
                        &mut outputs,
                        &mut scheduler,
                        &output,
                        config.local_path.as_deref(),
                        &format!("worker shutting down on {reason}"),
                        true,
                    )
                    .await?;
                    return Ok(());
                }
            }
        }

        if connection_lost {
            connection = None;
            if !jobs.is_empty() {
                offline_deadline = Some(Instant::now() + runtime.offline_job_timeout);
            }
            pending.clear();
            no_work.clear();
            pending_acks.clear();
        }

        if runtime.max_pulls.is_some_and(|max| *completed_pulls >= max) && jobs.is_empty() {
            return Ok(());
        }
    }
}

async fn wait_for_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => {
            tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
        }
        None => std::future::pending().await,
    }
}

fn next_event_ack_deadline(
    pending_acks: &HashMap<String, PendingEventAck>,
    timeout: Duration,
) -> Option<Instant> {
    pending_acks.values().map(|ack| ack.deadline(timeout)).min()
}

async fn send_multiplex_heartbeat(
    worker: &mut MultiplexedWorker,
    jobs: &HashMap<String, MultiplexJob>,
    pending_acks: &mut HashMap<String, PendingEventAck>,
) -> bool {
    if pending_acks.values().any(|ack| ack.name == "heartbeat") {
        return true;
    }

    for (job_id, job) in jobs.iter().filter(|(_, job)| !job.finished) {
        if !pending_acks
            .values()
            .any(|ack| ack.name == "job_timing" && ack.job_id == *job_id)
            && !send_multiplex_event(
                worker,
                ClientEvent::JobTiming(job.job.timing_payload()),
                job_id,
                "job_timing",
                pending_acks,
            )
            .await
        {
            return false;
        }
    }

    let active_job = jobs.values().find(|job| !job.finished);
    let path = worker_heartbeat_path(active_job);
    let active_video_id = active_job.map(|job| job.job.assignment.video_id);

    match worker
        .send_event(ClientEvent::Heartbeat(heartbeat_payload(
            &path,
            active_video_id,
        )))
        .await
    {
        Ok(reference) => {
            pending_acks.insert(reference, PendingEventAck::new("", "heartbeat"));
            true
        }
        Err(error) => {
            debug!(error = %error, "multiplexed worker heartbeat failed");
            false
        }
    }
}

fn worker_heartbeat_path(active_job: Option<&MultiplexJob>) -> PathBuf {
    active_job
        .map(|job| job.job.input_dir.clone())
        .unwrap_or_else(std::env::temp_dir)
}

async fn expire_offline_jobs(
    jobs: &mut HashMap<String, MultiplexJob>,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
    outputs: &mut UnboundedReceiver<MultiplexOutput>,
    scheduler: &mut WorkScheduler,
    output: &UnboundedSender<MultiplexOutput>,
    local_path: Option<&Path>,
) -> Result<()> {
    cancel_and_drain_jobs(
        jobs,
        pending,
        outputs,
        scheduler,
        output,
        local_path,
        "worker job lease expired while coordinator was unavailable",
        false,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn cancel_and_drain_jobs(
    jobs: &mut HashMap<String, MultiplexJob>,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
    outputs: &mut UnboundedReceiver<MultiplexOutput>,
    scheduler: &mut WorkScheduler,
    output: &UnboundedSender<MultiplexOutput>,
    local_path: Option<&Path>,
    reason: &str,
    ignore_closed_channel: bool,
) -> Result<()> {
    for job in jobs.values_mut() {
        job.replacement = None;
    }
    for (job_id, job) in &*jobs {
        if !job.finished {
            let send_result = job.command.send(JobCommand::Cancel(CancelPayload {
                job_id: job_id.clone(),
                reason: reason.into(),
            }));
            if !ignore_closed_channel && send_result.is_err() {
                bail!("worker job {job_id} command channel closed");
            }
        }
    }

    while jobs.values().any(|job| !job.finished) {
        let item = outputs
            .recv()
            .await
            .context("worker output channel closed while draining jobs")?;
        handle_multiplex_output_offline(item, jobs, pending, scheduler, output, local_path)?;
    }

    for job in jobs.values() {
        remove_worker_input(&job.job)?;
    }
    jobs.clear();
    pending.clear();
    Ok(())
}

fn handle_multiplex_output_offline(
    item: MultiplexOutput,
    jobs: &mut HashMap<String, MultiplexJob>,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
    scheduler: &mut WorkScheduler,
    output: &UnboundedSender<MultiplexOutput>,
    local_path: Option<&Path>,
) -> Result<()> {
    match item {
        MultiplexOutput::Event { job_id, event, .. } => {
            if let Some(job) = jobs.get_mut(&job_id) {
                record_multiplex_event(&mut job.state, &event);
            }
        }
        MultiplexOutput::Done { job_id, result } => {
            if release_cancelled_job(&job_id, jobs, pending, scheduler, output, local_path)? {
                return Ok(());
            }
            if let Some(job) = jobs.get_mut(&job_id) {
                job.finished = true;
                if let Err(error) = result {
                    job.state.failure = Some(job.job.failure_payload(&error));
                }
            }
        }
        MultiplexOutput::RequestInputResend { .. } => {}
        MultiplexOutput::InputReady { job_id } => {
            note_multiplex_input_ready(jobs, &job_id);
        }
    }
    pending.retain(|_, (_, resend)| {
        resend
            .as_deref()
            .is_none_or(|job_id| jobs.contains_key(job_id))
    });
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn schedule_multiplex_pulls(
    worker: &mut MultiplexedWorker,
    mode: WorkerMode,
    max_active_jobs: usize,
    scheduler: &WorkScheduler,
    jobs: &HashMap<String, MultiplexJob>,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
    no_work: &HashMap<JobKind, bool>,
    completed_pulls: &mut usize,
    max_pulls: Option<usize>,
) -> Result<bool> {
    while jobs.len() + pending.len() < max_active_jobs
        && max_pulls.is_none_or(|max| *completed_pulls + pending.len() < max)
    {
        if mode == WorkerMode::Weighted && !pending.is_empty() {
            break;
        }
        let Some(job_type) = next_multiplex_job_type(mode, scheduler, jobs, pending, no_work)
        else {
            break;
        };
        let reference = match worker
            .send_pull(PullWorkPayload {
                input_missing: false,
                job_type: Some(job_type),
            })
            .await
        {
            Ok(reference) => reference,
            Err(error) => {
                debug!(error = %error, "multiplexed pull request failed; reconnecting");
                return Ok(false);
            }
        };
        pending.insert(reference, (job_type, None));
    }
    Ok(true)
}

fn next_multiplex_job_type(
    mode: WorkerMode,
    scheduler: &WorkScheduler,
    jobs: &HashMap<String, MultiplexJob>,
    pending: &HashMap<String, (JobKind, Option<String>)>,
    no_work: &HashMap<JobKind, bool>,
) -> Option<JobKind> {
    if mode == WorkerMode::Weighted && (!jobs.is_empty() || !pending.is_empty()) {
        return None;
    }

    let occupied = |kind| {
        jobs.values().any(|job| job.job.assignment.job_type == kind)
            || pending.values().any(|(job_type, _)| *job_type == kind)
    };
    let allowed = match mode {
        WorkerMode::CrfSearch => [Some(JobKind::CrfSearch), None],
        WorkerMode::Encode => [Some(JobKind::Encode), None],
        WorkerMode::Both => [Some(JobKind::CrfSearch), Some(JobKind::Encode)],
        WorkerMode::Weighted => [
            Some(scheduler.preferred()),
            Some(match scheduler.preferred() {
                JobKind::CrfSearch => JobKind::Encode,
                JobKind::Encode => JobKind::CrfSearch,
            }),
        ],
    };
    allowed
        .into_iter()
        .flatten()
        .find(|kind| !occupied(*kind) && !no_work.get(kind).copied().unwrap_or(false))
}

#[allow(clippy::too_many_arguments)]
async fn handle_multiplex_output(
    worker: &mut MultiplexedWorker,
    item: Option<MultiplexOutput>,
    jobs: &mut HashMap<String, MultiplexJob>,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
    pending_acks: &mut HashMap<String, PendingEventAck>,
    scheduler: &mut WorkScheduler,
    output: &UnboundedSender<MultiplexOutput>,
    local_path: Option<&Path>,
) -> Result<bool> {
    let Some(item) = item else {
        bail!("multiplexed worker output channel closed");
    };
    match item {
        MultiplexOutput::Event {
            job_id,
            event,
            name,
        } => {
            if let Some(job) = jobs.get_mut(&job_id) {
                record_multiplex_event(&mut job.state, &event);
                if matches!(
                    event,
                    ClientEvent::ControlState(_)
                        | ClientEvent::CrfSearchResult(_)
                        | ClientEvent::CrfSearchCompleted(_)
                        | ClientEvent::EncodeCompleted(_)
                        | ClientEvent::VideoFailed(_)
                ) && !send_multiplex_event(
                    worker,
                    ClientEvent::JobTiming(job.job.timing_payload()),
                    &job_id,
                    "job_timing",
                    pending_acks,
                )
                .await
                {
                    return Ok(false);
                }
            }
            Ok(send_multiplex_event(worker, event, &job_id, name, pending_acks).await)
        }
        MultiplexOutput::Done { job_id, result } => {
            if release_cancelled_job(&job_id, jobs, pending, scheduler, output, local_path)? {
                return Ok(true);
            }
            let Some(job) = jobs.get_mut(&job_id) else {
                return Ok(true);
            };
            job.finished = true;
            if !send_multiplex_event(
                worker,
                ClientEvent::JobTiming(job.job.timing_payload()),
                &job_id,
                "job_timing",
                pending_acks,
            )
            .await
            {
                if let Err(error) = &result {
                    job.state.failure = Some(job.job.failure_payload(error));
                }
                return Ok(false);
            }
            match &result {
                Ok(outcome) => info!(%job_id, ?outcome, "worker job finished"),
                Err(error) => warn!(%job_id, %error, "worker job failed"),
            }
            if let Err(error) = result {
                let failure = job.job.failure_payload(&error);
                job.state.failure = Some(failure.clone());
                if !send_multiplex_event(
                    worker,
                    ClientEvent::VideoFailed(failure),
                    &job_id,
                    "video_failed",
                    pending_acks,
                )
                .await
                {
                    return Ok(false);
                }
            }
            remove_finished_job_if_acknowledged(&job_id, jobs, pending, pending_acks);
            Ok(true)
        }
        MultiplexOutput::RequestInputResend { job_id } => {
            let Some(job) = jobs.get(&job_id) else {
                return Ok(true);
            };
            Ok(request_multiplex_input_resend(worker, job, pending, pending_acks).await)
        }
        MultiplexOutput::InputReady { job_id } => {
            note_multiplex_input_ready(jobs, &job_id);
            Ok(true)
        }
    }
}

fn note_multiplex_input_ready(jobs: &mut HashMap<String, MultiplexJob>, job_id: &str) {
    if let Some(job) = jobs.get_mut(job_id) {
        job.state.chunk_restart = false;
    }
}

async fn send_multiplex_event(
    worker: &mut MultiplexedWorker,
    event: ClientEvent,
    job_id: &str,
    name: &'static str,
    pending_acks: &mut HashMap<String, PendingEventAck>,
) -> bool {
    match worker.send_event(event).await {
        Ok(reference) => {
            if event_requires_ack(name) {
                pending_acks.insert(reference, PendingEventAck::new(job_id, name));
            }
            true
        }
        Err(error) => {
            debug!(job_id = %job_id, event = name, error = %error, "multiplexed worker send failed");
            false
        }
    }
}

fn event_requires_ack(name: &str) -> bool {
    matches!(
        name,
        "job_active"
            | "crf_search_completed"
            | "encode_completed"
            | "video_failed"
            | "control_state"
    )
}

fn record_multiplex_event(state: &mut WorkerJobReportState, event: &ClientEvent) {
    match event {
        ClientEvent::Heartbeat(payload) => state.heartbeat = Some(payload.clone()),
        ClientEvent::TransferProgress(payload) => state.transfer_progress = Some(payload.clone()),
        ClientEvent::CrfSearchProgress(payload) => state.crf_progress = Some(payload.clone()),
        ClientEvent::CrfSearchResult(payload) => state.crf_results.push(payload.clone()),
        ClientEvent::CrfSearchCompleted(payload) => state.crf_completed = Some(payload.clone()),
        ClientEvent::EncodeProgress(payload) => state.encode_progress = Some(payload.clone()),
        ClientEvent::EncodeCompleted(payload) => state.encode_completed = Some(payload.clone()),
        ClientEvent::VideoFailed(payload) => state.failure = Some(payload.clone()),
        ClientEvent::ControlState(payload) => state.control_state = Some(payload.clone()),
        ClientEvent::Join
        | ClientEvent::Announce(_)
        | ClientEvent::JobActive(_)
        | ClientEvent::JobTiming(_)
        | ClientEvent::PullWork(_)
        | ClientEvent::TransferFailure(_) => {}
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_multiplex_frame(
    frame: Result<WorkerFrame>,
    jobs: &mut HashMap<String, MultiplexJob>,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
    no_work: &mut HashMap<JobKind, bool>,
    pending_acks: &mut HashMap<String, PendingEventAck>,
    scheduler: &mut WorkScheduler,
    output: &UnboundedSender<MultiplexOutput>,
    completed_pulls: &mut usize,
    local_path: Option<&Path>,
) -> Result<bool> {
    let frame = match frame {
        Ok(frame) => frame,
        Err(error) => {
            debug!(%error, "multiplexed worker connection lost");
            return Ok(false);
        }
    };
    match frame {
        WorkerFrame::Binary(bytes) => {
            if let Some(chunk) = decode_binary_worker_push(&bytes)?
                && let Some(job) = jobs.get(&chunk.transfer_id)
            {
                let _ = job.command.send(JobCommand::TransferChunk(chunk));
            }
            Ok(true)
        }
        WorkerFrame::Text(text) => {
            let mut event_ack = None;
            for (reference, ack) in pending_acks.iter() {
                if let Some(decoded) = decode_expected_reply::<Value>(&text, reference, ack.name)? {
                    event_ack = Some((reference.clone(), ack.clone(), decoded));
                    break;
                }
            }
            if let Some((reference, ack, decoded)) = event_ack {
                pending_acks.remove(&reference);
                match decoded {
                    Ok(response) => {
                        handle_multiplex_ack(&ack, &response, jobs, pending)?;
                        return Ok(true);
                    }
                    Err(error) => {
                        discard_rejected_terminal_event(&ack, jobs, pending);
                        warn!(
                            job_id = %ack.job_id,
                            event = ack.name,
                            error = %error,
                            "multiplexed worker event was rejected; keeping connection"
                        );
                        return Ok(true);
                    }
                }
            }

            let mut reply = None;
            for reference in pending.keys() {
                if let Some(decoded) =
                    decode_expected_reply::<ServerReply>(&text, reference, "pull_work")?
                {
                    reply = Some((reference.clone(), decoded));
                    break;
                }
            }
            if let Some((reference, response)) = reply {
                let (job_type, resend_for) = pending
                    .remove(&reference)
                    .expect("pending pull reference still present");
                let response = match response {
                    Ok(response) => response,
                    Err(error) => {
                        warn!(error = %error, "pull_work reply failed; reconnecting worker");
                        return Ok(false);
                    }
                };
                *completed_pulls += 1;
                *no_work.entry(job_type).or_insert(false) =
                    matches!(response, ServerReply::NoWork(_));
                match response {
                    ServerReply::NoWork(_) => {}
                    ServerReply::JobAssigned(assignment) => {
                        *no_work.entry(job_type).or_insert(false) = false;
                        accept_multiplex_assignment(
                            assignment, resend_for, jobs, scheduler, output, local_path,
                        )?;
                    }
                }
                return Ok(true);
            }

            Ok(true)
        }
        WorkerFrame::Push(WorkerPush::Cancel(cancel)) => {
            if let Some(job) = jobs.get(&cancel.job_id) {
                let _ = job.command.send(JobCommand::Cancel(cancel));
            }
            Ok(true)
        }
        WorkerFrame::Push(WorkerPush::Control(control)) => {
            let jobs: Vec<_> = jobs
                .values()
                .filter(|job| {
                    control_targets_job(
                        &control,
                        &job.job.assignment.job_id,
                        job.job.assignment.video_id,
                        job.finished,
                    )
                })
                .collect();

            for job in &jobs {
                let _ = job.command.send(JobCommand::Control(control.clone()));
            }
            Ok(true)
        }
        WorkerFrame::Push(WorkerPush::Started(started)) => {
            if let Some(job) = jobs.get_mut(&started.transfer_id) {
                if !job.finished
                    && !job.job.input_ready.load(Ordering::Acquire)
                    && job.job.assignment.transfer.take().is_some()
                {
                    job.state.chunk_restart = true;
                }
                let _ = job.command.send(JobCommand::TransferStarted(started));
            }
            Ok(true)
        }
        WorkerFrame::Push(WorkerPush::TransferFailed(failure)) => {
            if let Some(job) = jobs.get(&failure.job_id) {
                let _ = job.command.send(JobCommand::TransferFailed(failure));
            }
            Ok(true)
        }
        WorkerFrame::Ping(_) => Ok(true),
    }
}

fn acknowledge_multiplex_event(
    ack: &PendingEventAck,
    jobs: &mut HashMap<String, MultiplexJob>,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
) {
    if jobs
        .get(&ack.job_id)
        .is_some_and(|job| job.finished && terminal_event_name(job) == Some(ack.name))
    {
        jobs.remove(&ack.job_id);
        pending.retain(|_, (_, resend)| resend.as_deref() != Some(&ack.job_id));
    }
}

fn discard_rejected_terminal_event(
    ack: &PendingEventAck,
    jobs: &mut HashMap<String, MultiplexJob>,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
) {
    let is_terminal = jobs
        .get(&ack.job_id)
        .is_some_and(|job| job.finished && terminal_event_name(job) == Some(ack.name));

    if is_terminal {
        jobs.remove(&ack.job_id);
        pending.retain(|_, (_, resend)| resend.as_deref() != Some(&ack.job_id));
    }
}

fn handle_multiplex_ack(
    ack: &PendingEventAck,
    response: &Value,
    jobs: &mut HashMap<String, MultiplexJob>,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
) -> Result<()> {
    if ack.name == "job_active"
        && response
            .get("discarded")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    {
        if let Some(job) = jobs.get_mut(&ack.job_id) {
            if job
                .command
                .send(JobCommand::Cancel(CancelPayload {
                    job_id: ack.job_id.clone(),
                    reason: "coordinator discarded stale worker attempt".into(),
                }))
                .is_ok()
            {
                job.cancelling = true;
            }
        }
        pending.retain(|_, (_, resend)| resend.as_deref() != Some(&ack.job_id));
        return Ok(());
    }

    acknowledge_multiplex_event(ack, jobs, pending);
    Ok(())
}

fn terminal_event_name(job: &MultiplexJob) -> Option<&'static str> {
    if job.state.failure.is_some() {
        Some("video_failed")
    } else if job.state.encode_completed.is_some() {
        Some("encode_completed")
    } else if job.state.crf_completed.is_some() {
        Some("crf_search_completed")
    } else if job
        .state
        .control_state
        .as_ref()
        .is_some_and(|control| control.state == ControlState::Stopped)
    {
        Some("control_state")
    } else {
        None
    }
}

fn remove_finished_job_if_acknowledged(
    job_id: &str,
    jobs: &mut HashMap<String, MultiplexJob>,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
    pending_acks: &HashMap<String, PendingEventAck>,
) {
    let Some(job) = jobs.get(job_id) else {
        return;
    };
    if !job.finished {
        return;
    }
    if pending_acks.values().any(|ack| ack.job_id == job_id) {
        return;
    }
    jobs.remove(job_id);
    pending.retain(|_, (_, resend)| resend.as_deref() != Some(job_id));
}

async fn replay_multiplex_jobs(
    worker: &mut MultiplexedWorker,
    jobs: &HashMap<String, MultiplexJob>,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
    pending_acks: &mut HashMap<String, PendingEventAck>,
) -> bool {
    for (job_id, job) in jobs {
        if job.cancelling {
            continue;
        }
        if !send_multiplex_event(
            worker,
            ClientEvent::JobTiming(job.job.timing_payload()),
            job_id,
            "job_timing",
            pending_acks,
        )
        .await
        {
            return false;
        }
        if !job.finished
            && !job.command.is_closed()
            && !send_multiplex_event(
                worker,
                ClientEvent::JobActive(ActiveJobPayload {
                    job_id: job_id.clone(),
                    video_id: job.job.assignment.video_id,
                    job_type: job.job.assignment.job_type,
                }),
                job_id,
                "job_active",
                pending_acks,
            )
            .await
        {
            return false;
        }
        if let Some(control_state) = &job.state.control_state
            && !send_multiplex_event(
                worker,
                ClientEvent::ControlState(control_state.clone()),
                job_id,
                "control_state",
                pending_acks,
            )
            .await
        {
            return false;
        }
        if let Some(progress) = encode_reconnect_progress(&job.job, &job.state, job.finished)
            && !send_multiplex_event(
                worker,
                ClientEvent::EncodeProgress(progress),
                job_id,
                "encode_progress",
                pending_acks,
            )
            .await
        {
            return false;
        }
        if !replay_multiplex_state(worker, &job.state, job_id, pending_acks).await {
            return false;
        }
        if !job.finished
            && !job.command.is_closed()
            && job.job.assignment.transfer.is_none()
            && (!job.job.input_path().exists()
                || (job.state.chunk_restart && !job.job.input_ready.load(Ordering::Acquire)))
        {
            if job.command.send(websocket_input_restart(&job.job)).is_err() {
                continue;
            }
            if !request_multiplex_input_resend(worker, job, pending, pending_acks).await {
                return false;
            }
        }
    }
    true
}

async fn request_multiplex_input_resend(
    worker: &mut MultiplexedWorker,
    job: &MultiplexJob,
    pending: &mut HashMap<String, (JobKind, Option<String>)>,
    pending_acks: &mut HashMap<String, PendingEventAck>,
) -> bool {
    let job_id = &job.job.assignment.job_id;
    if !send_multiplex_event(
        worker,
        ClientEvent::TransferFailure(TransferFailurePayload {
            job_id: job_id.clone(),
            stage: TransferStage::ReceiveChunk,
            retriable: true,
            reason: format!(
                "worker input is missing at {}",
                job.job.input_path().display()
            ),
        }),
        job_id,
        "transfer_failed",
        pending_acks,
    )
    .await
    {
        return false;
    }
    let reference = match worker
        .send_pull(PullWorkPayload {
            input_missing: true,
            job_type: Some(job.job.assignment.job_type),
        })
        .await
    {
        Ok(reference) => reference,
        Err(error) => {
            debug!(%error, %job_id, "failed to request worker input resend");
            return false;
        }
    };
    pending.insert(
        reference,
        (job.job.assignment.job_type, Some(job_id.clone())),
    );
    true
}

fn encode_reconnect_progress(
    job: &WorkerJob,
    state: &WorkerJobReportState,
    finished: bool,
) -> Option<EncodeProgressPayload> {
    (!finished
        && job.assignment.job_type == JobKind::Encode
        && state.encode_progress.is_none()
        && state.encode_completed.is_none()
        && state.failure.is_none())
    .then(|| EncodeProgressPayload {
        job_id: job.assignment.job_id.clone(),
        video_id: job.assignment.video_id,
        percent: 0.0,
        fps: 0.0,
        eta: None,
        output_bytes: 0,
        output_percent: 0.0,
        throughput: None,
    })
}

async fn replay_multiplex_state(
    worker: &mut MultiplexedWorker,
    state: &WorkerJobReportState,
    job_id: &str,
    pending_acks: &mut HashMap<String, PendingEventAck>,
) -> bool {
    if let Some(payload) = &state.heartbeat
        && !send_multiplex_event(
            worker,
            ClientEvent::Heartbeat(payload.clone()),
            job_id,
            "heartbeat",
            pending_acks,
        )
        .await
    {
        return false;
    }
    if let Some(payload) = &state.transfer_progress
        && !send_multiplex_event(
            worker,
            ClientEvent::TransferProgress(payload.clone()),
            job_id,
            "transfer_progress",
            pending_acks,
        )
        .await
    {
        return false;
    }
    if let Some(payload) = &state.crf_progress
        && !send_multiplex_event(
            worker,
            ClientEvent::CrfSearchProgress(payload.clone()),
            job_id,
            "crf_progress",
            pending_acks,
        )
        .await
    {
        return false;
    }
    for payload in &state.crf_results {
        if !send_multiplex_event(
            worker,
            ClientEvent::CrfSearchResult(payload.clone()),
            job_id,
            "crf_result",
            pending_acks,
        )
        .await
        {
            return false;
        }
    }
    if let Some(payload) = &state.crf_completed
        && !send_multiplex_event(
            worker,
            ClientEvent::CrfSearchCompleted(payload.clone()),
            job_id,
            "crf_search_completed",
            pending_acks,
        )
        .await
    {
        return false;
    }
    if let Some(payload) = &state.encode_progress
        && !send_multiplex_event(
            worker,
            ClientEvent::EncodeProgress(payload.clone()),
            job_id,
            "encode_progress",
            pending_acks,
        )
        .await
    {
        return false;
    }
    if let Some(payload) = &state.encode_completed
        && !send_multiplex_event(
            worker,
            ClientEvent::EncodeCompleted(payload.clone()),
            job_id,
            "encode_completed",
            pending_acks,
        )
        .await
    {
        return false;
    }
    if let Some(payload) = &state.failure
        && !send_multiplex_event(
            worker,
            ClientEvent::VideoFailed(payload.clone()),
            job_id,
            "video_failed",
            pending_acks,
        )
        .await
    {
        return false;
    }
    true
}

async fn run_worker_session(config: &WorkerConfig) -> Result<WorkerSession> {
    let mut worker = ConnectedWorker::connect(config).await?;
    let pull_work = match initial_pull_work_payload(config.worker_mode).job_type {
        Some(job_type) => worker.request_work_kind(job_type).await?,
        None => worker.request_work().await?,
    };
    let work_status = work_status_label(&pull_work);
    let assigned_job = match pull_work {
        ServerReply::JobAssigned(payload) => Some(payload),
        ServerReply::NoWork(_) => None,
    };

    Ok(WorkerSession {
        assigned_worker_id: worker.assigned_worker_id,
        negotiated_protocol_version: worker.negotiated_protocol_version,
        work_status,
        assigned_job,
    })
}

fn work_status_label(reply: &ServerReply) -> String {
    match reply {
        ServerReply::NoWork(payload) => payload.status.as_str().into(),
        ServerReply::JobAssigned(payload) => {
            format!("{} (job_id={})", payload.status.as_str(), payload.job_id)
        }
    }
}

fn control_targets_job(
    control: &ControlPayload,
    job_id: &str,
    video_id: u64,
    finished: bool,
) -> bool {
    !finished
        && match (&control.job_id, control.video_id) {
            (None, None) => true,
            (Some(target_job_id), _) => target_job_id == job_id,
            (None, Some(target_video_id)) => target_video_id == video_id,
        }
}

fn decode_worker_frame(
    frame: Option<std::result::Result<Message, WsError>>,
) -> Result<Option<WorkerFrame>> {
    let frame = frame
        .ok_or_else(|| anyhow!("worker websocket ended"))?
        .context("read worker websocket frame")?;

    match frame {
        Message::Text(text) => Ok(match decode_worker_push(&text)? {
            Some(push) => Some(WorkerFrame::Push(push)),
            None => Some(WorkerFrame::Text(text.to_string())),
        }),
        Message::Binary(bytes) => Ok(Some(WorkerFrame::Binary(bytes.to_vec()))),
        Message::Ping(payload) => Ok(Some(WorkerFrame::Ping(payload.to_vec()))),
        Message::Pong(_) | Message::Frame(_) => Ok(None),
        Message::Close(frame) => bail!("worker websocket closed: {frame:?}"),
    }
}

fn decode_worker_push(text: &str) -> Result<Option<WorkerPush>> {
    let frame: ServerPushFrame<Value> = match serde_json::from_str(text) {
        Ok(frame) => frame,
        Err(_) => return Ok(None),
    };
    if frame.2 != CRF_SEARCH_TOPIC {
        return Ok(None);
    }
    if frame.3 == "phx_reply" {
        return Ok(None);
    }

    let payload = frame.4.clone();
    debug!(
        topic = %frame.2,
        event = %frame.3,
        payload_bytes = text.len(),
        "received worker push"
    );
    let push = match frame.3.as_str() {
        "phx_error" | "phx_close" => {
            bail!("worker Phoenix channel closed: {}", frame.3)
        }
        "cancel" => WorkerPush::Cancel(
            serde_json::from_value::<CancelPayload>(payload.clone())
                .context("decode cancel push")?,
        ),
        "control" => WorkerPush::Control(
            serde_json::from_value::<ControlPayload>(payload.clone())
                .context("decode control push")?,
        ),
        "transfer_started" => WorkerPush::Started(
            serde_json::from_value::<TransferStartedPayload>(payload.clone())
                .with_context(|| format!("decode transfer started push event={}", frame.3))?,
        ),
        "transfer_failed" => WorkerPush::TransferFailed(
            serde_json::from_value::<TransferFailurePayload>(payload.clone())
                .with_context(|| format!("decode transfer failed push event={}", frame.3))?,
        ),
        _ => return Ok(None),
    };

    Ok(Some(push))
}

fn decode_binary_transfer_chunk(bytes: &[u8]) -> Result<TransferChunk> {
    if bytes.len() < TRANSFER_CHUNK_HEADER_LEN {
        bail!(
            "binary transfer chunk too short: got {} bytes, need at least {}",
            bytes.len(),
            TRANSFER_CHUNK_HEADER_LEN
        );
    }
    if &bytes[0..4] != TRANSFER_CHUNK_MAGIC {
        bail!(
            "invalid binary transfer chunk magic: len={} prefix={}",
            bytes.len(),
            hex_prefix(bytes, 24)
        );
    }
    if bytes[4] != TRANSFER_CHUNK_VERSION {
        bail!("unsupported binary transfer chunk version {}", bytes[4]);
    }
    if bytes[5] != TRANSFER_CHUNK_TYPE {
        bail!("unsupported binary transfer chunk type {}", bytes[5]);
    }

    let transfer_id_size = u16::from_be_bytes([bytes[6], bytes[7]]) as usize;
    let transfer_id_start = TRANSFER_CHUNK_HEADER_LEN;
    let data_start = transfer_id_start
        .checked_add(transfer_id_size)
        .context("binary transfer chunk transfer_id_size overflow")?;
    if bytes.len() < data_start {
        bail!(
            "binary transfer chunk transfer_id truncated: got {} bytes, need {}",
            bytes.len(),
            data_start
        );
    }

    let transfer_id = std::str::from_utf8(&bytes[transfer_id_start..data_start])
        .context("decode binary transfer chunk transfer_id")?
        .to_owned();

    Ok(TransferChunk {
        transfer_id,
        video_id: read_u64(bytes, 8),
        chunk_index: read_u64(bytes, 16),
        total_chunks: read_u64(bytes, 24),
        bytes_sent: read_u64(bytes, 32),
        total_bytes: read_u64(bytes, 40),
        crc32: read_u32(bytes, 48) as u64,
        bytes: bytes[data_start..].to_vec(),
    })
}

fn decode_binary_worker_push(bytes: &[u8]) -> Result<Option<TransferChunk>> {
    let Some((topic, event, payload)) = decode_phoenix_binary_frame(bytes)? else {
        return Ok(None);
    };
    if topic != CRF_SEARCH_TOPIC || event != "transfer_chunk" {
        return Ok(None);
    }
    decode_binary_transfer_chunk(payload).map(Some)
}

fn decode_phoenix_binary_frame(bytes: &[u8]) -> Result<Option<(&str, &str, &[u8])>> {
    if bytes.len() < 4 {
        return Ok(None);
    }

    let join_ref_size = bytes[0] as usize;
    let ref_size = bytes[1] as usize;
    let topic_size = bytes[2] as usize;
    let event_size = bytes[3] as usize;
    let join_ref_start = 4usize;
    let ref_start = join_ref_start
        .checked_add(join_ref_size)
        .context("phoenix binary join_ref_size overflow")?;
    let topic_start = ref_start
        .checked_add(ref_size)
        .context("phoenix binary ref_size overflow")?;
    let event_start = topic_start
        .checked_add(topic_size)
        .context("phoenix binary topic_size overflow")?;
    let payload_start = event_start
        .checked_add(event_size)
        .context("phoenix binary event_size overflow")?;
    if bytes.len() < payload_start {
        bail!(
            "phoenix binary frame truncated: len={} header={}",
            bytes.len(),
            hex_prefix(bytes, 8)
        );
    }

    let topic = std::str::from_utf8(&bytes[topic_start..event_start])
        .context("decode phoenix binary topic")?;
    let event = std::str::from_utf8(&bytes[event_start..payload_start])
        .context("decode phoenix binary event")?;
    Ok(Some((topic, event, &bytes[payload_start..])))
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_be_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("read_u64 offset validated by fixed header length"),
    )
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes(
        bytes[offset..offset + 4]
            .try_into()
            .expect("read_u32 offset validated by fixed header length"),
    )
}

fn hex_prefix(bytes: &[u8], max_len: usize) -> String {
    bytes
        .iter()
        .take(max_len)
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join(" ")
}

fn websocket_connect_error(request_url: &str, error: WsError) -> anyhow::Error {
    let request_url = redact_websocket_token(request_url);
    match error {
        WsError::Http(response) => {
            let status = response.status();
            let body = response
                .body()
                .as_ref()
                .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
                .unwrap_or_default();
            anyhow!(
                "connect websocket {request_url}: HTTP {status} {}",
                body.trim()
            )
        }
        other => anyhow!("connect websocket {request_url}: {other}"),
    }
}

fn redact_websocket_token(url: &str) -> String {
    let Some((path, query)) = url.split_once('?') else {
        return url.to_string();
    };
    let query = query
        .split('&')
        .map(|param| match param.split_once('=') {
            Some((key, _)) if key == "token" => "token=REDACTED".to_string(),
            _ => param.to_string(),
        })
        .collect::<Vec<_>>()
        .join("&");
    format!("{path}?{query}")
}

fn worker_websocket_url(base_url: &str, token: &str) -> Result<String> {
    let base_url = base_url.trim_end_matches('/');
    let scheme = match () {
        _ if base_url.starts_with("http://") => "ws://",
        _ if base_url.starts_with("https://") => "wss://",
        _ if base_url.starts_with("ws://") => "ws://",
        _ if base_url.starts_with("wss://") => "wss://",
        _ => bail!("unsupported websocket base URL: {base_url}"),
    };
    let rest = base_url
        .split_once("://")
        .map(|(_, rest)| rest)
        .ok_or_else(|| anyhow!("missing scheme in websocket base URL: {base_url}"))?;
    Ok(format!(
        "{scheme}{rest}/workers/socket/websocket?token={token}&vsn={PHOENIX_VSN}"
    ))
}

fn worker_websocket_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_TRANSFER_FRAME_BYTES))
        .max_frame_size(Some(MAX_TRANSFER_FRAME_BYTES))
}

async fn send_json<W, T>(writer: &mut W, value: T) -> Result<()>
where
    W: SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
    T: serde::Serialize,
{
    writer
        .send(Message::Text(
            (serde_json::to_string(&value).context("encode websocket message")?).into(),
        ))
        .await
        .context("send websocket message")
}

async fn expect_reply<T, R>(
    reader: &mut R,
    expected_ref: &str,
    expected_event: &str,
    pending_frames: &mut VecDeque<WorkerFrame>,
) -> Result<T>
where
    R: StreamExt<Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>
        + Unpin,
    T: for<'de> Deserialize<'de>,
{
    loop {
        match decode_worker_frame(reader.next().await)? {
            Some(WorkerFrame::Text(text)) => {
                if let Some(reply) = decode_expected_reply(&text, expected_ref, expected_event)? {
                    return reply;
                }
            }
            Some(frame @ (WorkerFrame::Push(_) | WorkerFrame::Binary(_))) => {
                pending_frames.push_back(frame);
            }
            Some(WorkerFrame::Ping(_)) | None => {}
        }
    }
}

fn decode_expected_reply<T>(
    text: &str,
    expected_ref: &str,
    expected_event: &str,
) -> Result<Option<Result<T>>>
where
    T: for<'de> Deserialize<'de>,
{
    let ServerPushFrame(_, msg_ref, topic, event, body): ServerPushFrame<Value> =
        serde_json::from_str(text).context("decode phoenix frame")?;
    if topic != CRF_SEARCH_TOPIC || event != "phx_reply" || msg_ref.as_deref() != Some(expected_ref)
    {
        return Ok(None);
    }
    let ReplyBody { status, response }: ReplyBody<Value> =
        serde_json::from_value(body).context("decode phoenix reply body")?;
    Ok(Some(match status.as_str() {
        "ok" => serde_json::from_value(response.clone())
            .map_err(|error| anyhow!("decode phoenix ok reply: {error}; raw_response={response}")),
        "error" => {
            let error: ErrorReplyPayload =
                serde_json::from_value(response).context("decode phoenix error reply")?;
            let supported_versions = if error.supported_protocol_versions.is_empty() {
                String::new()
            } else {
                format!(
                    " (supported_protocol_versions={:?})",
                    error.supported_protocol_versions
                )
            };
            Err(anyhow!(
                "{expected_event} failed: {}{}",
                error.reason,
                supported_versions
            ))
        }
        other => Err(anyhow!("unexpected phoenix status {other}")),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::worker_protocol::{
        CancelPayload, ErrorReplyPayload, JobAssignedPayload, ReplyBody, ServerFrame,
        ServerPushFrame, TransferAuth, TransferSpec, WorkStatus,
    };
    use crate::ffprobe::Ffprobe;
    use anyhow::Result;
    use serde_json::{Value, json};
    use std::{
        io::{Read, Write},
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    #[test]
    fn http_transfer_body_timeout_scales_for_large_media() {
        let ten_gib = 10 * 1024 * 1024 * 1024;

        assert_eq!(
            http_transfer_body_timeout(ten_gib),
            Duration::from_secs(300 + 10 * 1024)
        );
    }

    #[test]
    fn http_retries_are_bounded_and_skip_permanent_statuses() {
        let gate = TransferGate::running();
        let io_error = anyhow!(io::Error::new(io::ErrorKind::ConnectionReset, "reset"));
        assert!(retry_http_error(1, &io_error, &gate));
        assert!(!retry_http_error(
            HTTP_TRANSFER_MAX_ATTEMPTS,
            &io_error,
            &gate
        ));

        let unauthorized = anyhow!(ureq::Error::StatusCode(401));
        let unavailable = anyhow!(ureq::Error::StatusCode(503));
        assert!(!retry_http_error(1, &unauthorized, &gate));
        assert!(retry_http_error(1, &unavailable, &gate));
    }

    #[derive(Clone, Copy)]
    struct WorkerTestConfig {
        once: bool,
        protocol_version: u64,
    }

    #[tokio::test]
    async fn multiplex_job_panics_become_failure_results() {
        let scope = ProcessScope::new("panic-test");
        let result = observe_multiplex_job(&scope, async {
            panic!("fixture panic");
            #[allow(unreachable_code)]
            Ok(WorkerJobOutcome::Completed)
        })
        .await;

        assert_eq!(
            result
                .expect_err("panic should become a worker failure")
                .to_string(),
            "worker job panicked: fixture panic"
        );
    }

    impl WorkerTestConfig {
        fn continuous() -> Self {
            Self {
                once: false,
                protocol_version: 1,
            }
        }

        fn with_protocol_version(protocol_version: u64) -> Self {
            Self {
                once: false,
                protocol_version,
            }
        }
    }

    struct FakeCoordinator {
        address: std::net::SocketAddr,
        server: tokio::task::JoinHandle<()>,
    }

    impl FakeCoordinator {
        async fn bind(address: &str) -> Result<(TcpListener, std::net::SocketAddr)> {
            let listener = TcpListener::bind(address).await?;
            let address = listener.local_addr()?;
            Ok((listener, address))
        }

        async fn with_no_work_replies(no_work_replies: usize) -> Result<Self> {
            let (listener, address) = Self::bind("127.0.0.1:0").await?;

            let server = tokio::spawn(async move {
                serve_no_work_session(listener, no_work_replies).await;
            });

            Ok(Self { address, server })
        }

        async fn with_job_assignment() -> Result<Self> {
            let (listener, address) = Self::bind("127.0.0.1:0").await?;

            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.expect("accept connection");
                let socket = accept_async(stream).await.expect("accept websocket");
                let (mut writer, mut reader) = socket.split();

                expect_join(&mut reader).await;
                send_join_reply(&mut writer).await;
                expect_announce(&mut reader, 1).await;
                send_announce_reply(&mut writer).await;
                expect_pull_work(&mut reader, 3).await;
                send_job_assigned_reply(&mut writer).await;
            });

            Ok(Self { address, server })
        }

        fn worker_config(&self, config: WorkerTestConfig) -> WorkerConfig {
            WorkerConfig {
                connect: format!("http://{}", self.address),
                token: "test-worker-token".into(),
                worker_id: "abav1-dev".into(),
                version: env!("CARGO_PKG_VERSION").into(),
                protocol_version: config.protocol_version,
                once: config.once,
                local_path: None,
                worker_mode: WorkerMode::CrfSearch,
                max_active_jobs: None,
                crf_searches_per_encode: None,
            }
        }

        async fn finish(self) {
            self.server.await.expect("server task");
        }
    }

    #[test]
    fn args_lowers_to_worker_config() {
        let config = WorkerConfig::try_from(Args {
            connect: "http://127.0.0.1:4000".into(),
            token: "token".into(),
            worker_id: "abav1-dev".into(),
            version: "0.11.4".into(),
            protocol_version: 1,
            once: false,
            local_path: None,
            worker_mode: WorkerMode::CrfSearch,
            max_active_jobs: std::num::NonZeroUsize::new(1),
            crf_searches_per_encode: None,
        })
        .expect("lower worker args");

        assert_eq!(config.connect, "http://127.0.0.1:4000");
        assert_eq!(config.token, "token");
        assert_eq!(config.worker_id, "abav1-dev");
        assert_eq!(config.version, "0.11.4");
        assert_eq!(config.protocol_version, 1);
        assert!(!config.once);
        assert_eq!(config.worker_mode, WorkerMode::CrfSearch);
        assert_eq!(
            config.max_active_jobs.map(std::num::NonZeroUsize::get),
            Some(1)
        );
        assert_eq!(config.crf_searches_per_encode, None);
    }

    #[test]
    fn args_default_worker_version_matches_package_version() {
        let args = Args::try_parse_from([
            "ab-av1",
            "--connect",
            "http://127.0.0.1:4000",
            "--token",
            "token",
            "--worker-id",
            "abav1-dev",
        ])
        .expect("parse worker args");

        let config = WorkerConfig::try_from(args).expect("lower worker args");
        assert_eq!(config.version, env!("CARGO_PKG_VERSION"));
    }

    #[test]
    fn args_accepts_both_worker_mode() {
        let args = Args::try_parse_from([
            "ab-av1",
            "--connect",
            "http://127.0.0.1:4000",
            "--token",
            "token",
            "--worker-id",
            "worker",
            "--worker-mode",
            "both",
        ])
        .expect("parse worker mode");

        assert_eq!(args.worker_mode, WorkerMode::Both);
    }

    #[test]
    fn args_accepts_weighted_worker_mode() {
        let args = Args::try_parse_from([
            "ab-av1",
            "--connect",
            "http://127.0.0.1:4000",
            "--token",
            "token",
            "--worker-id",
            "worker",
            "--worker-mode",
            "weighted",
            "--crf-searches-per-encode",
            "3",
        ])
        .expect("parse weighted worker mode");

        assert_eq!(args.worker_mode, WorkerMode::Weighted);
        assert_eq!(args.crf_searches_per_encode.unwrap().get(), 3);
    }

    #[test]
    fn args_defaults_to_both_worker_mode() {
        let args = Args::try_parse_from([
            "ab-av1",
            "--connect",
            "http://127.0.0.1:4000",
            "--token",
            "token",
            "--worker-id",
            "worker",
        ])
        .expect("parse default worker mode");

        assert_eq!(args.worker_mode, WorkerMode::Both);
    }

    #[test]
    fn args_accepts_nonzero_max_active_jobs() {
        let args = Args::try_parse_from([
            "ab-av1",
            "--connect",
            "http://127.0.0.1:4000",
            "--token",
            "token",
            "--worker-id",
            "worker",
            "--max-active-jobs",
            "1",
        ])
        .expect("parse max active jobs");

        assert_eq!(
            args.max_active_jobs.map(std::num::NonZeroUsize::get),
            Some(1)
        );
        assert!(
            Args::try_parse_from([
                "ab-av1",
                "--connect",
                "http://127.0.0.1:4000",
                "--token",
                "token",
                "--worker-id",
                "worker",
                "--max-active-jobs",
                "0",
            ])
            .is_err()
        );
    }

    #[test]
    fn args_accepts_nonzero_crf_searches_per_encode() {
        let args = Args::try_parse_from([
            "ab-av1",
            "--connect",
            "http://127.0.0.1:4000",
            "--token",
            "token",
            "--worker-id",
            "worker",
            "--worker-mode",
            "weighted",
            "--crf-searches-per-encode",
            "3",
        ])
        .expect("parse CRF searches per encode");

        assert_eq!(args.crf_searches_per_encode.unwrap().get(), 3);
        assert!(
            Args::try_parse_from([
                "ab-av1",
                "--connect",
                "http://127.0.0.1:4000",
                "--token",
                "token",
                "--worker-id",
                "worker",
                "--worker-mode",
                "weighted",
                "--crf-searches-per-encode",
                "0",
            ])
            .is_err()
        );
    }

    #[test]
    fn ratio_is_rejected_outside_weighted_mode() {
        let args = Args::try_parse_from([
            "ab-av1",
            "--connect",
            "http://127.0.0.1:4000",
            "--token",
            "token",
            "--worker-id",
            "worker",
            "--worker-mode",
            "both",
            "--crf-searches-per-encode",
            "3",
        ])
        .expect("parse worker args");

        assert!(WorkerConfig::try_from(args).is_err());
    }

    #[test]
    fn both_mode_capacity_changes_after_eight_logical_cpus() {
        let small = WorkerCapacity::new(8, WorkerMode::Both, None);
        let large = WorkerCapacity::new(9, WorkerMode::Both, None);
        assert_eq!(small.max_active_jobs(), 1);
        assert_eq!(large.max_active_jobs(), 2);
    }

    #[test]
    fn max_active_jobs_overrides_detected_capacity() {
        let capacity = WorkerCapacity::new(16, WorkerMode::Both, std::num::NonZeroUsize::new(1));
        assert_eq!(capacity.max_active_jobs(), 1);
    }

    #[test]
    fn worker_failure_payload_uses_cli_exit_code_shape() {
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id: "crf-search-123".into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 1_000,
                chunk_size_bytes: 256,
                target_vmaf: 95.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: vec!["crf-search".into(), "movie.mkv".into()],
            },
            PathBuf::from("/tmp/crf-search-123"),
            PathBuf::from("/tmp/crf-search-123/movie.mkv"),
        );

        let payload = job.failure_payload(&anyhow!(crf_search::Error::Other(anyhow!(
            ProcessExitError::new(Some(254), "ffmpeg exited unsuccessfully",)
        ))));

        assert_eq!(payload.stage, "crf_search");
        assert_eq!(payload.category, "process_failure");
        assert_eq!(payload.code, "EXIT_254");
        assert_eq!(payload.context["exit_code"], json!(254));
        assert_eq!(payload.context["argv"], json!(["crf-search", "movie.mkv"]));
    }

    #[test]
    fn worker_crf_failure_reports_why_no_crf_was_acceptable() {
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id: "crf-search-123".into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 1_000,
                chunk_size_bytes: 256,
                target_vmaf: 95.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: vec![
                    "crf-search".into(),
                    "--max-encoded-percent".into(),
                    "80".into(),
                    "--input".into(),
                    "movie.mkv".into(),
                ],
            },
            PathBuf::from("/tmp/crf-search-123"),
            PathBuf::from("/tmp/crf-search-123/movie.mkv"),
        );
        let sample = crf_search::Sample::new(
            30.0,
            30,
            sample_encode::Output {
                vmaf_score: Some(95.0),
                xpsnr_score: None,
                predicted_encode_size: 1_000,
                encode_percent: 81.0,
                predicted_encode_time: Duration::from_secs(60),
                from_cache: false,
            },
        );

        let error = anyhow!(crf_search::Error::Other(anyhow!(
            crf_search::Error::NoGoodCrf {
                last: sample.clone()
            }
        )))
        .context("worker CRF search failed");
        let payload = job.failure_payload(&error);

        assert_eq!(payload.category, "size_limits");
        assert_eq!(payload.code, "SIZE_LIMIT");
        assert_eq!(payload.context["encode_percent"], json!(81.0));
        assert_eq!(payload.context["max_encoded_percent"], json!(80.0));

        let mut optimization_sample = sample.clone();
        optimization_sample.enc.encode_percent = 70.0;
        let optimization_error = anyhow!(crf_search::Error::Other(anyhow!(
            crf_search::Error::NoGoodCrf {
                last: optimization_sample
            }
        )));
        let optimization_payload = job.failure_payload(&optimization_error);

        assert_eq!(optimization_payload.category, "crf_optimization");
        assert_eq!(optimization_payload.code, "CRF_NOT_FOUND");
    }

    #[test]
    fn worker_mode_selects_only_its_requested_job_kind() {
        assert_eq!(
            initial_pull_work_payload(WorkerMode::CrfSearch),
            PullWorkPayload {
                input_missing: false,
                job_type: Some(JobKind::CrfSearch),
            }
        );
        assert_eq!(
            initial_pull_work_payload(WorkerMode::Encode).job_type,
            Some(JobKind::Encode)
        );
        assert_eq!(
            initial_pull_work_payload(WorkerMode::Both).job_type,
            Some(JobKind::CrfSearch)
        );
        assert_eq!(
            initial_pull_work_payload(WorkerMode::Weighted).job_type,
            Some(JobKind::CrfSearch)
        );
    }

    #[test]
    fn idle_multiplex_heartbeat_uses_absolute_temp_path() {
        assert!(worker_heartbeat_path(None).is_absolute());
        assert_eq!(worker_heartbeat_path(None), std::env::temp_dir());
    }

    #[test]
    fn both_mode_keeps_one_crf_and_one_encode_slot() {
        let scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).unwrap());
        let no_work = HashMap::new();
        assert_eq!(
            next_multiplex_job_type(
                WorkerMode::Both,
                &scheduler,
                &HashMap::new(),
                &HashMap::new(),
                &no_work,
            ),
            Some(JobKind::CrfSearch)
        );

        let pending = HashMap::from([("crf-pull".into(), (JobKind::CrfSearch, None))]);
        assert_eq!(
            next_multiplex_job_type(
                WorkerMode::Both,
                &scheduler,
                &HashMap::new(),
                &pending,
                &no_work,
            ),
            Some(JobKind::Encode)
        );

        let mut no_work = HashMap::new();
        no_work.insert(JobKind::CrfSearch, true);
        assert_eq!(
            next_multiplex_job_type(
                WorkerMode::Both,
                &scheduler,
                &HashMap::new(),
                &HashMap::new(),
                &no_work,
            ),
            Some(JobKind::Encode)
        );
    }

    #[test]
    fn weighted_mode_selects_n_crf_searches_per_encode() {
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(3).unwrap());
        let no_work = HashMap::new();
        let expected = [
            JobKind::CrfSearch,
            JobKind::CrfSearch,
            JobKind::CrfSearch,
            JobKind::Encode,
            JobKind::CrfSearch,
            JobKind::CrfSearch,
            JobKind::CrfSearch,
            JobKind::Encode,
        ];

        for job_type in expected {
            assert_eq!(
                next_multiplex_job_type(
                    WorkerMode::Weighted,
                    &scheduler,
                    &HashMap::new(),
                    &HashMap::new(),
                    &no_work,
                ),
                Some(job_type)
            );
            scheduler.record_assignment(job_type);
        }
    }

    #[test]
    fn weighted_mode_uses_encode_when_crf_queue_is_empty() {
        let scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(2).unwrap());
        let no_work = HashMap::from([(JobKind::CrfSearch, true)]);

        assert_eq!(
            next_multiplex_job_type(
                WorkerMode::Weighted,
                &scheduler,
                &HashMap::new(),
                &HashMap::new(),
                &no_work,
            ),
            Some(JobKind::Encode)
        );
    }

    #[test]
    fn weighted_mode_waits_for_the_active_job_to_finish() {
        let scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(5).unwrap());
        let pending = HashMap::from([("crf-pull".into(), (JobKind::CrfSearch, None))]);

        assert_eq!(
            next_multiplex_job_type(
                WorkerMode::Weighted,
                &scheduler,
                &HashMap::new(),
                &pending,
                &HashMap::new(),
            ),
            None
        );
    }

    #[test]
    fn weighted_scheduler_state_survives_connection_replacement() {
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(3).unwrap());
        scheduler.record_assignment(JobKind::CrfSearch);
        scheduler.record_assignment(JobKind::CrfSearch);

        // Replacing the websocket connection does not replace the scheduler.
        assert_eq!(scheduler.preferred(), JobKind::CrfSearch);
        scheduler.record_assignment(JobKind::CrfSearch);
        assert_eq!(scheduler.preferred(), JobKind::Encode);
    }

    #[test]
    fn weighted_mode_runs_one_job_at_a_time() {
        let capacity = WorkerCapacity::new(16, WorkerMode::Weighted, None);
        let scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(10).unwrap());

        assert_eq!(capacity.max_active_jobs(), 1);
        assert_eq!(scheduler.preferred(), JobKind::CrfSearch);
    }

    #[test]
    fn weighted_mode_rejects_concurrent_jobs() {
        let args = Args::try_parse_from([
            "ab-av1",
            "--connect",
            "http://127.0.0.1:4000",
            "--token",
            "token",
            "--worker-id",
            "worker",
            "--worker-mode",
            "weighted",
            "--crf-searches-per-encode",
            "3",
            "--max-active-jobs",
            "2",
        ])
        .expect("parse worker args");

        assert!(WorkerConfig::try_from(args).is_err());
    }

    #[test]
    fn finished_encode_waits_for_completion_ack_before_job_removal() {
        let (command, _commands) = mpsc::unbounded_channel();
        let mut jobs = HashMap::from([(
            "encode-123".into(),
            MultiplexJob {
                job: WorkerJob::new(
                    JobAssignedPayload {
                        active_milliseconds: 0,
                        status: WorkStatus::JobAssigned,
                        job_type: JobKind::Encode,
                        job_id: "encode-123".into(),
                        video_id: 123,
                        source_name: "movie.mkv".into(),
                        size_bytes: 1_000,
                        chunk_size_bytes: 256,
                        target_vmaf: 95.0,
                        transfer: None,
                        output_transfer: None,
                        output_shared_path: Some("/tmp/movie.av1.mkv".into()),
                        encode_args: vec!["encode".into(), "--input".into(), "movie.mkv".into()],
                        crf_search_args: Vec::new(),
                    },
                    PathBuf::from("/tmp"),
                    PathBuf::from("/tmp/movie.mkv"),
                ),
                command,
                state: WorkerJobReportState {
                    encode_completed: Some(EncodeCompletedPayload {
                        job_id: "encode-123".into(),
                        video_id: 123,
                        source_name: "movie.mkv".into(),
                        output_path: "/tmp/movie.av1.mkv".into(),
                        output_bytes: 500,
                        output_percent: 50.0,
                    }),
                    ..WorkerJobReportState::default()
                },
                finished: true,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut pending = HashMap::new();
        let mut pending_acks = HashMap::from([(
            "7".into(),
            PendingEventAck::new("encode-123", "encode_completed"),
        )]);

        remove_finished_job_if_acknowledged("encode-123", &mut jobs, &mut pending, &pending_acks);
        assert!(jobs.contains_key("encode-123"));

        acknowledge_multiplex_event(
            &PendingEventAck::new("encode-123", "control_state"),
            &mut jobs,
            &mut pending,
        );
        assert!(
            jobs.contains_key("encode-123"),
            "an unrelated control acknowledgement must not retire the completion"
        );

        let ack = pending_acks.remove("7").expect("pending ack");
        acknowledge_multiplex_event(&ack, &mut jobs, &mut pending);
        assert!(!jobs.contains_key("encode-123"));
    }

    #[test]
    fn every_terminal_worker_event_requires_acknowledgement() {
        assert!(event_requires_ack("crf_search_completed"));
        assert!(event_requires_ack("encode_completed"));
        assert!(event_requires_ack("video_failed"));
        assert!(event_requires_ack("control_state"));
        assert!(!event_requires_ack("encode_progress"));
    }

    #[test]
    fn worker_frames_normalize_every_connection_loss() {
        for event in ["phx_error", "phx_close"] {
            let text = json!([null, null, CRF_SEARCH_TOPIC, event, {}]).to_string();

            assert!(decode_worker_frame(Some(Ok(Message::Text(text.into())))).is_err());
        }

        assert!(decode_worker_frame(Some(Ok(Message::Close(None)))).is_err());
        assert!(decode_worker_frame(None).is_err());
    }

    #[test]
    fn pending_event_ack_sets_liveness_deadline() {
        let timeout = Duration::from_secs(30);
        let ack = PendingEventAck {
            job_id: String::new(),
            name: "heartbeat",
            sent_at: Instant::now() - timeout,
        };

        assert!(ack.deadline(timeout) <= Instant::now());
    }

    #[test]
    fn discarded_active_attempt_is_cancelled() -> Result<()> {
        let (command, mut commands) = mpsc::unbounded_channel();
        let mut jobs = HashMap::from([(
            "encode-stale".into(),
            MultiplexJob {
                job: probe_phase_job("encode-stale"),
                command,
                state: WorkerJobReportState::default(),
                finished: false,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut pending = HashMap::new();

        handle_multiplex_ack(
            &PendingEventAck::new("encode-stale", "job_active"),
            &serde_json::json!({
                "accepted": false,
                "discarded": true,
                "reason": "stale_worker_attempt"
            }),
            &mut jobs,
            &mut pending,
        )?;

        assert!(matches!(
            commands.try_recv(),
            Ok(JobCommand::Cancel(CancelPayload { ref job_id, .. }))
                if job_id == "encode-stale"
        ));
        assert!(jobs.get("encode-stale").is_some_and(|job| job.cancelling));
        Ok(())
    }

    #[test]
    fn discarded_ack_on_a_closed_channel_keeps_the_session() -> Result<()> {
        let (command, receiver) = mpsc::unbounded_channel();
        drop(receiver);
        let mut jobs = HashMap::from([(
            "encode-dead".into(),
            MultiplexJob {
                job: missing_input_job("encode-dead"),
                command,
                state: WorkerJobReportState::default(),
                finished: false,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut pending =
            HashMap::from([("9".into(), (JobKind::Encode, Some("encode-dead".into())))]);

        handle_multiplex_ack(
            &PendingEventAck::new("encode-dead", "job_active"),
            &json!({
                "accepted": false,
                "discarded": true,
                "reason": "stale_worker_attempt"
            }),
            &mut jobs,
            &mut pending,
        )?;

        assert!(
            jobs.get("encode-dead")
                .is_some_and(|job| !job.cancelling && !job.finished),
            "a missed cancel must not hide the attempt's real result"
        );
        assert!(
            pending.is_empty(),
            "a dead attempt must not keep a queued resend"
        );
        Ok(())
    }

    #[test]
    fn closed_input_channel_does_not_drop_the_session() -> Result<()> {
        let (closed, closed_receiver) = mpsc::unbounded_channel();
        drop(closed_receiver);
        let (open, mut open_commands) = mpsc::unbounded_channel();
        let closed_job = missing_input_job("closed-job");
        let open_job = missing_input_job("open-job");
        let mut jobs = HashMap::from([
            (
                "closed-job".into(),
                MultiplexJob {
                    job: closed_job.clone(),
                    command: closed,
                    state: WorkerJobReportState::default(),
                    finished: false,
                    cancelling: false,
                    replacement: None,
                },
            ),
            (
                "open-job".into(),
                MultiplexJob {
                    job: open_job,
                    command: open,
                    state: WorkerJobReportState::default(),
                    finished: false,
                    cancelling: false,
                    replacement: None,
                },
            ),
        ]);
        jobs.get_mut("closed-job")
            .expect("closed job")
            .job
            .assignment
            .transfer = Some(download_transfer("http://127.0.0.1/movie.mkv"));
        let mut pending = HashMap::new();
        let mut no_work = HashMap::new();
        let mut pending_acks = HashMap::new();
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
        let (output, _) = mpsc::unbounded_channel();
        let mut completed_pulls = 0;
        let frames = [
            WorkerFrame::Push(WorkerPush::Started(started_payload(&closed_job))),
            WorkerFrame::Push(WorkerPush::Cancel(CancelPayload {
                job_id: "closed-job".into(),
                reason: "stop".into(),
            })),
            WorkerFrame::Push(WorkerPush::TransferFailed(TransferFailurePayload {
                job_id: "closed-job".into(),
                stage: TransferStage::ReceiveChunk,
                retriable: true,
                reason: "reset".into(),
            })),
            WorkerFrame::Push(WorkerPush::Control(ControlPayload {
                action: ControlAction::Pause,
                video_id: None,
                job_id: None,
                command_id: Some("pause-open".into()),
            })),
            WorkerFrame::Binary(phoenix_binary_frame(
                "1",
                CRF_SEARCH_TOPIC,
                "transfer_chunk",
                &binary_transfer_chunk_frame("closed-job", 123, 0, 1, 4, 4, b"data"),
            )),
        ];

        for frame in frames {
            assert!(
                handle_multiplex_frame(
                    Ok(frame),
                    &mut jobs,
                    &mut pending,
                    &mut no_work,
                    &mut pending_acks,
                    &mut scheduler,
                    &output,
                    &mut completed_pulls,
                    None,
                )?,
                "a closed command channel must leave the session up"
            );
        }

        assert!(matches!(
            open_commands.try_recv(),
            Ok(JobCommand::Control(_))
        ));
        assert!(jobs.contains_key("open-job"));
        assert!(
            jobs.get("closed-job")
                .is_some_and(|job| !job.cancelling && job.job.assignment.transfer.is_none()),
            "a chunk-stream push replaces a stored HTTP transfer even if that task has exited"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn discarded_attempt_reserves_job_id_until_task_finishes() -> Result<()> {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (output, mut outputs) = mpsc::unbounded_channel();
                let (command, mut commands) = mpsc::unbounded_channel();
                let mut jobs = HashMap::from([(
                    "encode-stale".into(),
                    MultiplexJob {
                        job: probe_phase_job("encode-stale"),
                        command,
                        state: WorkerJobReportState::default(),
                        finished: false,
            cancelling: false,
            replacement: None,
                    },
                )]);
                let mut pending = HashMap::new();

                handle_multiplex_ack(
                    &PendingEventAck::new("encode-stale", "job_active"),
                    &serde_json::json!({
                        "accepted": false,
                        "discarded": true,
                        "reason": "stale_worker_attempt"
                    }),
                    &mut jobs,
                    &mut pending,
                )?;

                assert!(
                    jobs.contains_key("encode-stale"),
                    "a discarded attempt must keep its job id until that task finishes cleanup"
                );
                assert!(matches!(
                    commands.try_recv(),
                    Ok(JobCommand::Cancel(CancelPayload { ref job_id, .. }))
                        if job_id == "encode-stale"
                ));

                pending.insert("4".into(), (JobKind::Encode, None));
                let mut no_work = HashMap::new();
                let mut pending_acks = HashMap::new();
                let mut scheduler =
                    WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
                let mut completed_pulls = 0;
                let text = pull_assignment_reply(4, encode_assignment("encode-stale", Vec::new()));
                handle_multiplex_frame(
                    Ok(WorkerFrame::Text(text)),
                    &mut jobs,
                    &mut pending,
                    &mut no_work,
                    &mut pending_acks,
                    &mut scheduler,
                    &output,
                    &mut completed_pulls,
                    None,
                )?;
                assert!(
                    outputs.try_recv().is_err(),
                    "a replacement must not start while the discarded attempt still owns the job id"
                );

                handle_multiplex_output_offline(
                    MultiplexOutput::Done {
                        job_id: "encode-stale".into(),
                        result: Err(anyhow!(
                            "worker job encode-stale canceled: coordinator discarded stale worker attempt"
                        )),
                    },
                    &mut jobs,
                    &mut pending,
                    &mut scheduler,
                    &output,
                    None,
                )?;
                let _ = fs::remove_dir_all(worker_job_input_dir("encode-stale"));
                assert!(
                    matches!(
                        outputs.try_recv(),
                        Ok(MultiplexOutput::Event {
                            name: "heartbeat",
                            ..
                        })
                    ),
                    "the queued attempt starts after the discarded attempt finishes"
                );
                assert!(
                    jobs.get("encode-stale")
                        .is_some_and(|job| job.state.failure.is_none())
                );
                Ok(())
            })
            .await
    }

    #[test]
    fn stale_resend_after_the_task_exits_keeps_the_worker_alive() -> Result<()> {
        let (command, receiver) = mpsc::unbounded_channel();
        drop(receiver);
        let mut jobs = HashMap::from([(
            "encode-done".into(),
            MultiplexJob {
                job: probe_phase_job("encode-done"),
                command,
                state: WorkerJobReportState::default(),
                finished: true,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
        let (output, _) = mpsc::unbounded_channel();

        accept_multiplex_assignment(
            encode_assignment("encode-done", Vec::new()),
            Some("encode-done".into()),
            &mut jobs,
            &mut scheduler,
            &output,
            None,
        )?;

        Ok(())
    }

    #[test]
    fn finished_attempt_does_not_accept_another_input_stream() -> Result<()> {
        let (command, mut commands) = mpsc::unbounded_channel();
        let mut jobs = HashMap::from([(
            "encode-done".into(),
            MultiplexJob {
                job: probe_phase_job("encode-done"),
                command,
                state: WorkerJobReportState::default(),
                finished: true,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
        let (output, _) = mpsc::unbounded_channel();

        accept_multiplex_assignment(
            encode_assignment("encode-done", Vec::new()),
            Some("encode-done".into()),
            &mut jobs,
            &mut scheduler,
            &output,
            None,
        )?;

        assert!(
            commands.try_recv().is_err(),
            "a finished attempt has already cleaned up its input"
        );
        Ok(())
    }

    #[test]
    fn http_resend_is_remembered_for_reconnect() -> Result<()> {
        let (command, mut commands) = mpsc::unbounded_channel();
        let mut jobs = HashMap::from([(
            "encode-http".into(),
            MultiplexJob {
                job: probe_phase_job("encode-http"),
                command,
                state: WorkerJobReportState::default(),
                finished: false,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut assignment = encode_assignment("encode-http", Vec::new());
        assignment.transfer = Some(TransferSpec {
            url: "http://127.0.0.1/movie.mkv".into(),
            auth: TransferAuth {
                scheme: "Bearer".into(),
                header: "Authorization".into(),
                value: "download-token".into(),
            },
        });
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
        let (output, _) = mpsc::unbounded_channel();

        accept_multiplex_assignment(
            assignment,
            Some("encode-http".into()),
            &mut jobs,
            &mut scheduler,
            &output,
            None,
        )?;

        assert!(
            jobs.get("encode-http")
                .is_some_and(|job| job.job.assignment.transfer.is_some()),
            "reconnect must see that this attempt is downloading HTTP input"
        );
        assert!(matches!(
            commands.try_recv(),
            Ok(JobCommand::ReplaceHttpInput { .. })
        ));
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replay_skips_finished_and_discarded_attempts() -> Result<()> {
        let (listener, address) = FakeCoordinator::bind("127.0.0.1:0").await?;
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept connection");
            let socket = accept_async(stream).await.expect("accept websocket");
            let (mut writer, mut reader) = socket.split();
            expect_join(&mut reader).await;
            send_join_reply(&mut writer).await;
            expect_announce(&mut reader, 1).await;
            send_announce_reply(&mut writer).await;
            let mut frames = Vec::new();
            while let Some(message) = reader.next().await {
                let Ok(Message::Text(text)) = message else {
                    continue;
                };
                frames.push(text.to_string());
            }
            frames
        });
        let config = FakeCoordinator {
            address,
            server: tokio::spawn(async {}),
        }
        .worker_config(WorkerTestConfig::continuous());
        let connected = ConnectedWorker::connect(&config).await?;
        let mut worker = MultiplexedWorker::from_connected(connected);
        let (live_command, mut live_commands) = mpsc::unbounded_channel();
        let (cancel_command, mut cancel_commands) = mpsc::unbounded_channel();
        let (done_command, done_commands) = mpsc::unbounded_channel();
        drop(done_commands);
        let jobs = HashMap::from([
            (
                "replay-live".into(),
                MultiplexJob {
                    job: missing_input_job("replay-live"),
                    command: live_command,
                    state: WorkerJobReportState::default(),
                    finished: false,
                    cancelling: false,
                    replacement: None,
                },
            ),
            (
                "replay-cancel".into(),
                MultiplexJob {
                    job: missing_input_job("replay-cancel"),
                    command: cancel_command,
                    state: WorkerJobReportState::default(),
                    finished: false,
                    cancelling: true,
                    replacement: None,
                },
            ),
            (
                "replay-done".into(),
                MultiplexJob {
                    job: missing_input_job("replay-done"),
                    command: done_command,
                    state: WorkerJobReportState::default(),
                    finished: true,
                    cancelling: false,
                    replacement: None,
                },
            ),
        ]);
        let mut pending = HashMap::new();
        let mut pending_acks = HashMap::new();

        assert!(
            replay_multiplex_jobs(&mut worker, &jobs, &mut pending, &mut pending_acks).await,
            "a closed command channel must not drop the new socket"
        );
        drop(worker);
        let frames = server.await.expect("replay server");
        let text = frames.join("\n");
        assert!(
            text.contains("replay-live"),
            "a live missing input is still requested: {text}"
        );
        assert!(
            !text.contains("replay-cancel"),
            "a discarded attempt must not be announced again: {text}"
        );
        assert!(
            frames.iter().all(|frame| {
                !frame.contains("replay-done")
                    || (frame.contains("job_timing")
                        && !frame.contains("transfer_failed")
                        && !frame.contains("job_active")
                        && !frame.contains("pull_work"))
            }),
            "a finished attempt must not request another input: {text}"
        );
        assert!(matches!(
            live_commands.try_recv(),
            Ok(JobCommand::TransferStarted(_))
        ));
        assert!(cancel_commands.try_recv().is_err());
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn chunk_stream_clears_the_http_transfer_used_on_reconnect() -> Result<()> {
        let job = missing_input_job("chunk-switch");
        let (command, _commands) = mpsc::unbounded_channel();
        let mut stored = job.clone();
        stored.assignment.transfer = Some(download_transfer("http://127.0.0.1/movie.mkv"));
        let mut jobs = HashMap::from([(
            "chunk-switch".into(),
            MultiplexJob {
                job: stored,
                command,
                state: WorkerJobReportState::default(),
                finished: false,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut pending = HashMap::new();
        let mut no_work = HashMap::new();
        let mut pending_acks = HashMap::new();
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
        let (output, _) = mpsc::unbounded_channel();
        let mut completed_pulls = 0;

        assert!(handle_multiplex_frame(
            Ok(WorkerFrame::Push(WorkerPush::Started(started_payload(
                &job
            )))),
            &mut jobs,
            &mut pending,
            &mut no_work,
            &mut pending_acks,
            &mut scheduler,
            &output,
            &mut completed_pulls,
            None,
        )?);
        assert!(
            jobs.get("chunk-switch")
                .is_some_and(|job| job.job.assignment.transfer.is_none()),
            "a chunk stream must clear the stored HTTP transfer before reconnect"
        );

        let frames = replay_frames(&jobs).await?;
        let text = frames.join("\n");
        assert!(
            text.contains("transfer_failed") && text.contains("pull_work"),
            "reconnect must request the chunk stream that replaced the HTTP download: {text}"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn chunk_stream_restarts_while_the_http_file_remains() -> Result<()> {
        let job_id = format!("chunk-restart-file-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let job = http_download_job(&job_id, root.clone(), 8, "http://127.0.0.1/movie.mkv");
        fs::create_dir_all(&root)?;
        fs::write(job.input_path(), b"old-body")?;
        let (command, _commands) = mpsc::unbounded_channel();
        let mut jobs = HashMap::from([(
            job_id.clone(),
            MultiplexJob {
                job: job.clone(),
                command,
                state: WorkerJobReportState::default(),
                finished: false,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut pending = HashMap::new();
        let mut no_work = HashMap::new();
        let mut pending_acks = HashMap::new();
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
        let (output, _) = mpsc::unbounded_channel();
        let mut completed_pulls = 0;

        assert!(handle_multiplex_frame(
            Ok(WorkerFrame::Push(WorkerPush::Started(started_payload(
                &job
            )))),
            &mut jobs,
            &mut pending,
            &mut no_work,
            &mut pending_acks,
            &mut scheduler,
            &output,
            &mut completed_pulls,
            None,
        )?);
        assert!(
            jobs.get(&job_id)
                .is_some_and(|job| job.job.assignment.transfer.is_none()),
            "a chunk stream clears the stored HTTP transfer"
        );

        let frames = replay_frames(&jobs).await?;
        let text = frames.join("\n");
        assert!(
            text.contains("transfer_failed") && text.contains("pull_work"),
            "reconnect must request chunks while the replaced HTTP object is still on disk: {text}"
        );
        let again = replay_frames(&jobs).await?;
        let again_text = again.join("\n");
        assert!(
            again_text.contains("transfer_failed") && again_text.contains("pull_work"),
            "a later reconnect must request the same chunk stream until the new input is ready: {again_text}"
        );
        handle_multiplex_output_offline(
            MultiplexOutput::InputReady {
                job_id: job_id.clone(),
            },
            &mut jobs,
            &mut pending,
            &mut scheduler,
            &output,
            None,
        )?;
        let ready = replay_frames(&jobs).await?;
        let ready_text = ready.join("\n");
        assert!(
            ready
                .iter()
                .all(|frame| !frame.contains("transfer_failed") && !frame.contains("pull_work")),
            "the chunk restart ends once the new input is ready: {ready_text}"
        );
        assert_eq!(fs::read(job.input_path())?, b"old-body");
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn websocket_resend_requests_chunks_while_the_http_file_remains() -> Result<()> {
        let job_id = format!("ws-resend-file-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let job = http_download_job(&job_id, root.clone(), 8, "http://127.0.0.1/movie.mkv");
        fs::create_dir_all(&root)?;
        fs::write(job.input_path(), b"old-body")?;
        let (command, _commands) = mpsc::unbounded_channel();
        let mut jobs = HashMap::from([(
            job_id.clone(),
            MultiplexJob {
                job: job.clone(),
                command,
                state: WorkerJobReportState::default(),
                finished: false,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut pending =
            HashMap::from([("14".into(), (JobKind::CrfSearch, Some(job_id.clone())))]);
        let mut assignment = job.assignment.clone();
        assignment.transfer = None;
        let mut no_work = HashMap::new();
        let mut pending_acks = HashMap::new();
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
        let (output, _) = mpsc::unbounded_channel();
        let mut completed_pulls = 0;
        handle_multiplex_frame(
            Ok(WorkerFrame::Text(pull_assignment_reply(14, assignment))),
            &mut jobs,
            &mut pending,
            &mut no_work,
            &mut pending_acks,
            &mut scheduler,
            &output,
            &mut completed_pulls,
            None,
        )?;

        let frames = replay_frames(&jobs).await?;
        let text = frames.join("\n");
        assert!(
            text.contains("transfer_failed") && text.contains("pull_work"),
            "a websocket resend must request chunks while the old HTTP object is still on disk: {text}"
        );
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ready_input_is_not_replaced_by_a_later_chunk_stream() -> Result<()> {
        let job_id = format!("ready-input-started-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let job = http_download_job(&job_id, root.clone(), 8, "http://127.0.0.1/movie.mkv");
        fs::create_dir_all(&root)?;
        fs::write(job.input_path(), b"old-body")?;
        job.input_ready.store(true, Ordering::Release);
        let (command, _commands) = mpsc::unbounded_channel();
        let mut jobs = HashMap::from([(
            job_id.clone(),
            MultiplexJob {
                job: job.clone(),
                command,
                state: WorkerJobReportState::default(),
                finished: false,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut pending = HashMap::new();
        let mut no_work = HashMap::new();
        let mut pending_acks = HashMap::new();
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
        let (output, _) = mpsc::unbounded_channel();
        let mut completed_pulls = 0;
        handle_multiplex_frame(
            Ok(WorkerFrame::Push(WorkerPush::Started(started_payload(
                &job,
            )))),
            &mut jobs,
            &mut pending,
            &mut no_work,
            &mut pending_acks,
            &mut scheduler,
            &output,
            &mut completed_pulls,
            None,
        )?;

        let frames = replay_frames(&jobs).await?;
        let text = frames.join("\n");
        assert!(
            frames.iter().all(|frame| {
                !frame.contains("transfer_failed") && !frame.contains("pull_work")
            }),
            "a chunk stream after the input is ready must not be requested again: {text}"
        );
        assert!(
            jobs.get(&job_id)
                .is_some_and(|job| job.job.assignment.transfer.is_some()),
            "a late chunk stream leaves the stored HTTP transfer in place"
        );
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn websocket_resend_after_ready_input_does_not_request_chunks() -> Result<()> {
        let job_id = format!("ready-input-resend-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let job = http_download_job(&job_id, root.clone(), 8, "http://127.0.0.1/movie.mkv");
        fs::create_dir_all(&root)?;
        fs::write(job.input_path(), b"old-body")?;
        job.input_ready.store(true, Ordering::Release);
        let (command, _commands) = mpsc::unbounded_channel();
        let mut jobs = HashMap::from([(
            job_id.clone(),
            MultiplexJob {
                job: job.clone(),
                command,
                state: WorkerJobReportState {
                    chunk_restart: true,
                    ..WorkerJobReportState::default()
                },
                finished: false,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut pending =
            HashMap::from([("15".into(), (JobKind::CrfSearch, Some(job_id.clone())))]);
        let mut assignment = job.assignment.clone();
        assignment.transfer = None;
        let mut no_work = HashMap::new();
        let mut pending_acks = HashMap::new();
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
        let (output, _) = mpsc::unbounded_channel();
        let mut completed_pulls = 0;
        handle_multiplex_frame(
            Ok(WorkerFrame::Text(pull_assignment_reply(15, assignment))),
            &mut jobs,
            &mut pending,
            &mut no_work,
            &mut pending_acks,
            &mut scheduler,
            &output,
            &mut completed_pulls,
            None,
        )?;

        let frames = replay_frames(&jobs).await?;
        let text = frames.join("\n");
        assert!(
            frames
                .iter()
                .all(|frame| !frame.contains("transfer_failed") && !frame.contains("pull_work")),
            "a websocket resend after the input is ready must not be requested again: {text}"
        );
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replay_does_not_announce_an_attempt_whose_task_exited() -> Result<()> {
        let (open_command, mut open_commands) = mpsc::unbounded_channel();
        let (dead_command, dead_commands) = mpsc::unbounded_channel();
        drop(dead_commands);
        let jobs = HashMap::from([
            (
                "replay-open".into(),
                MultiplexJob {
                    job: missing_input_job("replay-open"),
                    command: open_command,
                    state: WorkerJobReportState::default(),
                    finished: false,
                    cancelling: false,
                    replacement: None,
                },
            ),
            (
                "replay-dead".into(),
                MultiplexJob {
                    job: missing_input_job("replay-dead"),
                    command: dead_command,
                    state: WorkerJobReportState::default(),
                    finished: false,
                    cancelling: false,
                    replacement: None,
                },
            ),
        ]);

        let frames = replay_frames(&jobs).await?;
        let text = frames.join("\n");
        assert!(
            text.contains("replay-open") && text.contains("job_active"),
            "a live attempt is still announced: {text}"
        );
        assert!(
            frames.iter().all(|frame| {
                !frame.contains("replay-dead")
                    || (frame.contains("job_timing")
                        && !frame.contains("job_active")
                        && !frame.contains("transfer_failed")
                        && !frame.contains("pull_work"))
            }),
            "an attempt whose task has exited must not be announced again: {text}"
        );
        assert!(
            jobs.get("replay-dead").is_some_and(|job| !job.cancelling),
            "a closed command channel is not a discarded attempt"
        );
        assert!(matches!(
            open_commands.try_recv(),
            Ok(JobCommand::TransferStarted(_))
        ));
        Ok(())
    }

    async fn replay_frames(jobs: &HashMap<String, MultiplexJob>) -> Result<Vec<String>> {
        let (listener, address) = FakeCoordinator::bind("127.0.0.1:0").await?;
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept connection");
            let socket = accept_async(stream).await.expect("accept websocket");
            let (mut writer, mut reader) = socket.split();
            expect_join(&mut reader).await;
            send_join_reply(&mut writer).await;
            expect_announce(&mut reader, 1).await;
            send_announce_reply(&mut writer).await;
            let mut frames = Vec::new();
            while let Some(message) = reader.next().await {
                let Ok(Message::Text(text)) = message else {
                    continue;
                };
                frames.push(text.to_string());
            }
            frames
        });
        let config = FakeCoordinator {
            address,
            server: tokio::spawn(async {}),
        }
        .worker_config(WorkerTestConfig::continuous());
        let connected = ConnectedWorker::connect(&config).await?;
        let mut worker = MultiplexedWorker::from_connected(connected);
        let mut pending = HashMap::new();
        let mut pending_acks = HashMap::new();
        assert!(
            replay_multiplex_jobs(&mut worker, jobs, &mut pending, &mut pending_acks).await,
            "replay must keep the socket open"
        );
        drop(worker);
        Ok(server.await.expect("replay server"))
    }

    #[test]
    fn terminal_ack_identity_covers_every_terminal_outcome() {
        let states = [
            (
                WorkerJobReportState {
                    crf_completed: Some(CrfSearchCompletedPayload {
                        job_id: "crf-123".into(),
                        video_id: 123,
                        result: "ok".into(),
                        chosen_crf: 30.0,
                        results: Vec::new(),
                    }),
                    ..WorkerJobReportState::default()
                },
                "crf_search_completed",
            ),
            (
                WorkerJobReportState {
                    encode_completed: Some(EncodeCompletedPayload {
                        job_id: "encode-123".into(),
                        video_id: 123,
                        source_name: "movie.mkv".into(),
                        output_path: "movie.av1.mkv".into(),
                        output_bytes: 500,
                        output_percent: 50.0,
                    }),
                    ..WorkerJobReportState::default()
                },
                "encode_completed",
            ),
            (
                WorkerJobReportState {
                    failure: Some(FailureReportPayload {
                        job_id: "failed-123".into(),
                        video_id: 123,
                        stage: "encode".into(),
                        category: "process_failure".into(),
                        code: "EXIT_254".into(),
                        message: "failed".into(),
                        context: json!({"exit_code": 254}),
                        retriable: false,
                        stderr_excerpt: None,
                    }),
                    ..WorkerJobReportState::default()
                },
                "video_failed",
            ),
            (
                WorkerJobReportState {
                    control_state: Some(ControlStatePayload {
                        state: ControlState::Stopped,
                        active_video_id: Some(123),
                        job_id: Some("stopped-123".into()),
                        command_id: Some("stop-123".into()),
                    }),
                    ..WorkerJobReportState::default()
                },
                "control_state",
            ),
        ];

        for (state, event_name) in states {
            let (commands, _) = mpsc::unbounded_channel();
            let job = MultiplexJob {
                job: probe_phase_job("terminal-123"),
                command: commands,
                state,
                finished: true,
                cancelling: false,
                replacement: None,
            };
            assert_eq!(terminal_event_name(&job), Some(event_name));
        }
    }

    #[test]
    fn reconnect_progress_identifies_active_encode_without_prior_progress() {
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::Encode,
                job_id: "encode-123".into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 1_000,
                chunk_size_bytes: 256,
                target_vmaf: 95.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: vec!["encode".into(), "--input".into(), "movie.mkv".into()],
                crf_search_args: Vec::new(),
            },
            PathBuf::from("/tmp/encode-123"),
            PathBuf::from("/tmp/encode-123/movie.mkv"),
        );

        assert!(matches!(
            encode_reconnect_progress(&job, &WorkerJobReportState::default(), false),
            Some(EncodeProgressPayload {
                job_id,
                video_id: 123,
                percent: 0.0,
                ..
            }) if job_id == "encode-123"
        ));
    }

    #[test]
    fn multiplex_reconnect_retains_job_control_state() {
        let mut state = WorkerJobReportState::default();
        let paused = ControlStatePayload {
            state: ControlState::Paused,
            active_video_id: Some(123),
            job_id: Some("crf-123".into()),
            command_id: Some("pause-123".into()),
        };

        record_multiplex_event(&mut state, &ClientEvent::ControlState(paused.clone()));

        assert_eq!(state.control_state, Some(paused));
    }

    #[test]
    fn encode_assignment_replaces_server_input_and_preserves_encode_options() {
        let input = std::env::temp_dir().join("worker-local-input.mkv");
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::Encode,
                job_id: "encode-job".into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 1,
                chunk_size_bytes: 1,
                target_vmaf: 0.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: vec![
                    "ab-av1".into(),
                    "encode".into(),
                    "--input".into(),
                    "/server/movie.mkv".into(),
                    "--crf".into(),
                    "30".into(),
                    "--verify".into(),
                    "--verify-decode".into(),
                    "--verify-duration".into(),
                    "--fail-fast".into(),
                    "--output".into(),
                    "encoded.mkv".into(),
                ],
                crf_search_args: Vec::new(),
            },
            std::env::temp_dir(),
            input.clone(),
        );

        let config = job.encode_config().expect("encode config");
        assert_eq!(config.input(), input.as_path());
        assert!(config.encode_to.verify);
        assert!(config.encode_to.verify_decode);
        assert!(config.encode_to.verify_duration);
        assert!(config.encode_to.fail_fast);

        let mut shared_assignment = job.assignment.clone();
        shared_assignment.output_shared_path = Some("/shared/movie.av1.mkv".into());
        let shared_job = WorkerJob::new(shared_assignment, std::env::temp_dir(), input);
        let shared_config = shared_job.encode_config().expect("shared encode config");
        assert_eq!(
            shared_config.output(),
            Some(Path::new("/shared/movie.av1.mkv"))
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn encode_uploads_output_before_reporting_completion() -> Result<()> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let server = std::thread::spawn(move || -> Result<Vec<u8>> {
            let (mut stream, _) = listener.accept()?;
            let mut request = Vec::new();
            let mut buffer = [0; 4096];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = stream.read(&mut buffer)?;
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..read]);
            }
            let header_end = request
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .context("missing HTTP request header terminator")?
                + 4;
            let headers = String::from_utf8_lossy(&request[..header_end]);
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then_some(value.trim())
                })
                .context("missing output content length")?
                .parse::<usize>()?;
            while request.len() < header_end + content_length {
                let read = stream.read(&mut buffer)?;
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..read]);
            }
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")?;
            Ok(request[header_end..header_end + content_length].to_vec())
        });

        let input_dir =
            std::env::temp_dir().join(format!("ab-av1-multiplex-encode-{}", std::process::id()));
        fs::create_dir_all(&input_dir)?;
        let input = input_dir.join("movie.mkv");
        fs::write(&input, b"input-bytes")?;
        crate::command::encode::test_hooks::set_fixture("stderr-ffmpeg-progress");
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::Encode,
                job_id: "upload-job".into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 11,
                chunk_size_bytes: 1,
                target_vmaf: 0.0,
                transfer: None,
                output_transfer: Some(TransferSpec {
                    url: format!("http://{address}"),
                    auth: TransferAuth {
                        scheme: "Bearer".into(),
                        header: "Authorization".into(),
                        value: "token".into(),
                    },
                }),
                output_shared_path: None,
                encode_args: vec![
                    "ab-av1".into(),
                    "encode".into(),
                    "--input".into(),
                    "/server/movie.mkv".into(),
                    "--output".into(),
                    "/server/movie.av1.mkv".into(),
                    "--crf".into(),
                    "30".into(),
                ],
                crf_search_args: Vec::new(),
            },
            input_dir.clone(),
            input,
        );
        let (output, mut outputs) = mpsc::unbounded_channel();
        let (_commands, mut commands) = mpsc::unbounded_channel();
        let result = run_multiplex_encode(
            &job,
            Arc::new(Ffprobe {
                duration: Ok(Duration::from_secs(120)),
                has_audio: false,
                max_audio_channels: None,
                fps: Ok(24.0),
                resolution: Some((1920, 1080)),
                is_image: false,
                pix_fmt: Some("yuv420p".into()),
            }),
            &mut commands,
            &output,
        )
        .await;
        crate::command::encode::test_hooks::clear();
        result?;
        let uploaded = server.join().expect("upload server thread")?;
        assert!(!uploaded.is_empty());
        let mut completed = false;
        while let Ok(item) = outputs.try_recv() {
            if matches!(
                item,
                MultiplexOutput::Event {
                    event: ClientEvent::EncodeCompleted(_),
                    ..
                }
            ) {
                completed = true;
            }
        }
        assert!(completed, "completion must follow successful upload");
        let _ = fs::remove_dir_all(input_dir);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn http_output_retries_transient_status_with_same_encoded_bytes() -> Result<()> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let server = std::thread::spawn(move || -> Result<Vec<Vec<u8>>> {
            let mut bodies = Vec::new();
            for attempt in 0..2 {
                let (mut stream, _) = listener.accept()?;
                let mut request = Vec::new();
                let mut buffer = [0; 4096];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    let read = stream.read(&mut buffer)?;
                    if read == 0 {
                        bail!("connection closed before headers")
                    }
                    request.extend_from_slice(&buffer[..read]);
                }
                let header_end = request
                    .windows(4)
                    .position(|window| window == b"\r\n\r\n")
                    .unwrap()
                    + 4;
                let headers = String::from_utf8_lossy(&request[..header_end]);
                let content_length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then_some(value.trim())
                    })
                    .context("missing content length")?
                    .parse::<usize>()?;
                while request.len() < header_end + content_length {
                    let read = stream.read(&mut buffer)?;
                    if read == 0 {
                        bail!("connection closed before body")
                    }
                    request.extend_from_slice(&buffer[..read]);
                }
                bodies.push(request[header_end..header_end + content_length].to_vec());
                let status = if attempt == 0 {
                    "503 Service Unavailable"
                } else {
                    "204 No Content"
                };
                stream.write_all(
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n").as_bytes(),
                )?;
            }
            Ok(bodies)
        });
        let job = probe_phase_job("retry-http-output");
        let output_path =
            std::env::temp_dir().join(format!("ab-av1-retry-output-{}.mkv", std::process::id()));
        fs::write(&output_path, b"completed-encode")?;
        let transfer = TransferSpec {
            url: format!("http://{address}"),
            auth: TransferAuth {
                scheme: "Bearer".into(),
                header: "Authorization".into(),
                value: "token".into(),
            },
        };
        let (output, _) = mpsc::unbounded_channel();
        let (_commands, mut commands) = mpsc::unbounded_channel();
        assert_eq!(
            upload_multiplex_output(
                &job,
                &output_path,
                &transfer,
                16,
                &mut commands,
                &output,
                false
            )
            .await?,
            None
        );
        let bodies = server.join().expect("HTTP upload server")?;
        assert_eq!(
            bodies,
            vec![b"completed-encode".to_vec(), b"completed-encode".to_vec()]
        );
        fs::remove_file(output_path)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stop_during_http_retry_backoff_prevents_another_request() -> Result<()> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let (request_seen, request_received) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || -> Result<bool> {
            let (mut stream, _) = listener.accept()?;
            let mut request = Vec::new();
            let mut buffer = [0; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = stream.read(&mut buffer)?;
                if read == 0 {
                    bail!("closed before headers")
                }
                request.extend_from_slice(&buffer[..read]);
            }
            let header_end = request
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .unwrap()
                + 4;
            let content_length = String::from_utf8_lossy(&request[..header_end])
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then_some(value.trim())
                })
                .context("missing content length")?
                .parse::<usize>()?;
            while request.len() < header_end + content_length {
                let read = stream.read(&mut buffer)?;
                if read == 0 {
                    bail!("closed before body")
                }
                request.extend_from_slice(&buffer[..read]);
            }
            stream.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")?;
            listener.set_nonblocking(true)?;
            request_seen
                .send(())
                .map_err(|_| anyhow!("test receiver dropped"))?;
            std::thread::sleep(Duration::from_millis(700));
            Ok(matches!(listener.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock))
        });
        let job = probe_phase_job("stop-http-retry");
        let output_path =
            std::env::temp_dir().join(format!("ab-av1-stop-retry-{}.mkv", std::process::id()));
        fs::write(&output_path, b"data")?;
        let transfer = TransferSpec {
            url: format!("http://{address}"),
            auth: TransferAuth {
                scheme: "Bearer".into(),
                header: "Authorization".into(),
                value: "token".into(),
            },
        };
        let (commands, mut command_receiver) = mpsc::unbounded_channel();
        let (output, _) = mpsc::unbounded_channel();
        {
            let mut upload = std::pin::pin!(upload_multiplex_output(
                &job,
                &output_path,
                &transfer,
                4,
                &mut command_receiver,
                &output,
                false
            ));
            tokio::select! {
                result = &mut upload => panic!("upload ended before stop command: {result:?}"),
                seen = tokio::task::spawn_blocking(move || request_received.recv()) => seen.context("join request signal")?.context("request signal closed")?,
            }
            commands.send(JobCommand::Control(ControlPayload {
                action: ControlAction::Stop,
                video_id: Some(123),
                job_id: Some("stop-http-retry".into()),
                command_id: Some("stop-http-retry".into()),
            }))?;
            assert_eq!(upload.await?, Some(WorkerJobOutcome::Stopped));
        }
        assert!(
            server.join().expect("HTTP retry server")?,
            "no retry request should follow stop"
        );
        fs::remove_file(output_path)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stop_during_http_input_does_not_fall_through_to_execution() -> Result<()> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let server = std::thread::spawn(move || -> Result<()> {
            listener.set_nonblocking(true)?;
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            let (mut stream, _) = loop {
                match listener.accept() {
                    Ok(connection) => break connection,
                    Err(error)
                        if error.kind() == io::ErrorKind::WouldBlock
                            && std::time::Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                    Err(error) => return Err(error.into()),
                }
            };
            let mut request = [0; 4096];
            let _ = stream.read(&mut request)?;
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n")?;
            std::thread::sleep(Duration::from_millis(25));
            let _ = stream.write_all(b"data");
            Ok(())
        });
        let job_id = format!("stop-http-input-{}", std::process::id());
        let input_dir = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&input_dir);
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id: job_id.clone(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 4,
                chunk_size_bytes: 4,
                target_vmaf: 95.0,
                transfer: Some(TransferSpec {
                    url: format!("http://{address}"),
                    auth: TransferAuth {
                        scheme: "Bearer".into(),
                        header: "Authorization".into(),
                        value: "token".into(),
                    },
                }),
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: Vec::new(),
            },
            input_dir.clone(),
            input_dir.join("movie.mkv"),
        );
        let (commands, mut command_receiver) = mpsc::unbounded_channel();
        let (output, mut outputs) = mpsc::unbounded_channel();
        commands.send(JobCommand::Control(ControlPayload {
            action: ControlAction::Stop,
            video_id: Some(123),
            job_id: Some(job_id),
            command_id: Some("stop-http-input".into()),
        }))?;

        assert_eq!(
            download_multiplex_input(
                &job,
                job.assignment.transfer.as_ref().expect("http transfer"),
                job.assignment.size_bytes,
                &mut command_receiver,
                &output,
                false,
            )
            .await?,
            Some(WorkerJobOutcome::Stopped)
        );
        assert!(matches!(
            outputs.recv().await,
            Some(MultiplexOutput::Event {
                event: ClientEvent::ControlState(ControlStatePayload {
                    state: ControlState::Stopped,
                    ..
                }),
                ..
            })
        ));
        assert!(!job.input_path().exists());
        server.join().expect("HTTP input server")?;
        let _ = fs::remove_dir_all(input_dir);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn http_input_retries_interrupted_body_from_byte_zero() -> Result<()> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let server = std::thread::spawn(move || -> Result<()> {
            let (mut first, _) = listener.accept()?;
            let mut request = [0; 1024];
            let _ = first.read(&mut request)?;
            first.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nno")?;
            drop(first);
            let (mut second, _) = listener.accept()?;
            let _ = second.read(&mut request)?;
            second.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata")?;
            Ok(())
        });
        let job_id = format!("retry-http-input-{}", std::process::id());
        let input_dir = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&input_dir);
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id,
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 4,
                chunk_size_bytes: 4,
                target_vmaf: 95.0,
                transfer: Some(TransferSpec {
                    url: format!("http://{address}"),
                    auth: TransferAuth {
                        scheme: "Bearer".into(),
                        header: "Authorization".into(),
                        value: "token".into(),
                    },
                }),
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: Vec::new(),
            },
            input_dir.clone(),
            input_dir.join("movie.mkv"),
        );
        let (_commands, mut commands) = mpsc::unbounded_channel();
        let (output, _) = mpsc::unbounded_channel();
        assert_eq!(
            download_multiplex_input(
                &job,
                job.assignment.transfer.as_ref().expect("http transfer"),
                job.assignment.size_bytes,
                &mut commands,
                &output,
                false,
            )
            .await?,
            None
        );
        server.join().expect("HTTP input server")?;
        assert_eq!(fs::read(job.input_path())?, b"data");
        fs::remove_dir_all(input_dir)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stop_during_http_output_does_not_report_completion() -> Result<()> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let server = std::thread::spawn(move || -> Result<()> {
            listener.set_nonblocking(true)?;
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            let (mut stream, _) = loop {
                match listener.accept() {
                    Ok(connection) => break connection,
                    Err(error)
                        if error.kind() == io::ErrorKind::WouldBlock
                            && std::time::Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                    Err(error) => return Err(error.into()),
                }
            };
            let mut request = Vec::new();
            let mut buffer = [0; 4096];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = stream.read(&mut buffer)?;
                if read == 0 {
                    return Ok(());
                }
                request.extend_from_slice(&buffer[..read]);
            }
            let header_end = request
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .context("missing HTTP request header terminator")?
                + 4;
            let headers = String::from_utf8_lossy(&request[..header_end]);
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then_some(value.trim())
                })
                .context("missing output content length")?
                .parse::<usize>()?;
            std::thread::sleep(Duration::from_millis(25));
            while request.len() < header_end + content_length {
                match stream.read(&mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(read) => request.extend_from_slice(&buffer[..read]),
                }
            }
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
            Ok(())
        });
        let job = probe_phase_job("stop-http-output");
        let output_path = std::env::temp_dir().join(format!(
            "ab-av1-stop-http-output-{}.mkv",
            std::process::id()
        ));
        let output_file = fs::File::create(&output_path)?;
        output_file.set_len(4 * 1024 * 1024)?;
        let transfer = TransferSpec {
            url: format!("http://{address}"),
            auth: TransferAuth {
                scheme: "Bearer".into(),
                header: "Authorization".into(),
                value: "token".into(),
            },
        };
        let (commands, mut command_receiver) = mpsc::unbounded_channel();
        let (output, mut outputs) = mpsc::unbounded_channel();
        commands.send(JobCommand::Control(ControlPayload {
            action: ControlAction::Stop,
            video_id: Some(123),
            job_id: Some("stop-http-output".into()),
            command_id: Some("stop-http-output".into()),
        }))?;

        assert_eq!(
            upload_multiplex_output(
                &job,
                &output_path,
                &transfer,
                4 * 1024 * 1024,
                &mut command_receiver,
                &output,
                false,
            )
            .await?,
            Some(WorkerJobOutcome::Stopped)
        );
        assert!(matches!(
            outputs.recv().await,
            Some(MultiplexOutput::Event {
                event: ClientEvent::ControlState(ControlStatePayload {
                    state: ControlState::Stopped,
                    ..
                }),
                ..
            })
        ));
        while let Ok(event) = outputs.try_recv() {
            assert!(!matches!(
                event,
                MultiplexOutput::Event {
                    event: ClientEvent::EncodeCompleted(_),
                    ..
                }
            ));
        }
        server.join().expect("HTTP output server")?;
        fs::remove_file(output_path)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn paused_http_output_waits_for_resume_before_uploading() -> Result<()> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let server = std::thread::spawn(move || -> Result<Vec<u8>> {
            let (mut stream, _) = listener.accept()?;
            let mut request = Vec::new();
            let mut buffer = [0; 4096];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = stream.read(&mut buffer)?;
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..read]);
            }
            let header_end = request
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .context("missing HTTP request header terminator")?
                + 4;
            let headers = String::from_utf8_lossy(&request[..header_end]);
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then_some(value.trim())
                })
                .context("missing output content length")?
                .parse::<usize>()?;
            while request.len() < header_end + content_length {
                let read = stream.read(&mut buffer)?;
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..read]);
            }
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")?;
            Ok(request[header_end..header_end + content_length].to_vec())
        });

        let job = probe_phase_job("pause-http-output");
        let output_path = std::env::temp_dir().join(format!(
            "ab-av1-pause-http-output-{}.mkv",
            std::process::id()
        ));
        fs::write(&output_path, b"data")?;
        let transfer = TransferSpec {
            url: format!("http://{address}"),
            auth: TransferAuth {
                scheme: "Bearer".into(),
                header: "Authorization".into(),
                value: "token".into(),
            },
        };
        let (commands, mut command_receiver) = mpsc::unbounded_channel();
        let (output, mut outputs) = mpsc::unbounded_channel();
        let result = {
            let mut upload = std::pin::pin!(upload_multiplex_output(
                &job,
                &output_path,
                &transfer,
                4,
                &mut command_receiver,
                &output,
                true,
            ));

            assert!(
                tokio::time::timeout(Duration::from_millis(25), upload.as_mut())
                    .await
                    .is_err()
            );

            commands.send(JobCommand::Control(ControlPayload {
                action: ControlAction::Resume,
                video_id: Some(123),
                job_id: Some("pause-http-output".into()),
                command_id: Some("resume-http-output".into()),
            }))?;
            upload.await?
        };
        assert_eq!(result, None);
        assert_eq!(server.join().expect("HTTP output server")?, b"data");
        assert!(matches!(
            outputs.try_recv(),
            Ok(MultiplexOutput::Event {
                event: ClientEvent::ControlState(ControlStatePayload {
                    state: ControlState::Running,
                    ..
                }),
                ..
            })
        ));
        fs::remove_file(output_path)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn multiplex_encode_sends_heartbeat_without_ffmpeg_progress() -> Result<()> {
        let input_dir =
            std::env::temp_dir().join(format!("ab-av1-multiplex-heartbeat-{}", std::process::id()));
        fs::create_dir_all(&input_dir)?;
        let input = input_dir.join("movie.mkv");
        fs::write(&input, b"input-bytes")?;
        crate::command::encode::test_hooks::set_fixture("sleep-long");
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::Encode,
                job_id: "heartbeat-job".into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 11,
                chunk_size_bytes: 1,
                target_vmaf: 0.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: vec![
                    "encode".into(),
                    "--input".into(),
                    "/server/movie.mkv".into(),
                    "--output".into(),
                    input_dir.join("movie.av1.mkv").display().to_string(),
                    "--crf".into(),
                    "30".into(),
                ],
                crf_search_args: Vec::new(),
            },
            input_dir.clone(),
            input,
        );
        let (output, mut outputs) = mpsc::unbounded_channel();
        let (commands, mut command_receiver) = mpsc::unbounded_channel();
        let mut run = std::pin::pin!(run_multiplex_encode_with_heartbeat_interval(
            &job,
            Arc::new(Ffprobe {
                duration: Ok(Duration::from_secs(120)),
                has_audio: false,
                max_audio_channels: None,
                fps: Ok(24.0),
                resolution: Some((1920, 1080)),
                is_image: false,
                pix_fmt: Some("yuv420p".into()),
            }),
            &mut command_receiver,
            &output,
            Duration::from_millis(1),
        ));

        commands.send(JobCommand::Control(ControlPayload {
            action: ControlAction::Pause,
            video_id: Some(123),
            job_id: Some("heartbeat-job".into()),
            command_id: Some("pause-before-encode".into()),
        }))?;
        assert!(matches!(
            tokio::select! {
                item = outputs.recv() => item,
                result = &mut run => panic!("encode ended early: {result:?}"),
            },
            Some(MultiplexOutput::Event {
                event: ClientEvent::EncodeProgress(_),
                ..
            })
        ));
        let paused = tokio::time::timeout(Duration::from_millis(100), async {
            loop {
                match outputs.recv().await {
                    Some(MultiplexOutput::Event {
                        event:
                            ClientEvent::ControlState(ControlStatePayload {
                                state: ControlState::Paused,
                                ..
                            }),
                        ..
                    }) => break true,
                    Some(_) => continue,
                    None => break false,
                }
            }
        })
        .await
        .unwrap_or(false);
        assert!(paused, "pause must be acknowledged before encode starts");
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut run)
                .await
                .is_err(),
            "paused encode must not advance before resume"
        );
        commands.send(JobCommand::Control(ControlPayload {
            action: ControlAction::Resume,
            video_id: Some(123),
            job_id: Some("heartbeat-job".into()),
            command_id: Some("resume-before-encode".into()),
        }))?;
        let heartbeat = tokio::time::timeout(Duration::from_millis(100), async {
            loop {
                tokio::select! {
                    item = outputs.recv() => match item {
                        Some(MultiplexOutput::Event {
                            event: ClientEvent::Heartbeat(_),
                            ..
                        }) => break true,
                        Some(_) => continue,
                        None => break false,
                    },
                    result = &mut run => panic!("encode ended early: {result:?}"),
                }
            }
        })
        .await
        .unwrap_or(false);

        commands.send(JobCommand::Control(ControlPayload {
            action: ControlAction::Stop,
            video_id: Some(123),
            job_id: Some("heartbeat-job".into()),
            command_id: Some("stop-heartbeat-job".into()),
        }))?;
        assert!(matches!(run.await?, WorkerJobOutcome::Stopped));
        let mut stopped = false;
        while let Ok(item) = outputs.try_recv() {
            stopped |= matches!(
                item,
                MultiplexOutput::Event {
                    event: ClientEvent::ControlState(ControlStatePayload {
                        state: ControlState::Stopped,
                        active_video_id: Some(123),
                        ref job_id,
                        ref command_id,
                    }),
                    ..
                } if job_id.as_deref() == Some("heartbeat-job")
                    && command_id.as_deref() == Some("stop-heartbeat-job")
            );
        }
        assert!(stopped);
        crate::command::encode::test_hooks::clear();
        let _ = fs::remove_dir_all(input_dir);
        assert!(heartbeat);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_replays_finished_encode_until_acknowledged() -> Result<()> {
        let (listener, address) = FakeCoordinator::bind("127.0.0.1:0").await?;
        let input = std::env::temp_dir().join(format!(
            "ab-av1-multiplex-client-input-{}.mkv",
            std::process::id()
        ));
        let output = std::env::temp_dir().join(format!(
            "ab-av1-multiplex-client-output-{}.mkv",
            std::process::id()
        ));
        fs::write(&input, b"input-bytes")?;
        let expected_output = output.display().to_string();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept connection");
            let socket = accept_async(stream).await.expect("accept websocket");
            let (mut writer, mut reader) = socket.split();
            expect_join(&mut reader).await;
            send_join_reply(&mut writer).await;
            expect_announce_for_mode(&mut reader, 1, WorkerMode::Encode).await;
            send_announce_reply(&mut writer).await;
            expect_pull_work_payload(
                &mut reader,
                3,
                PullWorkPayload {
                    input_missing: false,
                    job_type: Some(JobKind::Encode),
                },
            )
            .await;
            let assignment = JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::Encode,
                job_id: "e2e-encode-job".into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 11,
                chunk_size_bytes: 1,
                target_vmaf: 0.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: Some(expected_output.clone()),
                encode_args: vec![
                    "ab-av1".into(),
                    "encode".into(),
                    "--input".into(),
                    "/server/movie.mkv".into(),
                    "--output".into(),
                    "/server/movie.av1.mkv".into(),
                    "--crf".into(),
                    "30".into(),
                ],
                crf_search_args: Vec::new(),
            };
            writer
                .send(Message::Text(
                    (serde_json::to_string(&ServerFrame::reply(
                        3,
                        ReplyBody::ok(ServerReply::JobAssigned(assignment)),
                    ))
                    .expect("encode assignment json"))
                    .into(),
                ))
                .await
                .expect("send encode assignment");
            loop {
                let Some(Ok(Message::Text(text))) = reader.next().await else {
                    break;
                };
                let frame: Value = serde_json::from_str(&text).expect("worker event json");
                if frame[3] == "encode_completed" {
                    assert_eq!(frame[4]["output_path"], expected_output);
                    break;
                }
            }
            drop(writer);
            drop(reader);

            let (stream, _) = listener.accept().await.expect("accept reconnect");
            let socket = accept_async(stream)
                .await
                .expect("accept reconnect websocket");
            let (mut writer, mut reader) = socket.split();
            expect_join(&mut reader).await;
            send_join_reply(&mut writer).await;
            expect_announce_for_mode(&mut reader, 1, WorkerMode::Encode).await;
            send_announce_reply(&mut writer).await;
            loop {
                let Some(Ok(Message::Text(text))) = reader.next().await else {
                    panic!("worker disconnected before replaying encode completion");
                };
                let frame: Value = serde_json::from_str(&text).expect("worker replay event json");
                if frame[3] == "encode_completed" {
                    assert_eq!(frame[4]["output_path"], expected_output);
                    let request_ref = frame[1].as_str().expect("encode_completed replay ref");
                    writer
                        .send(Message::Text(
                            (json!(["1", request_ref, CRF_SEARCH_TOPIC, "phx_reply", {
                                "status": "ok",
                                "response": {}
                            }])
                            .to_string())
                            .into(),
                        ))
                        .await
                        .expect("send replayed encode_completed ack");
                    break;
                }
            }
        });
        crate::command::encode::test_hooks::set_fixture("stderr-ffmpeg-progress");
        let config = WorkerConfig {
            connect: format!("http://{address}"),
            token: "test-worker-token".into(),
            worker_id: "abav1-dev".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            protocol_version: 1,
            once: false,
            local_path: Some(input.clone()),
            worker_mode: WorkerMode::Encode,
            max_active_jobs: None,
            crf_searches_per_encode: None,
        };
        let local = tokio::task::LocalSet::new();
        let result = local
            .run_until(run_worker_until(
                &config,
                WorkerRuntime {
                    reconnect_base_delay: Duration::from_millis(10),
                    reconnect_max_delay: Duration::from_millis(10),
                    offline_job_timeout: Duration::from_secs(1),
                    max_pulls: Some(1),
                },
            ))
            .await;
        crate::command::encode::test_hooks::clear();
        result?;
        server.await.expect("encode coordinator");
        let _ = fs::remove_file(input);
        let _ = fs::remove_file(output);
        Ok(())
    }

    #[test]
    fn resumed_assignment_retains_its_saved_time_and_reports_it_on_the_wire() {
        let job = probe_phase_job("timed-restart");
        let mut assignment = job.assignment;
        assignment.active_milliseconds = 12_000;
        let restored = WorkerJob::new(assignment, job.input_dir, job.input_path);
        restored.set_clock_state(ControlState::Paused);
        let counter = restored.timing_payload();
        assert!(counter.active_milliseconds >= 12_000);
        let frame =
            serde_json::to_value(ClientFrame::new(1, ClientEvent::JobTiming(counter.clone())))
                .expect("serialize job timing");
        assert_eq!(frame[3], "job_timing");
        assert_eq!(frame[4]["active_milliseconds"], counter.active_milliseconds);
        assert_eq!(frame[4]["job_id"], "timed-restart");
        assert_eq!(restored.timing_payload(), counter);
    }

    #[test]
    fn job_control_updates_one_shared_clock_across_phases() {
        let job = probe_phase_job("timed-controls");
        let next_phase = job.clone();
        let (output, _events) = mpsc::unbounded_channel();
        let mut paused = false;
        let control = |action| ControlPayload {
            action,
            job_id: Some(job.assignment.job_id.clone()),
            video_id: Some(job.assignment.video_id),
            command_id: Some("timed-command".into()),
        };
        apply_job_control(
            &job,
            &control(ControlAction::Pause),
            &output,
            None,
            &mut paused,
        )
        .expect("pause clock");
        let frozen = job.timing_payload();
        assert_eq!(next_phase.timing_payload(), frozen);
        apply_job_control(
            &next_phase,
            &control(ControlAction::Pause),
            &output,
            None,
            &mut paused,
        )
        .expect("duplicate pause");
        assert_eq!(job.timing_payload(), frozen);
        apply_job_control(
            &next_phase,
            &control(ControlAction::Resume),
            &output,
            None,
            &mut paused,
        )
        .expect("resume clock");
        assert!(!paused);
        assert!(job.timing_payload().active_milliseconds >= frozen.active_milliseconds);
        apply_job_control(
            &job,
            &control(ControlAction::Stop),
            &output,
            None,
            &mut paused,
        )
        .expect("stop clock");
        let finished = job.timing_payload();
        next_phase.set_clock_state(ControlState::Running);
        assert_eq!(job.timing_payload(), finished);
    }

    #[test]
    fn worker_websocket_url_rewrites_http_scheme() {
        let url = worker_websocket_url("http://127.0.0.1:4000/", "secret").expect("url");

        assert_eq!(
            url,
            "ws://127.0.0.1:4000/workers/socket/websocket?token=secret&vsn=2.0.0"
        );
    }

    #[test]
    fn connect_error_hides_worker_token() {
        let token = "wk_secret_token_9f3a";
        let url = worker_websocket_url("https://coordinator.example:443", token).expect("url");
        let rendered = format!(
            "{:#}",
            websocket_connect_error(&url, WsError::ConnectionClosed)
        );

        assert!(
            rendered.contains("coordinator.example:443"),
            "connect errors should still identify the coordinator: {rendered}"
        );
        assert!(
            !rendered.contains(token),
            "connect errors must not include the worker token: {rendered}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_session_joins_announces_and_requests_work() -> Result<()> {
        let coordinator = FakeCoordinator::with_no_work_replies(1).await?;

        let session =
            run_worker_session(&coordinator.worker_config(WorkerTestConfig::continuous())).await?;

        assert_eq!(
            session,
            WorkerSession {
                assigned_worker_id: "worker-123".into(),
                negotiated_protocol_version: 1,
                work_status: "no_work".into(),
                assigned_job: None,
            }
        );

        coordinator.finish().await;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_session_exposes_assigned_job_payload() -> Result<()> {
        let coordinator = FakeCoordinator::with_job_assignment().await?;

        let session =
            run_worker_session(&coordinator.worker_config(WorkerTestConfig::continuous())).await?;

        let job = session.assigned_job.expect("assigned job");
        assert_eq!(session.assigned_worker_id, "worker-123");
        assert_eq!(session.negotiated_protocol_version, 1);
        assert_eq!(session.work_status, "job_assigned (job_id=job-123)");
        assert_eq!(job.job_id, "job-123");
        assert_eq!(job.video_id, 123);
        assert_eq!(job.source_name, "movie.mkv");
        assert_eq!(job.size_bytes, 1024);
        assert_eq!(job.chunk_size_bytes, 256);
        assert_eq!(job.target_vmaf, 96.5);

        coordinator.finish().await;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_stays_connected_and_pulls_work_again_after_no_work() -> Result<()> {
        let coordinator = FakeCoordinator::with_no_work_replies(2).await?;

        run_worker_until(
            &coordinator.worker_config(WorkerTestConfig::continuous()),
            WorkerRuntime {
                reconnect_base_delay: Duration::from_millis(1),
                reconnect_max_delay: Duration::from_millis(1),
                offline_job_timeout: Duration::from_secs(1),
                max_pulls: Some(2),
            },
        )
        .await?;

        coordinator.finish().await;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_reconnects_after_disconnect_and_continues_pulling_work() -> Result<()> {
        let coordinator = FakeCoordinator::with_no_work_replies(1).await?;
        let address = coordinator.address;

        let worker = async move {
            run_worker_until(
                &coordinator.worker_config(WorkerTestConfig::continuous()),
                WorkerRuntime {
                    reconnect_base_delay: Duration::from_millis(1),
                    reconnect_max_delay: Duration::from_millis(2),
                    offline_job_timeout: Duration::from_secs(1),
                    max_pulls: Some(2),
                },
            )
            .await
        };

        let replacement = async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            let listener = loop {
                match TcpListener::bind(address).await {
                    Ok(listener) => break listener,
                    Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Err(error) => panic!("bind replacement coordinator: {error}"),
                }
            };
            serve_no_work_session(listener, 1).await;
        };

        let (worker, _replacement) = tokio::join!(worker, replacement);
        worker?;
        Ok(())
    }

    #[test]
    fn multiplexed_pull_error_requests_reconnect() -> Result<()> {
        let mut jobs = HashMap::new();
        let mut pending = HashMap::from([("3".into(), (JobKind::CrfSearch, None))]);
        let mut no_work = HashMap::new();
        let mut pending_acks = HashMap::new();
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).unwrap());
        let (output, _outputs) = mpsc::unbounded_channel();
        let mut completed_pulls = 0;
        let frame = Message::Text(
            (serde_json::to_string(&ServerFrame::reply(
                3,
                ReplyBody::error(ErrorReplyPayload::new("unmatched topic")),
            ))?)
            .into(),
        );

        let connection_is_alive = handle_multiplex_frame(
            decode_worker_frame(Some(Ok(frame))).map(|frame| frame.expect("text worker frame")),
            &mut jobs,
            &mut pending,
            &mut no_work,
            &mut pending_acks,
            &mut scheduler,
            &output,
            &mut completed_pulls,
            None,
        )?;

        assert!(!connection_is_alive);
        assert_eq!(completed_pulls, 0);
        Ok(())
    }

    #[test]
    fn multiplexed_event_error_keeps_connection_alive() -> Result<()> {
        let mut jobs = HashMap::new();
        let mut pending = HashMap::new();
        let mut no_work = HashMap::new();
        let mut pending_acks = HashMap::from([(
            "4".into(),
            PendingEventAck::new("encode-1", "control_state"),
        )]);
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).unwrap());
        let (output, _outputs) = mpsc::unbounded_channel();
        let mut completed_pulls = 0;
        let frame = Message::Text(
            (serde_json::to_string(&ServerFrame::reply(
                4,
                ReplyBody::error(ErrorReplyPayload::new("stale worker control")),
            ))?)
            .into(),
        );

        let connection_is_alive = handle_multiplex_frame(
            decode_worker_frame(Some(Ok(frame))).map(|frame| frame.expect("text worker frame")),
            &mut jobs,
            &mut pending,
            &mut no_work,
            &mut pending_acks,
            &mut scheduler,
            &output,
            &mut completed_pulls,
            None,
        )?;

        assert!(connection_is_alive);
        assert!(pending_acks.is_empty());
        Ok(())
    }

    #[test]
    fn rejected_terminal_event_does_not_leave_finished_job_in_scheduler() -> Result<()> {
        let (command, _commands) = mpsc::unbounded_channel();
        let job_id = "crf-rejected";
        let job = probe_phase_job(job_id);
        let video_id = job.assignment.video_id;
        let mut jobs = HashMap::from([(
            job_id.into(),
            MultiplexJob {
                job,
                command,
                state: WorkerJobReportState {
                    crf_completed: Some(CrfSearchCompletedPayload {
                        job_id: job_id.into(),
                        video_id,
                        result: "ok".into(),
                        chosen_crf: 30.0,
                        results: Vec::new(),
                    }),
                    ..WorkerJobReportState::default()
                },
                finished: true,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut pending = HashMap::new();
        let mut no_work = HashMap::new();
        let mut pending_acks = HashMap::from([(
            "4".into(),
            PendingEventAck::new(job_id, "crf_search_completed"),
        )]);
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).unwrap());
        let (output, _outputs) = mpsc::unbounded_channel();
        let mut completed_pulls = 0;
        let frame = Message::Text(
            (serde_json::to_string(&ServerFrame::reply(
                4,
                ReplyBody::error(ErrorReplyPayload::new("stale worker attempt")),
            ))?)
            .into(),
        );

        let connection_is_alive = handle_multiplex_frame(
            decode_worker_frame(Some(Ok(frame))).map(|frame| frame.expect("text worker frame")),
            &mut jobs,
            &mut pending,
            &mut no_work,
            &mut pending_acks,
            &mut scheduler,
            &output,
            &mut completed_pulls,
            None,
        )?;

        assert!(connection_is_alive);
        assert!(pending_acks.is_empty());
        assert!(!jobs.contains_key(job_id));
        Ok(())
    }

    #[test]
    fn multiplexed_channel_error_requests_reconnect() -> Result<()> {
        let mut jobs = HashMap::new();
        let mut pending = HashMap::new();
        let mut no_work = HashMap::new();
        let mut pending_acks = HashMap::new();
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).unwrap());
        let (output, _outputs) = mpsc::unbounded_channel();
        let mut completed_pulls = 0;
        let frame = Message::Text(
            (json!([null, null, CRF_SEARCH_TOPIC, "phx_error", {}]).to_string()).into(),
        );

        let connection_is_alive = handle_multiplex_frame(
            decode_worker_frame(Some(Ok(frame))).map(|frame| frame.expect("text worker frame")),
            &mut jobs,
            &mut pending,
            &mut no_work,
            &mut pending_acks,
            &mut scheduler,
            &output,
            &mut completed_pulls,
            None,
        )?;

        assert!(!connection_is_alive);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_reports_supported_versions_on_protocol_mismatch() -> Result<()> {
        let (listener, address) = FakeCoordinator::bind("127.0.0.1:0").await?;

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept connection");
            let socket = accept_async(stream).await.expect("accept websocket");
            let (mut writer, mut reader) = socket.split();

            expect_join(&mut reader).await;
            send_join_reply(&mut writer).await;
            expect_announce(&mut reader, 99).await;
            send_announce_error_reply(
                &mut writer,
                2,
                json!({
                    "reason": "unsupported_protocol_version",
                    "supported_protocol_versions": [1]
                }),
            )
            .await;
        });

        let error = run_worker_session(
            &FakeCoordinator {
                address,
                server: tokio::spawn(async {}),
            }
            .worker_config(WorkerTestConfig::with_protocol_version(99)),
        )
        .await
        .expect_err("protocol mismatch should fail");

        assert!(
            error.to_string().contains("unsupported_protocol_version"),
            "unexpected error: {error}"
        );
        assert!(
            error.to_string().contains("[1]"),
            "unexpected error: {error}"
        );

        server.await.expect("server task");
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_ignores_cancel_push_while_waiting_for_pull_work_reply() -> Result<()> {
        let (listener, address) = FakeCoordinator::bind("127.0.0.1:0").await?;

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept connection");
            let socket = accept_async(stream).await.expect("accept websocket");
            let (mut writer, mut reader) = socket.split();

            expect_join(&mut reader).await;
            send_join_reply(&mut writer).await;
            expect_announce(&mut reader, 1).await;
            send_announce_reply(&mut writer).await;
            expect_pull_work(&mut reader, 3).await;
            send_cancel_push(&mut writer, "job-123", "shutdown").await;
            send_no_work_reply(&mut writer, 3).await;
        });

        let session = run_worker_session(
            &FakeCoordinator {
                address,
                server: tokio::spawn(async {}),
            }
            .worker_config(WorkerTestConfig::continuous()),
        )
        .await?;

        assert_eq!(session.work_status, "no_work");

        server.await.expect("server task");
        Ok(())
    }

    #[test]
    fn worker_decodes_pause_control_push() -> Result<()> {
        let text = serde_json::to_string(&ServerPushFrame::new(
            "control",
            crate::command::worker_protocol::ControlPayload {
                action: crate::command::worker_protocol::ControlAction::Pause,
                video_id: Some(123),
                job_id: None,
                command_id: None,
            },
        ))?;

        assert!(matches!(
            decode_worker_push(&text)?,
            Some(WorkerPush::Control(
                crate::command::worker_protocol::ControlPayload {
                    action: crate::command::worker_protocol::ControlAction::Pause,
                    video_id: Some(123),
                    job_id: None,
                    command_id: None,
                }
            ))
        ));
        Ok(())
    }

    #[test]
    fn worker_decodes_transfer_failure_push() -> Result<()> {
        let payload = TransferFailurePayload {
            job_id: "crf-123".into(),
            stage: TransferStage::ReceiveChunk,
            retriable: true,
            reason: "source unavailable".into(),
        };
        let text = serde_json::to_string(&ServerPushFrame::new("transfer_failed", payload))?;

        assert!(matches!(
            decode_worker_push(&text)?,
            Some(WorkerPush::TransferFailed(TransferFailurePayload {
                job_id,
                retriable: true,
                ..
            })) if job_id == "crf-123"
        ));
        Ok(())
    }

    #[test]
    fn unscoped_control_targets_every_active_job() {
        let control = crate::command::worker_protocol::ControlPayload {
            action: crate::command::worker_protocol::ControlAction::Resume,
            video_id: None,
            job_id: None,
            command_id: None,
        };

        assert!(control_targets_job(&control, "crf-1", 1, false));
        assert!(control_targets_job(&control, "encode-2", 2, false));
        assert!(!control_targets_job(&control, "finished-3", 3, true));
    }

    #[test]
    fn worker_formats_assigned_job_status_with_job_id() {
        let status = work_status_label(&ServerReply::JobAssigned(JobAssignedPayload {
            active_milliseconds: 0,
            status: WorkStatus::JobAssigned,
            job_type: JobKind::CrfSearch,
            job_id: "job-123".into(),
            video_id: 123,
            source_name: "movie.mkv".into(),
            size_bytes: 1024,
            chunk_size_bytes: 256,
            target_vmaf: 96.5,
            transfer: None,
            output_transfer: None,
            output_shared_path: None,
            encode_args: Vec::new(),
            crf_search_args: vec![
                "crf-search".into(),
                "--input".into(),
                "/server/movie.mkv".into(),
                "--min-vmaf".into(),
                "96.5".into(),
            ],
        }));

        assert_eq!(status, "job_assigned (job_id=job-123)");
    }

    #[test]
    fn worker_job_input_dir_uses_system_temp_dir() {
        assert_eq!(
            worker_job_input_dir("job-123"),
            std::env::temp_dir().join("ab-av1-worker-job-123")
        );
    }

    #[test]
    fn worker_job_lowering_uses_an_isolated_temp_dir_and_target_vmaf() {
        let job_dir =
            std::env::temp_dir().join(format!("ab-av1-worker-job-{}", std::process::id()));
        let input_path = job_dir.join("movie.mkv");
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id: "job-123".into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 1024,
                chunk_size_bytes: 256,
                target_vmaf: 96.5,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: vec![
                    "crf-search".into(),
                    "--input".into(),
                    "/server/movie.mkv".into(),
                    "--min-vmaf".into(),
                    "96.5".into(),
                ],
            },
            job_dir.clone(),
            input_path,
        );

        let config = job.crf_search_config().expect("job config");

        assert_eq!(config.args.input, job_dir.join("movie.mkv"));
        assert_eq!(config.sample.temp_dir.as_deref(), Some(job_dir.as_path()));
        assert_eq!(config.min_vmaf.expect("target vmaf").get(), 96.5);
        assert!(config.cache);
    }

    #[test]
    fn build_worker_job_uses_local_path_only_when_requested() {
        let assignment = JobAssignedPayload {
            active_milliseconds: 0,
            status: WorkStatus::JobAssigned,
            job_type: JobKind::CrfSearch,
            job_id: "job-123".into(),
            video_id: 123,
            source_name: "movie.mkv".into(),
            size_bytes: 1024,
            chunk_size_bytes: 256,
            target_vmaf: 96.5,
            transfer: None,
            output_transfer: None,
            output_shared_path: None,
            encode_args: Vec::new(),
            crf_search_args: vec![
                "crf-search".into(),
                "--input".into(),
                "/server/movie.mkv".into(),
                "--min-vmaf".into(),
                "96.5".into(),
            ],
        };
        let local_path = std::env::temp_dir()
            .join(format!("ab-av1-worker-local-{}", std::process::id()))
            .join("movie.mkv");

        let job = build_worker_job(assignment, Some(local_path.as_path())).expect("worker job");

        assert_eq!(job.input_path(), local_path.as_path());
    }

    #[test]
    fn build_worker_job_uses_offered_local_file_when_size_matches() -> Result<()> {
        let worker_dir = worker_job_input_dir("offered-local");
        let _ = fs::remove_dir_all(&worker_dir);
        let root = std::env::temp_dir().join(format!(
            "ab-av1-worker-offered-local-{}",
            std::process::id()
        ));
        let local_path = root.join("movie.mkv");
        fs::create_dir_all(&root)?;
        fs::write(&local_path, b"data")?;
        let assignment = serde_json::from_value(json!({
            "status": "job_assigned",
            "job_id": "offered-local",
            "video_id": 123,
            "source_name": "movie.mkv",
            "local_path": local_path,
            "size_bytes": 4,
            "target_vmaf": 96.5,
            "crf_search_args": ["crf-search", "--input", local_path]
        }))?;

        let job = build_worker_job(assignment, None)?;

        assert_eq!(job.input_path(), local_path.as_path());
        assert_eq!(job.input_dir, worker_dir);
        assert!(worker_dir.exists());
        fs::remove_dir_all(&worker_dir)?;
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn build_worker_job_uses_source_basename_for_worker_file_lookup() -> Result<()> {
        let job_dir = worker_job_input_dir("job-path-source");
        fs::create_dir_all(&job_dir)?;
        let input_path = job_dir.join("movie.mkv");
        fs::write(&input_path, [0_u8; 4])?;

        let job = build_worker_job(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobInProgress,
                job_type: JobKind::CrfSearch,
                job_id: "job-path-source".into(),
                video_id: 123,
                source_name: "/server/library/movie.mkv".into(),
                size_bytes: 4,
                chunk_size_bytes: 0,
                target_vmaf: 96.5,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: vec![
                    "crf-search".into(),
                    "--input".into(),
                    "/server/library/movie.mkv".into(),
                    "--min-vmaf".into(),
                    "96.5".into(),
                ],
            },
            None,
        )?;

        assert_eq!(job.input_path(), input_path.as_path());
        Ok(())
    }

    #[test]
    fn pending_job_finalizes_chunk_to_worker_input_and_reports_progress() -> Result<()> {
        let job_id = format!("worker-flow-chunk-{}", std::process::id());
        let input_dir = worker_job_input_dir(&job_id);
        let input_path = input_dir.join("movie.mkv");
        let _ = fs::remove_dir_all(&input_dir);
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id: job_id.clone(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 4,
                chunk_size_bytes: 4,
                target_vmaf: 95.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: vec![
                    "crf-search".into(),
                    "--input".into(),
                    "/server/movie.mkv".into(),
                    "--min-vmaf".into(),
                    "95".into(),
                ],
            },
            input_dir.clone(),
            input_path.clone(),
        );
        let mut pending = PendingJob::waiting(job);
        pending.apply_raw_chunk(TransferChunk {
            transfer_id: job_id,
            video_id: 123,
            chunk_index: 0,
            total_chunks: 1,
            bytes_sent: 4,
            total_bytes: 4,
            crc32: crc32fast::hash(b"data") as u64,
            bytes: b"data".to_vec(),
        })?;

        let progress = pending.transfer_progress_payload(0, 1);
        assert_eq!(progress.received_bytes, 4);
        assert_eq!(progress.expected_bytes, Some(4));
        assert_eq!(progress.percent, 100.0);
        assert_eq!(progress.chunk_index, 0);
        assert_eq!(progress.total_chunks, 1);

        pending.finish()?;
        assert_eq!(fs::read(&input_path)?, b"data");
        fs::remove_dir_all(input_dir)?;
        Ok(())
    }

    #[test]
    fn transfer_progress_zero_rate_has_no_eta() {
        let payload = http_transfer_progress_payload(
            "job-zero-rate",
            1,
            "input.mkv",
            1024,
            0,
            Instant::now(),
        );

        assert_eq!(payload.eta, None);
    }

    #[test]
    fn transfer_progress_reports_eta_when_rate_is_nonzero() {
        let payload =
            http_transfer_progress_payload("job-rate", 1, "input.mkv", 2048, 1024, Instant::now());

        assert_eq!(payload.bytes_per_second, 1024);
        assert_eq!(payload.eta, Some(1));
    }

    #[test]
    fn controlled_transfer_reader_pauses_resumes_and_stops() -> Result<()> {
        let gate = Arc::new(TransferGate::running());
        gate.set(ControlState::Paused);
        let read_gate = Arc::clone(&gate);
        let (sent, received) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            let mut reader = ControlledReader {
                inner: io::Cursor::new(b"data"),
                gate: read_gate,
            };
            let mut buffer = Vec::new();
            sent.send(reader.read_to_end(&mut buffer).map(|_| buffer))
                .expect("send read result");
        });

        assert!(received.recv_timeout(Duration::from_millis(10)).is_err());
        gate.set(ControlState::Running);
        assert_eq!(received.recv_timeout(Duration::from_secs(1))??, b"data");
        reader.join().expect("controlled reader thread");

        gate.set(ControlState::Stopped);
        let mut stopped = ControlledReader {
            inner: io::Cursor::new(b"more"),
            gate,
        };
        assert_eq!(
            stopped.read(&mut [0; 4]).expect_err("stopped read").kind(),
            io::ErrorKind::ConnectionAborted
        );
        Ok(())
    }

    #[test]
    fn worker_input_cleanup_removes_owned_directory_only() -> Result<()> {
        let root = worker_job_input_dir("cleanup-job");
        let _ = fs::remove_dir_all(&root);
        let input_path = root.join("movie.mkv");
        fs::create_dir_all(&root)?;
        fs::write(&input_path, b"data")?;
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id: "cleanup-job".into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 4,
                chunk_size_bytes: 4,
                target_vmaf: 95.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: vec![
                    "crf-search".into(),
                    "--input".into(),
                    "/server/movie.mkv".into(),
                    "--min-vmaf".into(),
                    "95".into(),
                ],
            },
            root.clone(),
            input_path.clone(),
        );
        remove_worker_input(&job)?;
        assert!(!root.exists());
        Ok(())
    }

    #[test]
    fn multiplex_worker_input_cleanup_removes_stopped_and_failed_jobs() -> Result<()> {
        let job_id = format!("cleanup-outcome-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let input_path = root.join("movie.mkv");
        fs::create_dir_all(&root)?;
        fs::write(&input_path, b"data")?;
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id,
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 4,
                chunk_size_bytes: 4,
                target_vmaf: 95.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: vec!["crf-search".into(), "--input".into(), "movie.mkv".into()],
            },
            root.clone(),
            input_path,
        );

        cleanup_multiplex_worker_input(&job, &Ok(WorkerJobOutcome::Stopped))?;
        assert!(!root.exists());

        fs::create_dir_all(&root)?;
        fs::write(job.input_path(), b"data")?;
        cleanup_multiplex_worker_input(&job, &Err(anyhow!("encode failed")))?;
        assert!(!root.exists());
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn expired_offline_lease_cancels_jobs_and_removes_owned_files() -> Result<()> {
        tokio::task::LocalSet::new()
            .run_until(async {
                let job_id = format!("offline-expired-{}", std::process::id());
                let root = worker_job_input_dir(&job_id);
                let _ = fs::remove_dir_all(&root);
                fs::create_dir_all(&root)?;
                let input_path = root.join("movie.mkv");
                let job = WorkerJob::new(
                    JobAssignedPayload {
                        active_milliseconds: 0,
                        status: WorkStatus::JobAssigned,
                        job_type: JobKind::CrfSearch,
                        job_id: job_id.clone(),
                        video_id: 123,
                        source_name: "movie.mkv".into(),
                        size_bytes: 4,
                        chunk_size_bytes: 4,
                        target_vmaf: 95.0,
                        transfer: None,
                        output_transfer: None,
                        output_shared_path: None,
                        encode_args: Vec::new(),
                        crf_search_args: vec![
                            "crf-search".into(),
                            "--input".into(),
                            "movie.mkv".into(),
                        ],
                    },
                    root.clone(),
                    input_path,
                );
                let (output, mut outputs) = mpsc::unbounded_channel();
                let (command, commands) = mpsc::unbounded_channel();
                tokio::task::spawn_local(run_multiplex_job(job.clone(), commands, output.clone()));
                let mut jobs = HashMap::from([(
                    job_id,
                    MultiplexJob {
                        job,
                        command,
                        state: WorkerJobReportState::default(),
                        finished: false,
                        cancelling: false,
                        replacement: None,
                    },
                )]);
                let mut pending = HashMap::new();

                let mut scheduler =
                    WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
                expire_offline_jobs(
                    &mut jobs,
                    &mut pending,
                    &mut outputs,
                    &mut scheduler,
                    &output,
                    None,
                )
                .await?;

                assert!(jobs.is_empty());
                assert!(!root.exists());
                Ok(())
            })
            .await
    }

    #[test]
    fn completed_local_encode_cleanup_preserves_output() -> Result<()> {
        let job_id = format!("cleanup-local-output-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let input_path = root.join("movie.mkv");
        let output_path = root.join("movie.av1.mkv");
        fs::create_dir_all(&root)?;
        fs::write(&input_path, b"input")?;
        fs::write(&output_path, b"output")?;
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::Encode,
                job_id,
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 5,
                chunk_size_bytes: 5,
                target_vmaf: 0.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: vec![
                    "encode".into(),
                    "--input".into(),
                    "movie.mkv".into(),
                    "--output".into(),
                    "movie.av1.mkv".into(),
                ],
                crf_search_args: Vec::new(),
            },
            root.clone(),
            input_path.clone(),
        );

        cleanup_multiplex_worker_input(&job, &Ok(WorkerJobOutcome::Completed))?;

        assert!(!input_path.exists());
        assert!(output_path.exists());
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn completed_local_encode_without_output_flag_preserves_default_file() -> Result<()> {
        let job_id = format!("cleanup-default-output-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let input_path = root.join("movie.mkv");
        let output_path = root.join("movie.av1.mkv");
        let scratch = root.join("scratch.txt");
        fs::create_dir_all(&root)?;
        fs::write(&input_path, b"input")?;
        fs::write(&output_path, b"output")?;
        fs::write(&scratch, b"scratch")?;
        let job = local_encode_job(
            &job_id,
            root.clone(),
            input_path.clone(),
            vec!["encode".into(), "--input".into(), "movie.mkv".into()],
            None,
        );

        cleanup_multiplex_worker_input(&job, &Ok(WorkerJobOutcome::Completed))?;

        assert!(!input_path.exists());
        assert!(!scratch.exists());
        assert_eq!(fs::read(&output_path)?, b"output");
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn encoder_flag_selects_default_output_kept_after_cleanup() -> Result<()> {
        let job_id = format!("cleanup-encoder-output-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let input_path = root.join("movie.mkv");
        let output_path = root.join("movie.x265.mkv");
        fs::create_dir_all(&root)?;
        fs::write(&input_path, b"input")?;
        fs::write(&output_path, b"output")?;
        let job = local_encode_job(
            &job_id,
            root.clone(),
            input_path.clone(),
            vec![
                "encode".into(),
                "--input".into(),
                "movie.mkv".into(),
                "--encoder".into(),
                "libx265".into(),
            ],
            None,
        );

        cleanup_multiplex_worker_input(&job, &Ok(WorkerJobOutcome::Completed))?;

        assert!(!input_path.exists());
        assert_eq!(fs::read(&output_path)?, b"output");
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn repeated_encoder_flag_keeps_the_last_default_output() -> Result<()> {
        let job_id = format!("cleanup-last-encoder-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let input_path = root.join("movie.mkv");
        let first_output = root.join("movie.x265.mkv");
        let last_output = root.join("movie.av1.mkv");
        fs::create_dir_all(&root)?;
        fs::write(&input_path, b"input")?;
        fs::write(&first_output, b"first")?;
        fs::write(&last_output, b"last")?;
        let job = local_encode_job(
            &job_id,
            root.clone(),
            input_path.clone(),
            vec![
                "encode".into(),
                "--input".into(),
                "movie.mkv".into(),
                "--encoder".into(),
                "libx265".into(),
                "--encoder".into(),
                "libsvtav1".into(),
            ],
            None,
        );

        cleanup_multiplex_worker_input(&job, &Ok(WorkerJobOutcome::Completed))?;

        assert!(!input_path.exists());
        assert!(!first_output.exists());
        assert_eq!(fs::read(&last_output)?, b"last");
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn delivery_failure_without_output_flag_preserves_default_file() -> Result<()> {
        let job_id = format!("cleanup-default-delivery-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let input_path = root.join("movie.mkv");
        let output_path = root.join("movie.av1.mkv");
        fs::create_dir_all(&root)?;
        fs::write(&input_path, b"input")?;
        fs::write(&output_path, b"completed")?;
        let job = local_encode_job(
            &job_id,
            root.clone(),
            input_path.clone(),
            vec!["encode".into(), "--input".into(), "movie.mkv".into()],
            Some(TransferSpec {
                url: "http://127.0.0.1/upload".into(),
                auth: TransferAuth {
                    scheme: "Bearer".into(),
                    header: "Authorization".into(),
                    value: "token".into(),
                },
            }),
        );

        cleanup_multiplex_worker_input(
            &job,
            &Err(anyhow!(OutputDeliveryFailure).context("exhausted HTTP upload retries")),
        )?;

        assert!(!input_path.exists());
        assert_eq!(fs::read(&output_path)?, b"completed");
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn failed_encode_output_is_preserved_only_after_delivery_failure() -> Result<()> {
        let job_id = format!("cleanup-delivery-output-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let input_path = root.join("movie.mkv");
        let output_path = root.join("movie.av1.mkv");
        let make_job = || {
            WorkerJob::new(
                JobAssignedPayload {
                    active_milliseconds: 0,
                    status: WorkStatus::JobAssigned,
                    job_type: JobKind::Encode,
                    job_id: job_id.clone(),
                    video_id: 123,
                    source_name: "movie.mkv".into(),
                    size_bytes: 5,
                    chunk_size_bytes: 5,
                    target_vmaf: 0.0,
                    transfer: None,
                    output_transfer: Some(TransferSpec {
                        url: "http://127.0.0.1/upload".into(),
                        auth: TransferAuth {
                            scheme: "Bearer".into(),
                            header: "Authorization".into(),
                            value: "token".into(),
                        },
                    }),
                    output_shared_path: None,
                    encode_args: vec![
                        "encode".into(),
                        "--input".into(),
                        "movie.mkv".into(),
                        "--output".into(),
                        "movie.av1.mkv".into(),
                    ],
                    crf_search_args: Vec::new(),
                },
                root.clone(),
                input_path.clone(),
            )
        };
        fs::create_dir_all(&root)?;
        fs::write(&input_path, b"input")?;
        fs::write(&output_path, b"partial")?;
        cleanup_multiplex_worker_input(&make_job(), &Err(anyhow!("encoder failed")))?;
        assert!(!root.exists(), "partial encoder output should be removed");

        fs::create_dir_all(&root)?;
        fs::write(&input_path, b"input")?;
        fs::write(&output_path, b"completed")?;
        cleanup_multiplex_worker_input(
            &make_job(),
            &Err(anyhow!(OutputDeliveryFailure).context("exhausted HTTP upload retries")),
        )?;
        assert!(
            output_path.exists(),
            "completed output should survive delivery failure"
        );
        assert!(!input_path.exists());
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn completed_offered_local_encode_cleanup_preserves_source() -> Result<()> {
        let job_id = format!("cleanup-offered-local-output-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root)?;
        let source_root =
            std::env::temp_dir().join(format!("ab-av1-worker-source-{}", std::process::id()));
        let source_path = source_root.join("movie.mkv");
        let output_path = root.join("movie.av1.mkv");
        fs::create_dir_all(&source_root)?;
        fs::write(&source_path, b"input")?;
        fs::write(&output_path, b"output")?;
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::Encode,
                job_id,
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 5,
                chunk_size_bytes: 5,
                target_vmaf: 0.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: vec![
                    "encode".into(),
                    "--input".into(),
                    source_path.display().to_string(),
                    "--output".into(),
                    root.join("movie.av1.mkv").display().to_string(),
                ],
                crf_search_args: Vec::new(),
            },
            root.clone(),
            source_path.clone(),
        );

        cleanup_multiplex_worker_input(&job, &Ok(WorkerJobOutcome::Completed))?;

        assert!(source_path.exists());
        assert!(output_path.exists());
        fs::remove_dir_all(source_root)?;
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn worker_job_phase_selects_input_delivery_and_resume_behavior() -> Result<()> {
        let root = std::env::temp_dir().join(format!("ab-av1-worker-phase-{}", std::process::id()));
        let input_path = root.join("movie.mkv");
        let make_job = |status, transfer| {
            WorkerJob::new(
                JobAssignedPayload {
                    active_milliseconds: 0,
                    status,
                    job_type: JobKind::CrfSearch,
                    job_id: "phase-job".into(),
                    video_id: 123,
                    source_name: "movie.mkv".into(),
                    size_bytes: 4,
                    chunk_size_bytes: 4,
                    target_vmaf: 95.0,
                    transfer,
                    output_transfer: None,
                    output_shared_path: None,
                    encode_args: Vec::new(),
                    crf_search_args: vec![],
                },
                root.clone(),
                input_path.clone(),
            )
        };

        let _ = fs::remove_dir_all(&root);
        assert_eq!(
            worker_job_phase(&make_job(WorkStatus::JobAssigned, None), None)?,
            WorkerJobPhase::AwaitingInput(InputDelivery::Websocket)
        );
        assert_eq!(
            worker_job_phase(
                &make_job(
                    WorkStatus::JobAssigned,
                    Some(TransferSpec {
                        url: "http://server/input".into(),
                        auth: TransferAuth {
                            scheme: "Bearer".into(),
                            header: "authorization".into(),
                            value: "token".into(),
                        },
                    })
                ),
                None
            )?,
            WorkerJobPhase::AwaitingInput(InputDelivery::Http)
        );
        assert_eq!(
            worker_job_phase(&make_job(WorkStatus::JobInProgress, None), None)?,
            WorkerJobPhase::AwaitingInput(InputDelivery::Resend)
        );

        fs::create_dir_all(&root)?;
        fs::write(&input_path, b"data")?;
        assert_eq!(
            worker_job_phase(&make_job(WorkStatus::JobAssigned, None), None)?,
            WorkerJobPhase::InputReady
        );
        assert_eq!(
            worker_job_phase(&make_job(WorkStatus::JobInProgress, None), None)?,
            WorkerJobPhase::CrfSearching
        );

        fs::remove_file(&input_path)?;
        assert!(
            worker_job_phase(&make_job(WorkStatus::JobAssigned, None), Some(&input_path)).is_err()
        );
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn in_progress_job_without_input_requests_resend_before_probe() -> Result<()> {
        let job_id = format!("resend-input-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobInProgress,
                job_type: JobKind::CrfSearch,
                job_id: job_id.clone(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 4,
                chunk_size_bytes: 4,
                target_vmaf: 95.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: Vec::new(),
            },
            root.clone(),
            root.join("movie.mkv"),
        );
        let (_commands, mut command_receiver) = mpsc::unbounded_channel();
        let (output, mut outputs) = mpsc::unbounded_channel();
        let event = {
            let run = run_multiplex_job_inner(&job, &mut command_receiver, &output);
            tokio::pin!(run);

            tokio::select! {
                event = outputs.recv() => event,
                result = &mut run => panic!("job advanced before requesting input resend: {result:?}"),
            }
        };
        assert!(matches!(
            event,
            Some(MultiplexOutput::RequestInputResend { job_id: actual }) if actual == job_id
        ));

        let _ = fs::remove_dir_all(root);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stalled_reconnect_handshake_is_bounded_by_offline_lease() -> Result<()> {
        let (listener, address) = FakeCoordinator::bind("127.0.0.1:0").await?;
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept connection");
            let _socket = accept_async(stream).await.expect("accept websocket");
            tokio::time::sleep(Duration::from_millis(100)).await;
        });
        let config = FakeCoordinator {
            address,
            server: tokio::spawn(async {}),
        }
        .worker_config(WorkerTestConfig::continuous());
        let timeout = reconnect_handshake_timeout(Duration::from_millis(10));

        assert!(
            tokio::time::timeout(timeout, ConnectedWorker::connect(&config))
                .await
                .is_err(),
            "a join handshake must not outlive the offline job lease"
        );

        server.await.expect("stalled handshake server");
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stop_during_input_transfer_acks_and_does_not_start_job() -> Result<()> {
        let root = worker_job_input_dir("stop-during-input");
        let _ = fs::remove_dir_all(&root);
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id: "stop-during-input".into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 4,
                chunk_size_bytes: 4,
                target_vmaf: 95.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: Vec::new(),
            },
            root.clone(),
            root.join("movie.mkv"),
        );
        let (command, mut commands) = mpsc::unbounded_channel();
        let (output, mut outputs) = mpsc::unbounded_channel();
        command.send(JobCommand::Control(ControlPayload {
            action: ControlAction::Stop,
            video_id: Some(123),
            job_id: Some("stop-during-input".into()),
            command_id: Some("stop-command".into()),
        }))?;

        assert_eq!(
            receive_multiplex_input(&job, &mut commands, &output).await?,
            Some(WorkerJobOutcome::Stopped)
        );
        assert!(matches!(
            outputs.recv().await,
            Some(MultiplexOutput::Event {
                event: ClientEvent::ControlState(ControlStatePayload {
                    state: ControlState::Stopped,
                    command_id: Some(command_id),
                    ..
                }),
                ..
            }) if command_id == "stop-command"
        ));
        assert!(!job.input_path().exists());
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pause_during_input_transfer_defers_chunks_until_resume() -> Result<()> {
        let job_id = format!("pause-during-input-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id: job_id.clone(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 4,
                chunk_size_bytes: 4,
                target_vmaf: 95.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: Vec::new(),
            },
            root.clone(),
            root.join("movie.mkv"),
        );
        let (command, mut commands) = mpsc::unbounded_channel();
        let (output, mut outputs) = mpsc::unbounded_channel();
        command.send(JobCommand::Control(ControlPayload {
            action: ControlAction::Pause,
            video_id: Some(123),
            job_id: Some(job_id.clone()),
            command_id: Some("pause-command".into()),
        }))?;
        command.send(JobCommand::TransferChunk(TransferChunk {
            transfer_id: job_id.clone(),
            video_id: 123,
            chunk_index: 0,
            total_chunks: 1,
            bytes_sent: 4,
            total_bytes: 4,
            crc32: crc32fast::hash(b"data") as u64,
            bytes: b"data".to_vec(),
        }))?;

        let mut receive = std::pin::pin!(receive_multiplex_input(&job, &mut commands, &output));
        assert!(matches!(
            tokio::select! {
                item = outputs.recv() => item,
                result = &mut receive => panic!("input transfer ended while paused: {result:?}"),
            },
            Some(MultiplexOutput::Event {
                event: ClientEvent::ControlState(ControlStatePayload {
                    state: ControlState::Paused,
                    ..
                }),
                ..
            })
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut receive)
                .await
                .is_err()
        );
        assert!(!job.input_path().exists());

        command.send(JobCommand::Control(ControlPayload {
            action: ControlAction::Resume,
            video_id: Some(123),
            job_id: Some(job_id),
            command_id: Some("resume-command".into()),
        }))?;
        assert_eq!(receive.await?, None);
        assert_eq!(fs::read(job.input_path())?, b"data");
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn restarted_chunk_stream_replaces_partial_input() -> Result<()> {
        let job_id = format!("restart-chunks-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let job = websocket_input_job(&job_id, root.clone(), 8);
        let (command, mut commands) = mpsc::unbounded_channel();
        let (output, _outputs) = mpsc::unbounded_channel();
        command.send(input_chunk(&job_id, 0, 2, 4, 8, b"old!"))?;
        command.send(input_restart(&job))?;
        command.send(input_chunk(&job_id, 0, 2, 4, 8, b"new!"))?;
        command.send(input_chunk(&job_id, 1, 2, 8, 8, b"data"))?;

        assert_eq!(
            receive_multiplex_input(&job, &mut commands, &output).await?,
            None
        );
        assert_eq!(fs::read(job.input_path())?, b"new!data");
        assert!(!root.join(".ab-av1-worker.part").exists());
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn websocket_resend_assignment_accepts_stream_from_the_start() -> Result<()> {
        let job_id = format!("resend-chunks-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let job = websocket_input_job(&job_id, root.clone(), 8);
        let (command, mut commands) = mpsc::unbounded_channel();
        let (output, _outputs) = mpsc::unbounded_channel();
        let mut jobs = HashMap::from([(
            job_id.clone(),
            MultiplexJob {
                job: job.clone(),
                command: command.clone(),
                state: WorkerJobReportState::default(),
                finished: false,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut pending =
            HashMap::from([("11".into(), (JobKind::CrfSearch, Some(job_id.clone())))]);
        command.send(input_chunk(&job_id, 0, 2, 4, 8, b"old!"))?;
        let text = pull_assignment_reply(11, job.assignment.clone());
        let mut no_work = HashMap::new();
        let mut pending_acks = HashMap::new();
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
        let mut completed_pulls = 0;
        handle_multiplex_frame(
            Ok(WorkerFrame::Text(text)),
            &mut jobs,
            &mut pending,
            &mut no_work,
            &mut pending_acks,
            &mut scheduler,
            &output,
            &mut completed_pulls,
            None,
        )?;
        command.send(input_chunk(&job_id, 0, 2, 4, 8, b"new!"))?;
        command.send(input_chunk(&job_id, 1, 2, 8, 8, b"data"))?;

        let received = tokio::time::timeout(
            Duration::from_secs(2),
            receive_multiplex_input(&job, &mut commands, &output),
        )
        .await
        .expect("restarted websocket input should finish")?;
        assert_eq!(received, None);
        assert_eq!(fs::read(job.input_path())?, b"new!data");
        assert!(!root.join(".ab-av1-worker.part").exists());
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn http_resend_assignment_replaces_partial_with_download() -> Result<()> {
        let body = b"httpbody";
        let url = serve_http_body(body);
        let job_id = format!("resend-http-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let job = websocket_input_job(&job_id, root.clone(), body.len() as u64);
        let (command, mut commands) = mpsc::unbounded_channel();
        let (output, _outputs) = mpsc::unbounded_channel();
        let mut jobs = HashMap::from([(
            job_id.clone(),
            MultiplexJob {
                job: job.clone(),
                command: command.clone(),
                state: WorkerJobReportState::default(),
                finished: false,
                cancelling: false,
                replacement: None,
            },
        )]);
        let mut pending =
            HashMap::from([("12".into(), (JobKind::CrfSearch, Some(job_id.clone())))]);
        let mut assignment = job.assignment.clone();
        assignment.transfer = Some(TransferSpec {
            url,
            auth: TransferAuth {
                scheme: "Bearer".into(),
                header: "Authorization".into(),
                value: "download-token".into(),
            },
        });
        command.send(input_chunk(&job_id, 0, 2, 4, body.len() as u64, b"old!"))?;
        let text = pull_assignment_reply(12, assignment);
        let mut no_work = HashMap::new();
        let mut pending_acks = HashMap::new();
        let mut scheduler = WorkScheduler::new(std::num::NonZeroUsize::new(1).expect("nonzero"));
        let mut completed_pulls = 0;
        handle_multiplex_frame(
            Ok(WorkerFrame::Text(text)),
            &mut jobs,
            &mut pending,
            &mut no_work,
            &mut pending_acks,
            &mut scheduler,
            &output,
            &mut completed_pulls,
            None,
        )?;

        let received = tokio::time::timeout(
            Duration::from_secs(2),
            receive_multiplex_input(&job, &mut commands, &output),
        )
        .await
        .expect("HTTP input resend should replace the partial websocket stream")?;
        assert_eq!(received, None);
        assert_eq!(fs::read(job.input_path())?, body);
        assert!(!root.join(".ab-av1-worker.part").exists());
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn http_download_restarts_when_a_replacement_arrives() -> Result<()> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let slow = std::thread::spawn(move || {
            let Ok((mut socket, _)) = listener.accept() else {
                return;
            };
            let mut buf = [0_u8; 2048];
            let _ = socket.read(&mut buf);
            let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n");
            std::thread::sleep(Duration::from_millis(200));
            let _ = socket.write_all(b"old!");
        });
        let body: &[u8] = b"new-body";
        let url = serve_http_body(body);
        let job_id = format!("replace-during-http-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let job = WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id,
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 4,
                chunk_size_bytes: 4,
                target_vmaf: 95.0,
                transfer: Some(TransferSpec {
                    url: format!("http://{address}/slow"),
                    auth: TransferAuth {
                        scheme: "Bearer".into(),
                        header: "Authorization".into(),
                        value: "old-token".into(),
                    },
                }),
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: Vec::new(),
            },
            root.clone(),
            root.join("movie.mkv"),
        );
        let (command, mut commands) = mpsc::unbounded_channel();
        let (output, _) = mpsc::unbounded_channel();
        command.send(JobCommand::ReplaceHttpInput {
            transfer: TransferSpec {
                url,
                auth: TransferAuth {
                    scheme: "Bearer".into(),
                    header: "Authorization".into(),
                    value: "new-token".into(),
                },
            },
            size_bytes: body.len() as u64,
        })?;

        let received = tokio::time::timeout(
            Duration::from_secs(2),
            download_multiplex_input(
                &job,
                job.assignment.transfer.as_ref().expect("http transfer"),
                job.assignment.size_bytes,
                &mut commands,
                &output,
                false,
            ),
        )
        .await
        .expect("an HTTP replacement must replace the download already running")?;
        assert_eq!(received, None);
        assert_eq!(fs::read(job.input_path())?, body);
        let _ = std::net::TcpStream::connect_timeout(&address, Duration::from_millis(50));
        let _ = slow.join();
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn websocket_replacement_during_http_download_starts_from_zero() -> Result<()> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let slow = std::thread::spawn(move || {
            let Ok((mut socket, _)) = listener.accept() else {
                return;
            };
            let mut buf = [0_u8; 2048];
            let _ = socket.read(&mut buf);
            let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n");
            std::thread::sleep(Duration::from_millis(200));
            let _ = socket.write_all(b"old!");
        });
        let job_id = format!("chunks-during-http-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let job = websocket_input_job(&job_id, root.clone(), 8);
        let (command, mut commands) = mpsc::unbounded_channel();
        let (output, _) = mpsc::unbounded_channel();
        command.send(input_restart(&job))?;
        command.send(input_chunk(&job_id, 0, 2, 4, 8, b"new!"))?;
        command.send(input_chunk(&job_id, 1, 2, 8, 8, b"data"))?;

        let received = tokio::time::timeout(
            Duration::from_secs(2),
            download_multiplex_input(
                &job,
                &TransferSpec {
                    url: format!("http://{address}/slow"),
                    auth: TransferAuth {
                        scheme: "Bearer".into(),
                        header: "Authorization".into(),
                        value: "old-token".into(),
                    },
                },
                8,
                &mut commands,
                &output,
                false,
            ),
        )
        .await
        .expect("a websocket replacement must leave the HTTP download")?;
        assert_eq!(received, None);
        assert_eq!(fs::read(job.input_path())?, b"new!data");
        assert!(!root.join(".ab-av1-http.part").exists());
        let _ = std::net::TcpStream::connect_timeout(&address, Duration::from_millis(50));
        let _ = slow.join();
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queued_http_replacement_replaces_a_finished_copy() -> Result<()> {
        let mut observed = 0;
        for trial in 0..24 {
            if finished_copy_replacement(trial).await? {
                observed += 1;
            }
            if observed == 8 {
                break;
            }
        }
        assert!(
            observed == 8,
            "queued the replacement beside a finished copy {observed} times"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queued_chunk_stream_replaces_a_finished_http_copy() -> Result<()> {
        let mut observed = 0;
        for trial in 0..24 {
            if finished_copy_chunk_stream(trial).await? {
                observed += 1;
            }
            if observed == 16 {
                break;
            }
        }
        assert!(
            observed == 16,
            "queued the chunk stream beside a finished copy {observed} times"
        );
        Ok(())
    }

    async fn finished_copy_replacement(trial: usize) -> Result<bool> {
        let old_body = b"old-body".to_vec();
        let new_body = b"new-body".to_vec();
        let saw_old = Arc::new(AtomicBool::new(false));
        let job_id = format!("finished-copy-{trial}-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let accepted = Arc::new(AtomicBool::new(false));
        let accepted_on_request = Arc::clone(&accepted);
        let old_server = HttpFixture::spawn_held(old_body.clone(), move || {
            accepted_on_request.store(true, Ordering::Release);
        });
        let job = http_download_job(
            &job_id,
            root.clone(),
            old_body.len() as u64,
            &old_server.url(),
        );
        let input_path = job.input_path().to_path_buf();
        let watched = input_path.clone();
        let saw_old_on_request = Arc::clone(&saw_old);
        let new_server = HttpFixture::spawn(new_body.clone(), move || {
            if fs::read(&watched).ok().as_deref() == Some(b"old-body".as_slice()) {
                saw_old_on_request.store(true, Ordering::Relaxed);
            }
        });
        let replacement = download_transfer(&new_server.url());
        let (command, mut commands) = mpsc::unbounded_channel();
        let (output, _) = mpsc::unbounded_channel();
        let transfer = job
            .assignment
            .transfer
            .clone()
            .expect("original HTTP transfer");
        let download = tokio::time::timeout(
            Duration::from_secs(2),
            download_multiplex_input(
                &job,
                &transfer,
                old_body.len() as u64,
                &mut commands,
                &output,
                false,
            ),
        );
        tokio::pin!(download);
        loop {
            if accepted.load(Ordering::Acquire) {
                break;
            }
            tokio::select! {
                biased;
                _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                finished = &mut download => {
                    let _ = finished;
                    let _ = fs::remove_dir_all(&root);
                    return Ok(false);
                }
            }
        }
        let waiter_path = input_path.clone();
        let waiter_command = command.clone();
        let waiter_replacement = replacement.clone();
        let waiter_size = new_body.len() as u64;
        let waiter = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(2);
            while !waiter_path.exists() {
                if Instant::now() >= deadline {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            waiter_command
                .send(JobCommand::ReplaceHttpInput {
                    transfer: waiter_replacement,
                    size_bytes: waiter_size,
                })
                .is_ok()
        });
        // The runtime stays blocked in this join, so the download is not polled
        // again until the finished copy and the replacement are both ready.
        old_server.release();
        let sent = waiter.join().expect("replacement waiter");
        if !sent {
            let _ = fs::remove_dir_all(&root);
            return Ok(false);
        }
        let finished = (&mut download).await;
        let received = finished
            .expect("a finished copy with a queued replacement")
            .expect("the replacement download");
        assert_eq!(received, None);
        assert_eq!(
            fs::read(&input_path)?,
            new_body,
            "trial {trial} kept the finished HTTP copy"
        );
        assert!(
            !saw_old.load(Ordering::Relaxed),
            "trial {trial} left the finished copy in place while fetching its replacement"
        );
        fs::remove_dir_all(root)?;
        Ok(true)
    }

    async fn finished_copy_chunk_stream(trial: usize) -> Result<bool> {
        let old_body = b"old-body".to_vec();
        let job_id = format!("finished-chunks-{trial}-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let accepted = Arc::new(AtomicBool::new(false));
        let accepted_on_request = Arc::clone(&accepted);
        let old_server = HttpFixture::spawn_held(old_body.clone(), move || {
            accepted_on_request.store(true, Ordering::Release);
        });
        let job = http_download_job(
            &job_id,
            root.clone(),
            old_body.len() as u64,
            &old_server.url(),
        );
        let input_path = job.input_path().to_path_buf();
        let (command, mut commands) = mpsc::unbounded_channel();
        let (output, _) = mpsc::unbounded_channel();
        let transfer = job
            .assignment
            .transfer
            .clone()
            .expect("original HTTP transfer");
        let download = tokio::time::timeout(
            Duration::from_secs(2),
            download_multiplex_input(
                &job,
                &transfer,
                old_body.len() as u64,
                &mut commands,
                &output,
                false,
            ),
        );
        tokio::pin!(download);
        loop {
            if accepted.load(Ordering::Acquire) {
                break;
            }
            tokio::select! {
                biased;
                _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                finished = &mut download => {
                    let _ = finished;
                    let _ = fs::remove_dir_all(&root);
                    return Ok(false);
                }
            }
        }
        let waiter_path = input_path.clone();
        let waiter_command = command.clone();
        let waiter_job = job.clone();
        let waiter_job_id = job_id.clone();
        let waiter = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(2);
            while !waiter_path.exists() {
                if Instant::now() >= deadline {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            waiter_command.send(input_restart(&waiter_job)).is_ok()
                && waiter_command
                    .send(input_chunk(&waiter_job_id, 0, 2, 4, 8, b"new!"))
                    .is_ok()
                && waiter_command
                    .send(input_chunk(&waiter_job_id, 1, 2, 8, 8, b"data"))
                    .is_ok()
        });
        old_server.release();
        let sent = waiter.join().expect("chunk waiter");
        if !sent {
            let _ = fs::remove_dir_all(&root);
            return Ok(false);
        }
        let finished = (&mut download).await;
        let received = finished
            .expect("a finished copy with a queued chunk stream")
            .expect("the chunk stream");
        assert_eq!(received, None);
        assert_eq!(
            fs::read(&input_path)?,
            b"new!data",
            "trial {trial} kept the finished HTTP copy"
        );
        assert!(!root.join(".ab-av1-http.part").exists());
        fs::remove_dir_all(root)?;
        Ok(true)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn paused_finished_http_copy_stays_in_input() -> Result<()> {
        let body = b"old-body".to_vec();
        let job_id = format!("pause-finished-http-{}", std::process::id());
        let root = worker_job_input_dir(&job_id);
        let _ = fs::remove_dir_all(&root);
        let accepted = Arc::new(AtomicBool::new(false));
        let accepted_on_request = Arc::clone(&accepted);
        let server = HttpFixture::spawn_held(body.clone(), move || {
            accepted_on_request.store(true, Ordering::Release);
        });
        let job = http_download_job(&job_id, root.clone(), body.len() as u64, &server.url());
        let input_path = job.input_path().to_path_buf();
        let (command, mut commands) = mpsc::unbounded_channel();
        let (output, _) = mpsc::unbounded_channel();
        let transfer = job
            .assignment
            .transfer
            .clone()
            .expect("original HTTP transfer");
        let download = download_multiplex_input(
            &job,
            &transfer,
            body.len() as u64,
            &mut commands,
            &output,
            false,
        );
        tokio::pin!(download);
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if accepted.load(Ordering::Acquire) {
                break;
            }
            if Instant::now() >= deadline {
                anyhow::bail!("HTTP download never reached the held response");
            }
            tokio::select! {
                biased;
                _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                finished = &mut download => {
                    let _ = finished;
                    anyhow::bail!("download finished before the response was held");
                }
            }
        }
        let waiter_path = input_path.clone();
        let waiter_command = command.clone();
        let waiter_job_id = job.assignment.job_id.clone();
        let waiter = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(2);
            while !waiter_path.exists() {
                if Instant::now() >= deadline {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            waiter_command
                .send(JobCommand::Control(ControlPayload {
                    action: ControlAction::Pause,
                    video_id: Some(123),
                    job_id: Some(waiter_job_id),
                    command_id: Some("pause-finished-copy".into()),
                }))
                .is_ok()
        });
        // The runtime stays blocked in this join, so the download is not polled
        // again until the finished copy and the pause are both ready.
        server.release();
        let sent = waiter.join().expect("pause waiter");
        assert!(sent, "finished copy never appeared for the pause");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut download)
                .await
                .is_err(),
            "a pause accepted after the copy finished must keep the job in the input phase"
        );

        command.send(JobCommand::Control(ControlPayload {
            action: ControlAction::Resume,
            video_id: Some(123),
            job_id: Some(job.assignment.job_id.clone()),
            command_id: Some("resume-finished-copy".into()),
        }))?;
        let received = tokio::time::timeout(Duration::from_secs(2), &mut download)
            .await
            .expect("resume must let the finished copy complete")?;
        assert_eq!(received, None);
        assert_eq!(fs::read(&input_path)?, body);
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn probe_pause_defers_completion_and_stop_prevents_execution() -> Result<()> {
        let job = probe_phase_job("probe-control");
        let (output, mut outputs) = mpsc::unbounded_channel();
        let (commands, mut command_receiver) = mpsc::unbounded_channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let probe = async move {
            released.await.expect("release probe");
            test_worker_probe()
        };
        let mut run = std::pin::pin!(drive_multiplex_probe(
            &job,
            &mut command_receiver,
            &output,
            probe,
        ));

        commands.send(JobCommand::Control(ControlPayload {
            action: ControlAction::Pause,
            video_id: Some(123),
            job_id: Some("probe-control".into()),
            command_id: Some("pause-probe".into()),
        }))?;
        let paused = tokio::select! {
            event = outputs.recv() => event,
            _ = &mut run => panic!("probe advanced before pause acknowledgement"),
        };
        assert!(matches!(
            paused,
            Some(MultiplexOutput::Event {
                event: ClientEvent::ControlState(ControlStatePayload {
                    state: ControlState::Paused,
                    ..
                }),
                ..
            })
        ));
        release.send(()).expect("release probe sender");
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut run)
                .await
                .is_err(),
            "a completed probe must not advance while paused"
        );

        commands.send(JobCommand::Control(ControlPayload {
            action: ControlAction::Resume,
            video_id: Some(123),
            job_id: Some("probe-control".into()),
            command_id: Some("resume-probe".into()),
        }))?;
        assert!(run.await?.is_ok());

        let (commands, mut command_receiver) = mpsc::unbounded_channel();
        let stopped = std::pin::pin!(drive_multiplex_probe(
            &job,
            &mut command_receiver,
            &output,
            std::future::pending(),
        ));
        commands.send(JobCommand::Control(ControlPayload {
            action: ControlAction::Stop,
            video_id: Some(123),
            job_id: Some("probe-control".into()),
            command_id: Some("stop-probe".into()),
        }))?;
        assert!(matches!(stopped.await?, Err(WorkerJobOutcome::Stopped)));
        Ok(())
    }

    fn input_chunk(
        job_id: &str,
        index: u64,
        total_chunks: u64,
        bytes_sent: u64,
        total_bytes: u64,
        bytes: &[u8],
    ) -> JobCommand {
        JobCommand::TransferChunk(TransferChunk {
            transfer_id: job_id.into(),
            video_id: 123,
            chunk_index: index,
            total_chunks,
            bytes_sent,
            total_bytes,
            crc32: crc32fast::hash(bytes) as u64,
            bytes: bytes.to_vec(),
        })
    }

    fn input_restart(job: &WorkerJob) -> JobCommand {
        JobCommand::TransferStarted(started_payload(job))
    }

    fn started_payload(job: &WorkerJob) -> TransferStartedPayload {
        let chunk_size = job.assignment.chunk_size_bytes.max(1);
        TransferStartedPayload {
            chunk_size_bytes: chunk_size,
            size_bytes: job.assignment.size_bytes,
            source_name: job.assignment.source_name.clone(),
            status: job.assignment.status.as_str().into(),
            total_bytes: job.assignment.size_bytes,
            total_chunks: job.assignment.size_bytes.div_ceil(chunk_size),
            transfer_id: job.assignment.job_id.clone(),
            video_id: job.assignment.video_id,
        }
    }

    fn download_transfer(url: &str) -> TransferSpec {
        TransferSpec {
            url: url.to_owned(),
            auth: TransferAuth {
                scheme: "Bearer".into(),
                header: "Authorization".into(),
                value: "download-token".into(),
            },
        }
    }

    fn http_download_job(job_id: &str, root: PathBuf, size_bytes: u64, url: &str) -> WorkerJob {
        WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id: job_id.into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes,
                chunk_size_bytes: 4,
                target_vmaf: 95.0,
                transfer: Some(download_transfer(url)),
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: Vec::new(),
            },
            root.clone(),
            root.join("movie.mkv"),
        )
    }

    fn missing_input_job(job_id: &str) -> WorkerJob {
        let root = std::env::temp_dir().join(format!(
            "ab-av1-missing-input-{job_id}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        websocket_input_job(job_id, root, 8)
    }

    fn websocket_input_job(job_id: &str, root: PathBuf, size_bytes: u64) -> WorkerJob {
        WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::CrfSearch,
                job_id: job_id.into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes,
                chunk_size_bytes: 4,
                target_vmaf: 95.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: vec!["crf-search".into(), "--input".into(), "movie.mkv".into()],
            },
            root.clone(),
            root.join("movie.mkv"),
        )
    }

    fn local_encode_job(
        job_id: &str,
        root: PathBuf,
        input_path: PathBuf,
        encode_args: Vec<String>,
        output_transfer: Option<TransferSpec>,
    ) -> WorkerJob {
        WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobAssigned,
                job_type: JobKind::Encode,
                job_id: job_id.into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 5,
                chunk_size_bytes: 5,
                target_vmaf: 0.0,
                transfer: None,
                output_transfer,
                output_shared_path: None,
                encode_args,
                crf_search_args: Vec::new(),
            },
            root,
            input_path,
        )
    }

    fn encode_assignment(job_id: &str, encode_args: Vec<String>) -> JobAssignedPayload {
        JobAssignedPayload {
            active_milliseconds: 0,
            status: WorkStatus::JobAssigned,
            job_type: JobKind::Encode,
            job_id: job_id.into(),
            video_id: 123,
            source_name: "movie.mkv".into(),
            size_bytes: 4,
            chunk_size_bytes: 4,
            target_vmaf: 95.0,
            transfer: None,
            output_transfer: None,
            output_shared_path: None,
            encode_args,
            crf_search_args: Vec::new(),
        }
    }

    fn pull_assignment_reply(reference: u64, assignment: JobAssignedPayload) -> String {
        serde_json::to_string(&ServerFrame::reply(
            reference,
            ReplyBody::ok(ServerReply::JobAssigned(assignment)),
        ))
        .expect("assignment reply")
    }

    struct HttpFixture {
        address: std::net::SocketAddr,
        release: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
        thread: Option<std::thread::JoinHandle<()>>,
    }

    impl HttpFixture {
        fn spawn(body: Vec<u8>, on_request: impl Fn() + Send + 'static) -> Self {
            Self::spawn_inner(body, on_request, false)
        }

        fn spawn_held(body: Vec<u8>, on_request: impl Fn() + Send + 'static) -> Self {
            Self::spawn_inner(body, on_request, true)
        }

        fn spawn_inner(body: Vec<u8>, on_request: impl Fn() + Send + 'static, held: bool) -> Self {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind http fixture");
            let address = listener.local_addr().expect("http fixture address");
            let release = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
            let release_for_thread = Arc::clone(&release);
            let thread = std::thread::spawn(move || {
                let Ok((mut socket, _)) = listener.accept() else {
                    return;
                };
                let mut buf = [0_u8; 2048];
                let _ = socket.read(&mut buf);
                on_request();
                if held {
                    let (lock, changed) = &*release_for_thread;
                    let mut ready = lock.lock().expect("http fixture release lock");
                    while !*ready {
                        ready = changed.wait(ready).expect("http fixture release wait");
                    }
                }
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = socket.write_all(header.as_bytes());
                let _ = socket.write_all(&body);
            });
            Self {
                address,
                release,
                thread: Some(thread),
            }
        }

        fn url(&self) -> String {
            format!("http://{}/movie.mkv", self.address)
        }

        fn release(&self) {
            let (lock, changed) = &*self.release;
            *lock.lock().expect("http fixture release lock") = true;
            changed.notify_all();
        }
    }

    impl Drop for HttpFixture {
        fn drop(&mut self) {
            self.release();
            let _ = std::net::TcpStream::connect_timeout(&self.address, Duration::from_millis(50));
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
        }
    }

    fn serve_http_body(body: &'static [u8]) -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind http fixture");
        let address = listener.local_addr().expect("http fixture address");
        std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().expect("accept http fixture");
            let mut buf = [0_u8; 2048];
            let _ = socket.read(&mut buf);
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            socket
                .write_all(header.as_bytes())
                .expect("write http header");
            socket.write_all(body).expect("write http body");
        });
        format!("http://{address}/movie.mkv")
    }

    fn probe_phase_job(job_id: &str) -> WorkerJob {
        WorkerJob::new(
            JobAssignedPayload {
                active_milliseconds: 0,
                status: WorkStatus::JobInProgress,
                job_type: JobKind::CrfSearch,
                job_id: job_id.into(),
                video_id: 123,
                source_name: "movie.mkv".into(),
                size_bytes: 4,
                chunk_size_bytes: 4,
                target_vmaf: 95.0,
                transfer: None,
                output_transfer: None,
                output_shared_path: None,
                encode_args: Vec::new(),
                crf_search_args: vec!["crf-search".into(), "--input".into(), "movie.mkv".into()],
            },
            PathBuf::from("/tmp"),
            PathBuf::from("/tmp/movie.mkv"),
        )
    }

    fn test_worker_probe() -> Arc<Ffprobe> {
        Arc::new(Ffprobe {
            duration: Ok(Duration::from_secs(120)),
            has_audio: false,
            max_audio_channels: None,
            fps: Ok(24.0),
            resolution: Some((1920, 1080)),
            is_image: false,
            pix_fmt: Some("yuv420p".into()),
        })
    }

    #[test]
    fn reconnect_backoff_grows_and_caps() {
        let mut backoff =
            ReconnectBackoff::new(Duration::from_millis(100), Duration::from_millis(1_000));

        assert_eq!(backoff.next_delay(), Duration::from_millis(100));
        assert_eq!(backoff.next_delay(), Duration::from_millis(200));
        assert_eq!(backoff.next_delay(), Duration::from_millis(400));
        assert_eq!(backoff.next_delay(), Duration::from_millis(800));
        assert_eq!(backoff.next_delay(), Duration::from_millis(1_000));
        assert_eq!(backoff.next_delay(), Duration::from_millis(1_000));
    }

    #[test]
    fn worker_runtime_defaults_back_off_reconnects() {
        let runtime = WorkerRuntime::default();

        assert_eq!(runtime.reconnect_base_delay, Duration::from_secs(1));
        assert_eq!(runtime.reconnect_max_delay, Duration::from_secs(30));
    }

    #[test]
    fn reconnect_backoff_resets_after_success() {
        let mut backoff =
            ReconnectBackoff::new(Duration::from_millis(100), Duration::from_millis(1_000));

        assert_eq!(backoff.next_delay(), Duration::from_millis(100));
        assert_eq!(backoff.next_delay(), Duration::from_millis(200));

        backoff.reset();

        assert_eq!(backoff.next_delay(), Duration::from_millis(100));
    }

    #[test]
    fn binary_transfer_chunk_decodes_rav1_frame() {
        let data = b"hello worker bytes".to_vec();
        let frame = binary_transfer_chunk_frame(
            "job-123",
            123,
            7,
            10,
            8 * 1024 + data.len() as u64,
            64 * 1024,
            &data,
        );

        let chunk = decode_binary_transfer_chunk(&frame).expect("decode binary transfer chunk");

        assert_eq!(chunk.transfer_id, "job-123");
        assert_eq!(chunk.video_id, 123);
        assert_eq!(chunk.chunk_index, 7);
        assert_eq!(chunk.total_chunks, 10);
        assert_eq!(chunk.bytes_sent, 8 * 1024 + data.len() as u64);
        assert_eq!(chunk.total_bytes, 64 * 1024);
        assert_eq!(chunk.crc32, crc32fast::hash(&data) as u64);
        assert_eq!(chunk.bytes, data);
    }

    #[test]
    fn binary_transfer_chunk_rejects_bad_magic() {
        let mut frame = binary_transfer_chunk_frame("job-123", 123, 0, 1, 5, 5, b"hello");
        frame[0..4].copy_from_slice(b"NOPE");

        assert!(decode_binary_transfer_chunk(&frame).is_err());
    }

    #[test]
    fn binary_worker_push_decodes_phoenix_enveloped_transfer_chunk() {
        let data = b"hello worker bytes".to_vec();
        let chunk = binary_transfer_chunk_frame(
            "job-123",
            123,
            7,
            10,
            8 * 1024 + data.len() as u64,
            64 * 1024,
            &data,
        );
        let frame = phoenix_binary_frame("1", CRF_SEARCH_TOPIC, "transfer_chunk", &chunk);

        let chunk = decode_binary_worker_push(&frame)
            .expect("decode phoenix binary push")
            .expect("transfer chunk");

        assert_eq!(chunk.transfer_id, "job-123");
        assert_eq!(chunk.video_id, 123);
        assert_eq!(chunk.chunk_index, 7);
        assert_eq!(chunk.bytes, data);
    }

    fn binary_transfer_chunk_frame(
        transfer_id: &str,
        video_id: u64,
        chunk_index: u64,
        total_chunks: u64,
        bytes_sent: u64,
        total_bytes: u64,
        data: &[u8],
    ) -> Vec<u8> {
        let mut frame =
            Vec::with_capacity(TRANSFER_CHUNK_HEADER_LEN + transfer_id.len() + data.len());
        frame.extend_from_slice(TRANSFER_CHUNK_MAGIC);
        frame.push(TRANSFER_CHUNK_VERSION);
        frame.push(TRANSFER_CHUNK_TYPE);
        frame.extend_from_slice(&(transfer_id.len() as u16).to_be_bytes());
        frame.extend_from_slice(&video_id.to_be_bytes());
        frame.extend_from_slice(&chunk_index.to_be_bytes());
        frame.extend_from_slice(&total_chunks.to_be_bytes());
        frame.extend_from_slice(&bytes_sent.to_be_bytes());
        frame.extend_from_slice(&total_bytes.to_be_bytes());
        frame.extend_from_slice(&crc32fast::hash(data).to_be_bytes());
        frame.extend_from_slice(transfer_id.as_bytes());
        frame.extend_from_slice(data);
        frame
    }

    fn phoenix_binary_frame(reference: &str, topic: &str, event: &str, payload: &[u8]) -> Vec<u8> {
        let mut frame =
            Vec::with_capacity(4 + reference.len() + topic.len() + event.len() + payload.len());
        frame.push(0);
        frame.push(reference.len() as u8);
        frame.push(topic.len() as u8);
        frame.push(event.len() as u8);
        frame.extend_from_slice(reference.as_bytes());
        frame.extend_from_slice(topic.as_bytes());
        frame.extend_from_slice(event.as_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    async fn expect_join<R>(reader: &mut R)
    where
        R: StreamExt<Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>
            + Unpin,
    {
        assert_text_message(
            reader
                .next()
                .await
                .expect("join frame")
                .expect("join message"),
            serde_json::to_value(ClientFrame::new(1, ClientEvent::Join)).expect("join frame json"),
        );
    }

    async fn expect_announce<R>(reader: &mut R, protocol_version: u64)
    where
        R: StreamExt<Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>
            + Unpin,
    {
        expect_announce_for_mode(reader, protocol_version, WorkerMode::CrfSearch).await;
    }

    async fn expect_announce_for_mode<R>(reader: &mut R, protocol_version: u64, mode: WorkerMode)
    where
        R: StreamExt<Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>
            + Unpin,
    {
        let message = reader
            .next()
            .await
            .expect("announce frame")
            .expect("announce message");
        let Message::Text(text) = message else {
            panic!("expected announce text frame");
        };
        let frame: Value = serde_json::from_str(&text).expect("announce frame json");
        assert_eq!(frame[1], "2");
        assert_eq!(frame[2], CRF_SEARCH_TOPIC);
        assert_eq!(frame[3], "announce");
        assert_eq!(frame[4]["worker_id"], "abav1-dev");
        assert_eq!(frame[4]["protocol_version"], protocol_version);
        assert_eq!(frame[4]["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(
            frame[4]["capabilities"]["crf_search"],
            matches!(
                mode,
                WorkerMode::CrfSearch | WorkerMode::Both | WorkerMode::Weighted
            )
        );
        assert_eq!(
            frame[4]["capabilities"]["encode"],
            matches!(
                mode,
                WorkerMode::Encode | WorkerMode::Both | WorkerMode::Weighted
            )
        );
        assert_eq!(frame[4]["capabilities"]["mode"], mode.as_str());
        assert_eq!(
            frame[4]["capabilities"]["logical_cpus"],
            std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
        );
        assert_eq!(frame[4]["capabilities"]["max_active_jobs"], 1);
        assert_eq!(
            frame[4]["capabilities"]["crf_searches_per_encode"],
            Value::Null
        );
    }

    async fn expect_pull_work<R>(reader: &mut R, request_ref: u64)
    where
        R: StreamExt<Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>
            + Unpin,
    {
        expect_pull_work_payload(
            reader,
            request_ref,
            PullWorkPayload {
                input_missing: false,
                job_type: Some(JobKind::CrfSearch),
            },
        )
        .await;
    }

    async fn expect_pull_work_payload<R>(reader: &mut R, request_ref: u64, payload: PullWorkPayload)
    where
        R: StreamExt<Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>
            + Unpin,
    {
        assert_text_message(
            reader
                .next()
                .await
                .expect("pull_work frame")
                .expect("pull_work message"),
            serde_json::to_value(ClientFrame::new(
                request_ref,
                ClientEvent::PullWork(payload),
            ))
            .expect("pull_work frame json"),
        );
    }

    async fn send_join_reply<W>(writer: &mut W)
    where
        W: SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
    {
        writer
            .send(Message::Text(
                (json!([null, "1", CRF_SEARCH_TOPIC, "phx_reply", {
                    "status": "ok",
                    "response": {"worker_id": "worker-123"}
                }])
                .to_string())
                .into(),
            ))
            .await
            .expect("send join reply");
    }

    async fn send_announce_reply<W>(writer: &mut W)
    where
        W: SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
    {
        writer
            .send(Message::Text(
                (serde_json::to_string(&ServerFrame::<Value>::reply(
                    2,
                    ReplyBody::ok(json!({"accepted": true, "protocol_version": 1})),
                ))
                .expect("announce reply json"))
                .into(),
            ))
            .await
            .expect("send announce reply");
    }

    async fn send_no_work_reply<W>(writer: &mut W, request_ref: u64)
    where
        W: SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
    {
        writer
            .send(Message::Text(
                (serde_json::to_string(&ServerFrame::reply(
                    request_ref,
                    ReplyBody::ok(ServerReply::NoWork(
                        crate::command::worker_protocol::NoWorkPayload {
                            status: WorkStatus::NoWork,
                        },
                    )),
                ))
                .expect("no_work reply json"))
                .into(),
            ))
            .await
            .expect("send pull_work reply");
    }

    async fn send_job_assigned_reply<W>(writer: &mut W)
    where
        W: SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
    {
        send_job_reply(writer, 3, WorkStatus::JobAssigned).await;
    }

    async fn send_job_reply<W>(writer: &mut W, request_ref: u64, status: WorkStatus)
    where
        W: SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
    {
        send_job_reply_with_job_id(writer, request_ref, status, "job-123").await;
    }

    async fn send_job_reply_with_job_id<W>(
        writer: &mut W,
        request_ref: u64,
        status: WorkStatus,
        job_id: &str,
    ) where
        W: SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
    {
        let chunk_size_bytes = if status == WorkStatus::JobAssigned {
            256
        } else {
            0
        };
        writer
            .send(Message::Text(
                (serde_json::to_string(&ServerFrame::reply(
                    request_ref,
                    ReplyBody::ok(ServerReply::JobAssigned(JobAssignedPayload {
                        active_milliseconds: 0,
                        status,
                        job_type: JobKind::CrfSearch,
                        job_id: job_id.into(),
                        video_id: 123,
                        source_name: "movie.mkv".into(),
                        size_bytes: 1024,
                        chunk_size_bytes,
                        target_vmaf: 96.5,
                        transfer: None,
                        output_transfer: None,
                        output_shared_path: None,
                        encode_args: Vec::new(),
                        crf_search_args: vec![
                            "crf-search".into(),
                            "--input".into(),
                            "/server/movie.mkv".into(),
                            "--min-vmaf".into(),
                            "96.5".into(),
                        ],
                    })),
                ))
                .expect("job reply json"))
                .into(),
            ))
            .await
            .expect("send job reply");
    }

    async fn send_announce_error_reply<W>(writer: &mut W, request_ref: u64, response: Value)
    where
        W: SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
    {
        writer
            .send(Message::Text(
                (serde_json::to_string(&crate::command::worker_protocol::ServerFrame::reply(
                    request_ref,
                    ReplyBody::error(
                        serde_json::from_value::<ErrorReplyPayload>(response)
                            .expect("error payload"),
                    ),
                ))
                .expect("announce error reply json"))
                .into(),
            ))
            .await
            .expect("send announce error reply");
    }

    async fn send_cancel_push<W>(writer: &mut W, job_id: &str, reason: &str)
    where
        W: SinkExt<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
    {
        writer
            .send(Message::Text(
                (serde_json::to_string(&ServerPushFrame::new(
                    "cancel",
                    CancelPayload {
                        job_id: job_id.into(),
                        reason: reason.into(),
                    },
                ))
                .expect("cancel push json"))
                .into(),
            ))
            .await
            .expect("send cancel push");
    }

    async fn serve_no_work_session(listener: TcpListener, no_work_replies: usize) {
        let (stream, _) = listener.accept().await.expect("accept connection");
        let socket = accept_async(stream).await.expect("accept websocket");
        let (mut writer, mut reader) = socket.split();

        expect_join(&mut reader).await;
        send_join_reply(&mut writer).await;
        expect_announce(&mut reader, 1).await;
        send_announce_reply(&mut writer).await;

        for request_ref in 3..(3 + no_work_replies as u64) {
            expect_pull_work_payload(
                &mut reader,
                request_ref,
                PullWorkPayload {
                    input_missing: false,
                    job_type: Some(JobKind::CrfSearch),
                },
            )
            .await;
            send_no_work_reply(&mut writer, request_ref).await;
        }
    }

    fn assert_text_message(message: Message, expected: Value) {
        let Message::Text(text) = message else {
            panic!("expected text frame, got {message:?}");
        };
        let actual: Value = serde_json::from_str(&text).expect("decode message");
        assert_eq!(actual, expected);
    }
}
