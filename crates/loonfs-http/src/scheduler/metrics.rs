//! The metrics that the scheduler reports.

use crate::scheduler::retries::MaintenanceCall;

use loonfs::metrics::{
    CountShare, CounterHandle, HistogramHandle, MetricsRecorder, RESULT_ERROR, RESULT_OK,
};
use std::sync::Arc;

const ROUND_SECONDS_BOUNDARIES: &[f64] =
    &[1.0, 10.0, 60.0, 300.0, 900.0, 3_600.0, 14_400.0, 86_400.0];

/// The instruments that the scheduler reports, registered when it is built.
pub(super) struct SchedulerMetrics {
    pub(super) rounds_ok: Arc<dyn CounterHandle>,
    pub(super) rounds_failed: Arc<dyn CounterHandle>,
    pub(super) round_seconds: Arc<dyn HistogramHandle>,
    pub(super) call_failures: [Arc<dyn CounterHandle>; MaintenanceCall::ALL.len()],
    pub(super) panics: Arc<dyn CounterHandle>,
    /// The namespaces that this scheduler's last round listed, as its share
    /// of the count that every scheduler on the recorder reports.
    pub(super) namespaces: CountShare,
}

impl SchedulerMetrics {
    pub(super) fn register(recorder: &dyn MetricsRecorder) -> Self {
        let rounds = |result: &'static str| {
            recorder.register_counter(
                "loonfs.maintenance.rounds",
                "Maintenance rounds, by whether the namespace and pool listings finished",
                &[("result", result)],
            )
        };
        Self {
            rounds_ok: rounds(RESULT_OK),
            rounds_failed: rounds(RESULT_ERROR),
            round_seconds: recorder.register_histogram(
                "loonfs.maintenance.round_seconds",
                "Maintenance round duration in seconds",
                &[],
                ROUND_SECONDS_BOUNDARIES,
            ),
            call_failures: MaintenanceCall::ALL.map(|call| {
                recorder.register_counter(
                    "loonfs.maintenance.call_failures",
                    "Maintenance calls that failed on one namespace or pool, by call",
                    &[("call", call.as_str())],
                )
            }),
            panics: recorder.register_counter(
                "loonfs.maintenance.call_panics",
                "Maintenance calls that panicked",
                &[],
            ),
            namespaces: CountShare::new(recorder.register_up_down_counter(
                "loonfs.maintenance.round_namespaces",
                "Namespaces that the last maintenance round with finished listings listed",
                &[],
            )),
        }
    }
}
