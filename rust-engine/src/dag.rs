//! Directed Acyclic Graph (DAG) task scheduler with Kahn's topological sort,
//! cycle path detection, retry policies, parallel thread-pool execution, and
//! execution tracing.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::types::{
    current_timestamp_ms, EngineError, EngineResult, ExecutionStatus, TaskId, Value,
};

/// Exponential-backoff retry configuration for a DAG task.
#[derive(Debug, Clone, PartialEq)]
pub struct RetryPolicy {
    /// Total attempts including the initial run (`>= 1`).
    pub max_attempts: u32,
    /// Initial delay before the first retry in milliseconds.
    pub initial_backoff_ms: u64,
    /// Multiplier applied to the backoff after each failed attempt.
    pub backoff_multiplier: f64,
    /// Upper bound on retry delay in milliseconds.
    pub max_backoff_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            initial_backoff_ms: 10,
            backoff_multiplier: 2.0,
            max_backoff_ms: 5_000,
        }
    }
}

impl RetryPolicy {
    /// Creates a retry policy with `max_attempts` and an initial backoff.
    pub fn with_retries(max_attempts: u32, initial_backoff_ms: u64) -> Self {
        Self {
            max_attempts: max_attempts.max(1),
            initial_backoff_ms,
            ..Self::default()
        }
    }

    /// Computes the sleep duration before `retry_index` (1-based: 1 = after 1st failure).
    pub fn delay_for_retry(&self, retry_index: u32) -> Duration {
        if self.initial_backoff_ms == 0 || retry_index == 0 {
            return Duration::from_millis(0);
        }
        let exp = (retry_index - 1).min(20) as i32;
        let scaled = (self.initial_backoff_ms as f64) * self.backoff_multiplier.powi(exp);
        let clamped = scaled.min(self.max_backoff_ms as f64).max(0.0) as u64;
        Duration::from_millis(clamped)
    }
}

/// Condition governing when a downstream task is triggered along an edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeCondition {
    /// Trigger regardless of whether the upstream task succeeded or failed (unless skipped).
    Always,
    /// Trigger only if the upstream task succeeded.
    OnSuccess,
    /// Trigger only if the upstream task failed.
    OnFailure,
}

/// Execution context passed to a task handler closure.
#[derive(Debug, Clone)]
pub struct TaskContext {
    /// Identifier of the currently executing task.
    pub task_id: TaskId,
    /// 1-based attempt number.
    pub attempt: u32,
    /// Outputs produced by upstream dependency tasks, keyed by upstream task ID.
    pub inputs: BTreeMap<String, Value>,
    /// Static node parameters configured on the [`DagNode`].
    pub params: BTreeMap<String, Value>,
}

/// Thread-safe task handler function signature.
pub type TaskFn = std::sync::Arc<dyn Fn(&TaskContext) -> EngineResult<Value> + Send + Sync>;

/// A single node (task) in a [`DagGraph`].
#[derive(Clone)]
pub struct DagNode {
    /// Unique task identifier.
    pub id: TaskId,
    /// Human-readable task name.
    pub name: String,
    /// Static parameters passed via [`TaskContext::params`].
    pub params: BTreeMap<String, Value>,
    /// Retry configuration for transient failures.
    pub retry_policy: RetryPolicy,
    /// Optional soft timeout metadata in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional executable handler; if `None`, the task returns `params` as a `Value::Object`.
    pub handler: Option<TaskFn>,
}

impl std::fmt::Debug for DagNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DagNode")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("params", &self.params)
            .field("retry_policy", &self.retry_policy)
            .field("timeout_ms", &self.timeout_ms)
            .field("has_handler", &self.handler.is_some())
            .finish()
    }
}

impl DagNode {
    /// Creates a new [`DagNode`] with default retry policy and no handler.
    pub fn new(id: impl Into<TaskId>, name: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            params: BTreeMap::new(),
            retry_policy: RetryPolicy::default(),
            timeout_ms: None,
            handler: None,
        }
    }

    /// Attaches a closure handler to this node.
    pub fn with_handler<F>(mut self, f: F) -> Self
    where
        F: Fn(&TaskContext) -> EngineResult<Value> + Send + Sync + 'static,
    {
        self.handler = Some(std::sync::Arc::new(f));
        self
    }

    /// Sets the retry policy for this node.
    pub fn with_retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = policy;
        self
    }

    /// Inserts a static parameter into this node.
    pub fn with_param(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.params.insert(key.into(), value.into());
        self
    }
}

/// Directed dependency edge from `from` to `to`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagEdge {
    /// Upstream producer task ID.
    pub from: TaskId,
    /// Downstream consumer task ID.
    pub to: TaskId,
    /// Edge activation condition.
    pub condition: EdgeCondition,
}

/// Directed Acyclic Graph of tasks and dependencies.
#[derive(Debug, Clone, Default)]
pub struct DagGraph {
    nodes: BTreeMap<TaskId, DagNode>,
    edges: Vec<DagEdge>,
}

impl DagGraph {
    /// Creates an empty [`DagGraph`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a node in the graph, failing if a node with the same ID already exists.
    pub fn add_node(&mut self, node: DagNode) -> EngineResult<()> {
        if self.nodes.contains_key(&node.id) {
            return Err(EngineError::AlreadyExists(format!(
                "DAG node '{}' already exists",
                node.id
            )));
        }
        self.nodes.insert(node.id.clone(), node);
        Ok(())
    }

    /// Adds an `OnSuccess` dependency edge `from -> to`.
    pub fn add_edge(&mut self, from: impl Into<TaskId>, to: impl Into<TaskId>) -> EngineResult<()> {
        self.add_conditional_edge(from, to, EdgeCondition::OnSuccess)
    }

    /// Adds a dependency edge with an explicit [`EdgeCondition`].
    pub fn add_conditional_edge(
        &mut self,
        from: impl Into<TaskId>,
        to: impl Into<TaskId>,
        condition: EdgeCondition,
    ) -> EngineResult<()> {
        let from_id = from.into();
        let to_id = to.into();
        if !self.nodes.contains_key(&from_id) {
            return Err(EngineError::NotFound(format!(
                "source DAG node '{from_id}' does not exist"
            )));
        }
        if !self.nodes.contains_key(&to_id) {
            return Err(EngineError::NotFound(format!(
                "target DAG node '{to_id}' does not exist"
            )));
        }
        if from_id == to_id {
            return Err(EngineError::CycleDetected(vec![
                from_id.0.clone(),
                to_id.0.clone(),
            ]));
        }
        self.edges.push(DagEdge {
            from: from_id,
            to: to_id,
            condition,
        });
        Ok(())
    }

    /// Returns a reference to all nodes keyed by [`TaskId`].
    pub fn nodes(&self) -> &BTreeMap<TaskId, DagNode> {
        &self.nodes
    }

    /// Returns all edges in insertion order.
    pub fn edges(&self) -> &[DagEdge] {
        &self.edges
    }

    /// Computes a deterministic topological ordering via Kahn's algorithm.
    ///
    /// Returns [`EngineError::CycleDetected`] with the cycle path if the graph contains a cycle.
    pub fn topological_sort(&self) -> EngineResult<Vec<TaskId>> {
        let mut in_degree: BTreeMap<TaskId, usize> = BTreeMap::new();
        let mut adj: BTreeMap<TaskId, Vec<TaskId>> = BTreeMap::new();

        for id in self.nodes.keys() {
            in_degree.insert(id.clone(), 0);
            adj.insert(id.clone(), Vec::new());
        }

        for edge in &self.edges {
            if let Some(deg) = in_degree.get_mut(&edge.to) {
                *deg += 1;
            }
            if let Some(list) = adj.get_mut(&edge.from) {
                list.push(edge.to.clone());
            }
        }

        let mut ready: BTreeSet<TaskId> = in_degree
            .iter()
            .filter_map(|(id, &deg)| if deg == 0 { Some(id.clone()) } else { None })
            .collect();

        let mut order = Vec::with_capacity(self.nodes.len());
        while let Some(id) = ready.pop_first() {
            order.push(id.clone());
            if let Some(neighbors) = adj.get(&id) {
                for next in neighbors {
                    if let Some(deg) = in_degree.get_mut(next) {
                        *deg -= 1;
                        if *deg == 0 {
                            ready.insert(next.clone());
                        }
                    }
                }
            }
        }

        if order.len() != self.nodes.len() {
            let cycle = self.find_cycle(&adj);
            return Err(EngineError::CycleDetected(cycle));
        }

        Ok(order)
    }

    /// Validates that the DAG is non-empty and acyclic.
    pub fn validate(&self) -> EngineResult<()> {
        if self.nodes.is_empty() {
            return Err(EngineError::InvalidInput("DAG has no nodes".into()));
        }
        self.topological_sort().map(|_| ())
    }

    fn find_cycle(&self, adj: &BTreeMap<TaskId, Vec<TaskId>>) -> Vec<String> {
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum Color {
            White,
            Gray,
            Black,
        }

        let mut color: HashMap<TaskId, Color> =
            self.nodes.keys().map(|k| (k.clone(), Color::White)).collect();
        let mut stack: Vec<TaskId> = Vec::new();

        fn dfs(
            node: &TaskId,
            adj: &BTreeMap<TaskId, Vec<TaskId>>,
            color: &mut HashMap<TaskId, Color>,
            stack: &mut Vec<TaskId>,
        ) -> Option<Vec<String>> {
            color.insert(node.clone(), Color::Gray);
            stack.push(node.clone());
            if let Some(neighbors) = adj.get(node) {
                for next in neighbors {
                    match color.get(next).copied().unwrap_or(Color::White) {
                        Color::Gray => {
                            let start_idx = stack.iter().position(|x| x == next).unwrap_or(0);
                            let mut cycle: Vec<String> =
                                stack[start_idx..].iter().map(|t| t.0.clone()).collect();
                            cycle.push(next.0.clone());
                            return Some(cycle);
                        }
                        Color::White => {
                            if let Some(cycle) = dfs(next, adj, color, stack) {
                                return Some(cycle);
                            }
                        }
                        Color::Black => {}
                    }
                }
            }
            stack.pop();
            color.insert(node.clone(), Color::Black);
            None
        }

        for id in self.nodes.keys() {
            if color.get(id) == Some(&Color::White) {
                if let Some(cycle) = dfs(id, adj, &mut color, &mut stack) {
                    return cycle;
                }
            }
        }
        Vec::new()
    }
}

/// Recorded execution event for a single task attempt.
#[derive(Debug, Clone)]
pub struct TraceEvent {
    /// Task identifier.
    pub task_id: TaskId,
    /// Status after this attempt or state transition.
    pub status: ExecutionStatus,
    /// 1-based attempt index (0 when skipped).
    pub attempt: u32,
    /// Start timestamp in milliseconds since Unix epoch.
    pub start_ms: u64,
    /// End timestamp in milliseconds since Unix epoch.
    pub end_ms: u64,
    /// Duration of this attempt in milliseconds.
    pub duration_ms: u64,
    /// Worker thread index that executed the attempt.
    pub worker_id: usize,
    /// Optional error message when the attempt failed.
    pub error: Option<String>,
}

/// Complete report returned after executing a [`DagGraph`].
#[derive(Debug, Clone)]
pub struct DagExecutionReport {
    /// `true` if no task ended in `ExecutionStatus::Failed`.
    pub succeeded: bool,
    /// Output [`Value`] produced by each succeeded task, keyed by task ID string.
    pub outputs: BTreeMap<String, Value>,
    /// Final [`ExecutionStatus`] of every task in the graph.
    pub statuses: BTreeMap<String, ExecutionStatus>,
    /// Chronological trace of task execution events.
    pub trace: Vec<TraceEvent>,
    /// Total wall-clock duration of the DAG run in milliseconds.
    pub total_duration_ms: u64,
}

struct SchedulerState {
    statuses: BTreeMap<TaskId, ExecutionStatus>,
    outputs: BTreeMap<TaskId, Value>,
    ready_queue: VecDeque<TaskId>,
    trace: Vec<TraceEvent>,
    completed_count: usize,
    total_nodes: usize,
}

/// Parallel thread-pool executor for [`DagGraph`] workloads.
#[derive(Debug, Clone)]
pub struct DagScheduler {
    /// Maximum number of concurrent worker threads.
    pub max_workers: usize,
}

impl Default for DagScheduler {
    fn default() -> Self {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        Self {
            max_workers: cores.max(1),
        }
    }
}

impl DagScheduler {
    /// Creates a new [`DagScheduler`] with `max_workers` threads (minimum 1).
    pub fn new(max_workers: usize) -> Self {
        Self {
            max_workers: max_workers.max(1),
        }
    }

    /// Validates and executes `graph` in parallel respecting dependencies and retry policies.
    pub fn execute(&self, graph: &DagGraph) -> EngineResult<DagExecutionReport> {
        let topo_order = graph.topological_sort()?;
        let start_wall = Instant::now();

        let mut incoming: BTreeMap<TaskId, Vec<&DagEdge>> = BTreeMap::new();
        let mut outgoing: BTreeMap<TaskId, Vec<&DagEdge>> = BTreeMap::new();
        for id in &topo_order {
            incoming.insert(id.clone(), Vec::new());
            outgoing.insert(id.clone(), Vec::new());
        }
        for edge in graph.edges() {
            if let Some(list) = incoming.get_mut(&edge.to) {
                list.push(edge);
            }
            if let Some(list) = outgoing.get_mut(&edge.from) {
                list.push(edge);
            }
        }

        let mut initial_statuses = BTreeMap::new();
        let mut initial_ready = VecDeque::new();
        for id in &topo_order {
            initial_statuses.insert(id.clone(), ExecutionStatus::Pending);
            if incoming[id].is_empty() {
                initial_ready.push_back(id.clone());
            }
        }

        let state = Mutex::new(SchedulerState {
            statuses: initial_statuses,
            outputs: BTreeMap::new(),
            ready_queue: initial_ready,
            trace: Vec::new(),
            completed_count: 0,
            total_nodes: topo_order.len(),
        });
        let cvar = Condvar::new();

        let worker_count = self.max_workers.min(topo_order.len()).max(1);
        std::thread::scope(|scope| {
            for worker_id in 0..worker_count {
                let state_ref = &state;
                let cvar_ref = &cvar;
                let incoming_ref = &incoming;
                let outgoing_ref = &outgoing;
                scope.spawn(move || loop {
                    let next_task: Option<(TaskId, BTreeMap<String, Value>)> = {
                        let mut guard = state_ref.lock().unwrap();
                        loop {
                            if guard.completed_count >= guard.total_nodes {
                                return;
                            }
                            if let Some(task_id) = guard.ready_queue.pop_front() {
                                guard
                                    .statuses
                                    .insert(task_id.clone(), ExecutionStatus::Running);
                                let mut inputs = BTreeMap::new();
                                for edge in &incoming_ref[&task_id] {
                                    if let Some(val) = guard.outputs.get(&edge.from) {
                                        inputs.insert(edge.from.0.clone(), val.clone());
                                    }
                                }
                                break Some((task_id, inputs));
                            }
                            guard = cvar_ref.wait(guard).unwrap();
                        }
                    };

                    let Some((task_id, inputs)) = next_task else {
                        return;
                    };

                    let node = &graph.nodes()[&task_id];
                    let (final_status, output_val, events) =
                        run_node_with_retries(node, inputs, worker_id);

                    let mut guard = state_ref.lock().unwrap();
                    guard.trace.extend(events);
                    guard.statuses.insert(task_id.clone(), final_status);
                    if let Some(val) = output_val {
                        guard.outputs.insert(task_id.clone(), val);
                    }
                    guard.completed_count += 1;

                    // Evaluate downstream dependents in topological cascade.
                    let mut check_queue: VecDeque<TaskId> = outgoing_ref[&task_id]
                        .iter()
                        .map(|e| e.to.clone())
                        .collect();
                    let mut visited_check = HashSet::new();
                    while let Some(dep_id) = check_queue.pop_front() {
                        if !visited_check.insert(dep_id.clone()) {
                            continue;
                        }
                        if guard.statuses.get(&dep_id) != Some(&ExecutionStatus::Pending) {
                            continue;
                        }
                        let edges_in = &incoming_ref[&dep_id];
                        let all_terminal = edges_in
                            .iter()
                            .all(|e| guard.statuses[&e.from].is_terminal());
                        if !all_terminal {
                            continue;
                        }
                        let should_run = edges_in.iter().all(|e| {
                            let src_status = &guard.statuses[&e.from];
                            match (e.condition, src_status) {
                                (EdgeCondition::Always, ExecutionStatus::Succeeded)
                                | (EdgeCondition::Always, ExecutionStatus::Failed(_)) => true,
                                (EdgeCondition::OnSuccess, ExecutionStatus::Succeeded) => true,
                                (EdgeCondition::OnFailure, ExecutionStatus::Failed(_)) => true,
                                _ => false,
                            }
                        });
                        if should_run {
                            guard.ready_queue.push_back(dep_id);
                        } else {
                            let now = current_timestamp_ms();
                            guard
                                .statuses
                                .insert(dep_id.clone(), ExecutionStatus::Skipped);
                            guard.trace.push(TraceEvent {
                                task_id: dep_id.clone(),
                                status: ExecutionStatus::Skipped,
                                attempt: 0,
                                start_ms: now,
                                end_ms: now,
                                duration_ms: 0,
                                worker_id,
                                error: None,
                            });
                            guard.completed_count += 1;
                            for next_edge in &outgoing_ref[&dep_id] {
                                check_queue.push_back(next_edge.to.clone());
                            }
                        }
                    }

                    cvar_ref.notify_all();
                });
            }
        });

        let final_state = state.into_inner().unwrap();
        let succeeded = final_state
            .statuses
            .values()
            .all(|s| !matches!(s, ExecutionStatus::Failed(_)));

        let outputs = final_state
            .outputs
            .into_iter()
            .map(|(k, v)| (k.0, v))
            .collect();
        let statuses = final_state
            .statuses
            .into_iter()
            .map(|(k, v)| (k.0, v))
            .collect();

        Ok(DagExecutionReport {
            succeeded,
            outputs,
            statuses,
            trace: final_state.trace,
            total_duration_ms: start_wall.elapsed().as_millis() as u64,
        })
    }
}

fn run_node_with_retries(
    node: &DagNode,
    inputs: BTreeMap<String, Value>,
    worker_id: usize,
) -> (ExecutionStatus, Option<Value>, Vec<TraceEvent>) {
    let max_attempts = node.retry_policy.max_attempts.max(1);
    let mut events = Vec::new();

    for attempt in 1..=max_attempts {
        let start_ms = current_timestamp_ms();
        let timer = Instant::now();
        let ctx = TaskContext {
            task_id: node.id.clone(),
            attempt,
            inputs: inputs.clone(),
            params: node.params.clone(),
        };

        let result = match &node.handler {
            Some(handler) => handler(&ctx),
            None => Ok(Value::Object(node.params.clone())),
        };

        let duration_ms = timer.elapsed().as_millis() as u64;
        let end_ms = current_timestamp_ms();

        match result {
            Ok(val) => {
                events.push(TraceEvent {
                    task_id: node.id.clone(),
                    status: ExecutionStatus::Succeeded,
                    attempt,
                    start_ms,
                    end_ms,
                    duration_ms,
                    worker_id,
                    error: None,
                });
                return (ExecutionStatus::Succeeded, Some(val), events);
            }
            Err(err) => {
                let err_msg = err.to_string();
                let is_last = attempt == max_attempts;
                let status = if is_last {
                    ExecutionStatus::Failed(err_msg.clone())
                } else {
                    ExecutionStatus::Retrying {
                        attempt,
                        max_attempts,
                    }
                };
                events.push(TraceEvent {
                    task_id: node.id.clone(),
                    status: status.clone(),
                    attempt,
                    start_ms,
                    end_ms,
                    duration_ms,
                    worker_id,
                    error: Some(err_msg.clone()),
                });
                if is_last {
                    return (ExecutionStatus::Failed(err_msg), None, events);
                }
                let delay = node.retry_policy.delay_for_retry(attempt);
                if !delay.is_zero() {
                    std::thread::sleep(delay);
                }
            }
        }
    }

    unreachable!("max_attempts is at least 1")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    #[test]
    fn kahn_topological_sort_and_cycle_detection() {
        let mut g = DagGraph::new();
        g.add_node(DagNode::new("a", "A")).unwrap();
        g.add_node(DagNode::new("b", "B")).unwrap();
        g.add_node(DagNode::new("c", "C")).unwrap();
        g.add_edge("a", "b").unwrap();
        g.add_edge("b", "c").unwrap();
        let order = g.topological_sort().unwrap();
        assert_eq!(
            order,
            vec![TaskId::from("a"), TaskId::from("b"), TaskId::from("c")]
        );

        g.add_edge("c", "a").unwrap();
        let err = g.topological_sort().unwrap_err();
        assert!(matches!(err, EngineError::CycleDetected(ref c) if c.len() >= 3));
    }

    #[test]
    fn parallel_execution_with_retries_and_conditional_skip() {
        let attempts = Arc::new(AtomicU32::new(0));
        let attempts_clone = Arc::clone(&attempts);

        let mut g = DagGraph::new();
        g.add_node(DagNode::new("extract", "Extract").with_handler(|_| Ok(Value::Int(10))))
            .unwrap();
        g.add_node(
            DagNode::new("flaky", "Flaky")
                .with_retry_policy(RetryPolicy::with_retries(3, 1))
                .with_handler(move |ctx| {
                    let n = attempts_clone.fetch_add(1, Ordering::SeqCst);
                    if n < 1 {
                        Err(EngineError::ExecutionFailed {
                            task_id: ctx.task_id.0.clone(),
                            message: "transient".into(),
                        })
                    } else {
                        let v = ctx.inputs.get("extract").and_then(|v| v.as_i64()).unwrap();
                        Ok(Value::Int(v * 2))
                    }
                }),
        )
        .unwrap();
        g.add_node(DagNode::new("on_fail", "Alert").with_handler(|_| Ok(Value::Bool(true))))
            .unwrap();

        g.add_edge("extract", "flaky").unwrap();
        g.add_conditional_edge("flaky", "on_fail", EdgeCondition::OnFailure)
            .unwrap();

        let scheduler = DagScheduler::new(4);
        let report = scheduler.execute(&g).unwrap();
        assert!(report.succeeded);
        assert_eq!(report.outputs.get("flaky"), Some(&Value::Int(20)));
        assert_eq!(report.statuses.get("on_fail"), Some(&ExecutionStatus::Skipped));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }
}
