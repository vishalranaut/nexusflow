use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nexusflow_engine::dag::{
    DagGraph, DagNode, DagScheduler, EdgeCondition, RetryPolicy,
};
use nexusflow_engine::types::{EngineError, ExecutionStatus, TaskId, Value};

#[test]
fn diamond_dag_parallel_execution_and_trace() {
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));

    let mut g = DagGraph::new();
    g.add_node(DagNode::new("root", "Root").with_handler(|_| Ok(Value::Int(5))))
        .unwrap();

    for branch in ["left", "right"] {
        let a = Arc::clone(&active);
        let p = Arc::clone(&peak);
        g.add_node(DagNode::new(branch, branch).with_handler(move |ctx| {
            let cur = a.fetch_add(1, Ordering::SeqCst) + 1;
            p.fetch_max(cur, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(25));
            a.fetch_sub(1, Ordering::SeqCst);
            let base = ctx.inputs.get("root").and_then(|v| v.as_i64()).unwrap();
            Ok(Value::Int(base * 10))
        }))
        .unwrap();
        g.add_edge("root", branch).unwrap();
    }

    g.add_node(DagNode::new("join", "Join").with_handler(|ctx| {
        let l = ctx.inputs.get("left").and_then(|v| v.as_i64()).unwrap();
        let r = ctx.inputs.get("right").and_then(|v| v.as_i64()).unwrap();
        Ok(Value::Int(l + r))
    }))
    .unwrap();
    g.add_edge("left", "join").unwrap();
    g.add_edge("right", "join").unwrap();

    let scheduler = DagScheduler::new(4);
    let report = scheduler.execute(&g).unwrap();
    assert!(report.succeeded);
    assert_eq!(report.outputs.get("join"), Some(&Value::Int(100)));
    assert_eq!(report.statuses.len(), 4);
    assert!(report.trace.len() >= 4);
    assert_eq!(peak.load(Ordering::SeqCst), 2);
}

#[test]
fn dag_cycle_detection_and_self_loop() {
    let mut g = DagGraph::new();
    g.add_node(DagNode::new("n1", "N1")).unwrap();
    g.add_node(DagNode::new("n2", "N2")).unwrap();
    g.add_node(DagNode::new("n3", "N3")).unwrap();

    assert!(matches!(
        g.add_edge("n1", "n1"),
        Err(EngineError::CycleDetected(_))
    ));

    g.add_edge("n1", "n2").unwrap();
    g.add_edge("n2", "n3").unwrap();
    g.add_edge("n3", "n1").unwrap();

    let err = g.validate().unwrap_err();
    match err {
        EngineError::CycleDetected(cycle) => {
            assert!(cycle.len() >= 4);
            assert_eq!(cycle.first(), cycle.last());
        }
        other => panic!("expected CycleDetected, got {other:?}"),
    }
}

#[test]
fn dag_failure_triggers_on_failure_and_skips_on_success() {
    let mut g = DagGraph::new();
    g.add_node(
        DagNode::new("step1", "FailingStep")
            .with_retry_policy(RetryPolicy::with_retries(2, 1))
            .with_handler(|ctx| {
                Err(EngineError::ExecutionFailed {
                    task_id: ctx.task_id.0.clone(),
                    message: "permanent failure".into(),
                })
            }),
    )
    .unwrap();

    g.add_node(DagNode::new("happy_path", "Happy").with_handler(|_| Ok(Value::Bool(true))))
        .unwrap();
    g.add_node(DagNode::new("recovery", "Recover").with_handler(|_| Ok(Value::Str("recovered".into()))))
        .unwrap();
    g.add_node(DagNode::new("cleanup", "Cleanup").with_handler(|_| Ok(Value::Str("done".into()))))
        .unwrap();

    g.add_conditional_edge("step1", "happy_path", EdgeCondition::OnSuccess)
        .unwrap();
    g.add_conditional_edge("step1", "recovery", EdgeCondition::OnFailure)
        .unwrap();
    g.add_conditional_edge("step1", "cleanup", EdgeCondition::Always)
        .unwrap();

    let report = DagScheduler::new(2).execute(&g).unwrap();
    assert!(!report.succeeded);
    assert!(matches!(
        report.statuses.get("step1"),
        Some(ExecutionStatus::Failed(_))
    ));
    assert_eq!(
        report.statuses.get("happy_path"),
        Some(&ExecutionStatus::Skipped)
    );
    assert_eq!(
        report.statuses.get("recovery"),
        Some(&ExecutionStatus::Succeeded)
    );
    assert_eq!(
        report.statuses.get("cleanup"),
        Some(&ExecutionStatus::Succeeded)
    );
    assert_eq!(
        report.outputs.get("recovery"),
        Some(&Value::Str("recovered".into()))
    );
}

#[test]
fn dag_topological_sort_deterministic() {
    let mut g = DagGraph::new();
    for id in ["z", "a", "m"] {
        g.add_node(DagNode::new(id, id)).unwrap();
    }
    let order = g.topological_sort().unwrap();
    assert_eq!(
        order,
        vec![TaskId::from("a"), TaskId::from("m"), TaskId::from("z")]
    );
}
