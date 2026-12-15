use std::collections::HashMap;

use core::{
    errors::{Error, GraphError},
    execution::store::{NodeRun, RunConfig, Task},
    graph::{DraftGraphStore, domain::dag::DAG},
    scheduler::{
        JobDispatcher, JobScheduler,
        domain::Agent,
        store::{Job, NodeConfig, Status},
    },
};
use jiff::Timestamp;
use serde_json::json;
use toasty::Json;
use uuid::Uuid;

#[test]
fn dispatch_pins_the_selected_resources_and_lease() {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        return;
    };
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(check_dispatch(&url))
        .unwrap();
}

async fn check_dispatch(url: &str) -> Result<(), Error> {
    let mut db = toasty::Db::builder()
        .models(core::models())
        .connect(url)
        .await?;
    let mut tx = db.transaction().await?;
    let graph_id = Uuid::new_v4();
    let node_id = Uuid::new_v4();
    let assert_invalid_settings = |error: Error, version, expected: &str| {
        let Error::Graph {
            graph_id: graph,
            version: actual_version,
            kind:
                GraphError::InvalidSettings {
                    node_id: node,
                    reason,
                },
        } = error
        else {
            panic!("unexpected dispatch error: {error}");
        };
        assert_eq!(
            (graph, actual_version, node),
            (graph_id, Some(version), node_id)
        );
        assert!(reason.contains(expected), "unexpected reason: {reason}");
    };
    let base = json!({
        "image": "worker",
        "command": ["run"],
        "env": ["MODE=batch"],
        "custom": {"preserved": true},
        "timeout": "500ms",
        "cpu_cores": 2,
        "memory_bytes": 8589934592_u64
    });
    let graph: DAG = serde_json::from_value(json!({
        "id": graph_id, "name": "test", "version": 0, "edges": [],
        "nodes": [{
            "id": node_id, "name": "work", "node_type": "docker",
            "inputs": [], "outputs": [],
            "settings": {
                "config": base,
                "overrides": {"gpu": {
                    "annotation_match": "annotations.mode == 'gpu'",
                    "command": ["run", "--gpu"],
                    "timeout": "2s",
                    "cpu_cores": 4,
                    "gpu_memory_bytes": 4294967296_u64
                }}
            }
        }]
    }))?;
    tx.write(&graph, "test").await?;
    tx.publish(graph_id, "test").await?;

    let now = Timestamp::now();
    let mut previous_profile = None;
    for gpu in [false, true] {
        let run_id = Uuid::new_v4();
        let data_id = Uuid::new_v4();
        if gpu {
            RunConfig::create()
                .uuid(Uuid::new_v4())
                .run_id(Some(run_id))
                .annotation(Json(HashMap::from([("mode".into(), "gpu".into())])))
                .created_at(now)
                .updated_at(now)
                .created_by("test")
                .updated_by("test")
                .exec(&mut tx)
                .await?;
        }
        let node = NodeRun::create()
            .uuid(Uuid::new_v4())
            .run_id(run_id)
            .data_id(data_id)
            .graph_id(graph_id)
            .node_id(node_id)
            .version(1)
            .revision(0)
            .status("Ready")
            .created_at(now)
            .updated_at(now)
            .exec(&mut tx)
            .await?;
        let task = Task::create()
            .id(Uuid::new_v4())
            .node_run_id(node.id)
            .data_id(data_id)
            .graph_id(graph_id)
            .node_id(node_id)
            .created_at(now)
            .exec(&mut tx)
            .await?;
        tx.dispatch(task.clone()).await?;
        let job = Job::filter_by_task_id(task.id).one().exec(&mut tx).await?;
        assert_eq!(job.priority, 0);
        assert!(!job.profile_id.is_nil());
        assert_ne!(previous_profile, Some(job.profile_id));
        previous_profile = Some(job.profile_id);
        assert_eq!(job.status, Status::Scheduled);
        assert_eq!(job.expired_at, None);
        assert_eq!(job.required_memory_bytes, 8589934592);
        assert_eq!(job.config["image"], "worker");
        assert_eq!(job.config["custom"], base["custom"]);
        if gpu {
            assert_eq!(job.config["command"], json!(["run", "--gpu"]));
            assert_eq!(job.required_cpu_cores, 4);
            assert_eq!(job.required_gpu_memory_bytes, 4294967296);
            assert_eq!(job.lease_ms, 2000);
        } else {
            assert_eq!(job.config, base);
            assert_eq!(job.required_cpu_cores, 2);
            assert_eq!(job.required_gpu_memory_bytes, 0);
            assert_eq!(job.lease_ms, 500);
        }

        // A new task with the same requirements must resolve the same profile.
        let next = Task::create()
            .id(Uuid::new_v4())
            .node_run_id(node.id)
            .data_id(data_id)
            .graph_id(graph_id)
            .node_id(node_id)
            .exec(&mut tx)
            .await?;
        let next_id = next.id;
        tx.dispatch(next).await?;
        let agent = Agent {
            id: Uuid::new_v4(),
            cpu_cores: job.required_cpu_cores,
            memory_bytes: job.required_memory_bytes,
            gpu_memory_bytes: job.required_gpu_memory_bytes,
            gpu_devices: vec![],
            active_jobs: vec![],
            first_seen_at: now,
            last_seen_at: now,
        };
        Job::filter_by_task_id(next_id)
            .update()
            .priority(7)
            .status(Status::Polled)
            .agent_id(Some(agent.id))
            .expired_at(Some(
                now.checked_add(std::time::Duration::from_secs(60)).unwrap(),
            ))
            .exec(&mut tx)
            .await?;
        let other = Job::filter_by_task_id(next_id)
            .include(Job::fields().profile())
            .one()
            .exec(&mut tx)
            .await?;
        assert_eq!(other.priority, 7);
        assert_eq!(other.profile_id, job.profile_id);
        let profile = other.profile.get();
        assert_eq!(profile.uuid, job.profile_id);
        assert_eq!(profile.cpu_cores, job.required_cpu_cores);
        assert_eq!(profile.memory_bytes, job.required_memory_bytes);
        assert_eq!(profile.gpu_memory_bytes, job.required_gpu_memory_bytes);
        let recovered = tx.reclaim(&agent).await?;
        assert_eq!(recovered[&other.uuid].job.profile_id, job.profile_id);
        assert_eq!(recovered[&other.uuid].job.priority, 7);

        let name = if gpu { "gpu" } else { "default" };
        let mut malformed = job.config.clone();
        malformed["command"] = json!("run");
        NodeConfig::filter_by_node_id_and_version_and_name(node_id, 1, name)
            .update()
            .config(malformed)
            .exec(&mut tx)
            .await?;
        assert_invalid_settings(tx.dispatch(task.clone()).await.unwrap_err(), 1, "sequence");
        for (lease, reason) in [
            (None, "missing lease"),
            (Some(0), "invalid lease of 0 ms"),
            (Some(i64::MAX as u64), "invalid lease"),
        ] {
            NodeConfig::filter_by_node_id_and_version_and_name(node_id, 1, name)
                .update()
                .config(job.config.clone())
                .lease(lease)
                .exec(&mut tx)
                .await?;
            assert_invalid_settings(tx.dispatch(task.clone()).await.unwrap_err(), 1, reason);
        }
        NodeConfig::filter_by_node_id_and_version_and_name(node_id, 1, name)
            .update()
            .lease(Some(1000))
            .config(json!({
                "image": "worker",
                "cpu_cores": 1,
                "resource": {"memory_bytes": 4096}
            }))
            .exec(&mut tx)
            .await?;
        assert_invalid_settings(
            tx.dispatch(task.clone()).await.unwrap_err(),
            1,
            "memory_bytes",
        );
        // No settings have been published for version 2.
        NodeRun::filter_by_id(node.id)
            .update()
            .version(2)
            .exec(&mut tx)
            .await?;
        assert_invalid_settings(
            tx.dispatch(task.clone()).await.unwrap_err(),
            2,
            "no matching or default configuration",
        );
        assert_eq!(
            Job::filter_by_task_id(task.id).one().exec(&mut tx).await?,
            job
        );
    }
    tx.rollback().await?;
    Ok(())
}
