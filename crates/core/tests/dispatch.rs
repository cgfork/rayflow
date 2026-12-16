use std::{collections::HashMap, time::Duration};

use core::{
    Lock,
    errors::{Error, GraphError},
    execution::db::{NodeRun, RunConfig, Task},
    graph::{DraftGraphStore, domain::dag::DAG},
    scheduler::{
        JobDispatcher, JobScheduler,
        db::{GpuDevice, Job, NodeConfig, Status},
        domain::Agent,
    },
    toastyext::SelectForUpdateExt,
};
use jiff::Timestamp;
use serde_json::json;
use toasty::Json;
use uuid::Uuid;

const GIB: u64 = 1 << 30;

#[test]
fn dispatch_and_schedule_with_resource_specs() {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        return;
    };
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            check_dispatch(&url).await?;
            check_claim_skips_locked_jobs(&url).await
        })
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
        "cpu_millicores": 200,
        "memory_bytes": 4 * GIB + 1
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
                    "cpu_millicores": 900,
                    "gpu_memory_bytes": 15 * GIB
                }}
            }
        }]
    }))?;
    tx.write(&graph, "test").await?;
    tx.publish(graph_id, "test").await?;

    let now = Timestamp::now();
    for gpu in [false, true] {
        let name = if gpu { "gpu" } else { "default" };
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
        assert_eq!(job.status, Status::Scheduled);
        assert_eq!(job.expired_at, None);
        assert_eq!(job.required_memory_bytes, 4 * GIB + 1);
        assert_eq!(job.config["image"], "worker");
        assert_eq!(job.config["custom"], base["custom"]);
        if gpu {
            assert_eq!(job.spec, "1c5g1x16gv");
            assert_eq!(job.config["command"], json!(["run", "--gpu"]));
            assert_eq!(job.required_cpu_millicores, 900);
            assert_eq!(job.required_gpu_memory_bytes, 15 * GIB);
            assert_eq!(job.lease_ms, 2000);
        } else {
            assert_eq!(job.spec, "0.25c5g");
            assert_eq!(job.config, base);
            assert_eq!(job.required_cpu_millicores, 200);
            assert_eq!(job.required_gpu_memory_bytes, 0);
            assert_eq!(job.lease_ms, 500);
        }

        // Different requests in the same tiers are scheduled from the same bucket.
        let mut next_config = job.config.clone();
        let next_cpu = job.required_cpu_millicores + 25;
        let next_memory = job.required_memory_bytes + 1;
        let next_gpu_memory = if gpu {
            job.required_gpu_memory_bytes + 1
        } else {
            0
        };
        next_config["cpu_millicores"] = json!(next_cpu);
        next_config["memory_bytes"] = json!(next_memory);
        if gpu {
            next_config["gpu_memory_bytes"] = json!(next_gpu_memory);
        }
        NodeConfig::filter_by_node_id_and_version_and_name(node_id, 1, name)
            .update()
            .config(next_config.clone())
            .exec(&mut tx)
            .await?;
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
            cpu_cores: 1,
            memory_bytes: 5 * GIB,
            gpu_memory_bytes: if gpu { 16 * GIB + next_gpu_memory } else { 0 },
            gpu_devices: if gpu {
                vec![
                    GpuDevice {
                        cdi_device: "test/gpu=small".into(),
                        memory_bytes: next_gpu_memory,
                    },
                    GpuDevice {
                        cdi_device: "test/gpu=large".into(),
                        memory_bytes: 16 * GIB,
                    },
                ]
            } else {
                vec![]
            },
            active_jobs: vec![],
            first_seen_at: now,
            last_seen_at: now,
        };
        Job::filter_by_task_id(next_id)
            .update()
            .priority(7)
            .exec(&mut tx)
            .await?;
        let assignments = tx.schedule(&agent).await?.collect::<Vec<_>>();
        assert_eq!(assignments.len(), 1);
        let assigned = &assignments[0].job;
        assert_eq!(assigned.task_id, next_id);
        assert_eq!(assigned.status, Status::Polled);
        assert_eq!(assigned.config.as_ref(), Some(&next_config));
        assert_eq!(assigned.spec, job.spec);
        assert_eq!(
            assigned.assigned_gpu_cde_device.as_deref(),
            gpu.then_some("test/gpu=small")
        );
        assert_eq!(assigned.required_cpu_millicores, next_cpu);
        assert_eq!(assigned.required_memory_bytes, next_memory);
        assert_eq!(assigned.required_gpu_memory_bytes, next_gpu_memory);
        let mut full_agent = agent.clone();
        full_agent.active_jobs.push(assigned.clone());
        let (cpu, memory, gpu_memory, devices) = full_agent.available_resources();
        assert_eq!(cpu, 1000 - next_cpu);
        assert_eq!(memory, agent.memory_bytes - next_memory);
        assert_eq!(gpu_memory, agent.gpu_memory_bytes - next_gpu_memory);
        if gpu {
            assert_eq!(devices[0].memory_bytes, 0);
            assert_eq!(devices[1].memory_bytes, 16 * GIB);
        }
        assert!(tx.schedule(&full_agent).await?.next().is_none());
        let other = Job::filter_by_task_id(next_id).one().exec(&mut tx).await?;
        assert_eq!(other.priority, 7);
        assert_eq!(other.spec, job.spec);
        assert_eq!(other.required_cpu_millicores, next_cpu);
        assert_eq!(other.required_memory_bytes, next_memory);
        assert_eq!(other.required_gpu_memory_bytes, next_gpu_memory);
        assert_eq!(other.agent_id, Some(agent.id));
        assert_eq!(other.expired_at, assigned.expired_at);
        assert_eq!(
            other.expired_at.unwrap().as_millisecond() - other.polled_at.unwrap().as_millisecond(),
            job.lease_ms as i64,
        );
        let recovered = tx.reclaim(&agent).await?;
        assert_eq!(recovered[&other.uuid].job.spec, job.spec);
        assert_eq!(recovered[&other.uuid].job.priority, 7);

        if gpu {
            let mut split_gpu_agent = agent.clone();
            split_gpu_agent.id = Uuid::new_v4();
            split_gpu_agent.gpu_memory_bytes = 16 * GIB;
            split_gpu_agent.gpu_devices = (0..2)
                .map(|number| GpuDevice {
                    cdi_device: format!("test/gpu={number}"),
                    memory_bytes: 8 * GIB,
                })
                .collect();
            Job::filter_by_task_id(task.id)
                .update()
                .priority(9)
                .exec(&mut tx)
                .await?;
            // Aggregate GPU memory is sufficient but neither device fits.
            let fallback = tx.schedule(&split_gpu_agent).await?.collect::<Vec<_>>();
            assert_eq!(fallback.len(), 1);
            assert_eq!(fallback[0].job.required_gpu_memory_bytes, 0);
            Job::filter_by_task_id(task.id)
                .update()
                .priority(0)
                .updated_at(job.updated_at)
                .exec(&mut tx)
                .await?;
        }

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
                "cpu_millicores": 1000,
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

async fn check_claim_skips_locked_jobs(url: &str) -> Result<(), Error> {
    let mut db = toasty::Db::builder()
        .models(core::models())
        .connect(url)
        .await?;
    let now = Timestamp::now();
    let mut seed = db.transaction().await?;
    let graph_id = Uuid::new_v4();
    let node_id = Uuid::new_v4();
    let data_id = Uuid::new_v4();
    let spec = "0.25c1g";
    let node = NodeRun::create()
        .uuid(Uuid::new_v4())
        .run_id(Uuid::new_v4())
        .data_id(data_id)
        .graph_id(graph_id)
        .node_id(node_id)
        .version(1)
        .revision(0)
        .status("Ready")
        .created_at(now)
        .updated_at(now)
        .exec(&mut seed)
        .await?;
    let mut expected = Vec::new();
    let mut tasks = Vec::new();
    let high_priority = 8001;
    let low_priority = 8000;
    for priority in [high_priority; 2].into_iter().chain([low_priority; 5]) {
        let task = Task::create()
            .id(Uuid::new_v4())
            .node_run_id(node.id)
            .data_id(data_id)
            .graph_id(graph_id)
            .node_id(node_id)
            .exec(&mut seed)
            .await?;
        let uuid = Uuid::new_v4();
        Job::create()
            .uuid(uuid)
            .task_id(task.id)
            .spec(spec)
            .priority(priority)
            .status(Status::Scheduled)
            .config(json!(null))
            .lease_ms(1000)
            .required_cpu_millicores(250)
            .required_memory_bytes(GIB)
            .created_at(now)
            .updated_at(now)
            .exec(&mut seed)
            .await?;
        tasks.push(task.id);
        expected.push(uuid);
    }
    seed.commit().await?;

    let agent = Agent {
        id: Uuid::new_v4(),
        cpu_cores: 1,
        memory_bytes: 8 * GIB,
        gpu_memory_bytes: 0,
        gpu_devices: vec![],
        active_jobs: vec![],
        first_seen_at: now,
        last_seen_at: now,
    };
    let mut second = db.clone();
    let mut first = db.transaction().await?;
    assert!(
        first
            .lock_one((high_priority, spec, Status::Polled))
            .await?
            .is_none()
    );
    let executor: &mut dyn toasty::Executor = &mut first;
    let first_job = executor
        .select_for_update(Job::filter_by_uuid(expected[0]).first())
        .await?;
    // Hold the oldest job lock through both scheduling passes.
    let batches = tokio::time::timeout(Duration::from_secs(5), async {
        let high = second
            .schedule(&agent)
            .await?
            .map(|job| job.id)
            .collect::<Vec<_>>();
        let other = Agent {
            id: Uuid::new_v4(),
            ..agent.clone()
        };
        let low = second
            .schedule(&other)
            .await?
            .map(|job| job.id)
            .collect::<Vec<_>>();
        Ok::<_, Error>((high, low))
    })
    .await;
    first.rollback().await?;

    let mut cleanup = db.transaction().await?;
    Job::filter(Job::fields().uuid().in_list(expected.clone()))
        .delete()
        .exec(&mut cleanup)
        .await?;
    Task::filter(Task::fields().id().in_list(tasks))
        .delete()
        .exec(&mut cleanup)
        .await?;
    NodeRun::filter_by_id(node.id)
        .delete()
        .exec(&mut cleanup)
        .await?;
    cleanup.commit().await?;

    assert_eq!(
        first_job.map(|job| (job.uuid, job.status)),
        Some((expected[0], Status::Scheduled))
    );
    let (high, low) = batches.expect("scheduling should skip the locked row")?;
    assert_eq!(high, expected[1..2]);
    assert_eq!(low, expected[2..6]);
    Ok(())
}
