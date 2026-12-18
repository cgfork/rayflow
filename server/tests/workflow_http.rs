#[path = "support/connect.rs"]
mod connect;
#[path = "support/resource_request.rs"]
mod resource_request;
mod support;

use std::time::Duration;

use autopilot::{CommandEntry, CommandResult};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use buffa::Message;
use catalog::{
    CatalogOptionalData, CatalogSystem, FileInput, FileSystem, PresignOperation, PresignedUrl,
    directory::{DIRECTORY_FORMAT, DIRECTORY_MANIFEST},
};
use rayflow_api::connect::{
    from_domain, to_domain,
    v1::{
        self, ReadGraphDraftRequest, ReadGraphDraftResponse, WriteGraphDraftRequest,
        WriteGraphDraftResponse,
    },
};
use rayflow_core::{
    execution::{
        Command,
        db::{NodeRun, Run, RunConfig, Task},
    },
    graph::{
        Input, Kind, Output,
        db::{DraftGraph as GraphDraftRecord, Graph as GraphRecord},
        domain::{dag::DAG, node::Node, settings::NodeSettings},
    },
    scheduler::{
        db::{GpuDevice, Instance, Job, NodeConfig, Status},
        domain::Job as AgentJob,
    },
};
use resource_request::request;
use serde_json::{Value, json};
use server::{App, Config, config::StorageConfig, router};
use tower::ServiceExt;
use uuid::Uuid;

async fn post(app: &Router, path: &str, body: Value, expected: StatusCode) -> Value {
    request(app, Method::POST, path, body, expected).await
}

async fn poll(app: &Router, agent_id: Uuid) -> Vec<AgentJob> {
    poll_gpu(app, agent_id, &[], &[], 8).await
}

async fn poll_one(app: &Router, agent_id: Uuid, node_id: Uuid) -> AgentJob {
    let mut jobs = poll(app, agent_id).await;
    assert_eq!(jobs.len(), 1);
    let job = jobs.pop().unwrap();
    assert_eq!(job.node_id, node_id);
    assert_eq!(job.status, Status::Polled);
    assert!(job.config.is_some());
    job
}

fn test_pilot(db: &toasty::Db) -> pilot::Pilot {
    let election = coordinator::mysql::MySqlLeaderElection::new(
        db.clone(),
        "workflow-test",
        "pilot",
        Duration::from_secs(30),
    );
    pilot::Pilot::new(election, db.clone(), 64, Duration::from_millis(1))
        .with_job_timeout_gap(Duration::ZERO)
}

async fn job_node(db: &mut toasty::Db, task_id: Uuid) -> NodeRun {
    let task = Task::get_by_id(db, task_id).await.unwrap();
    NodeRun::get_by_id(db, task.node_run_id).await.unwrap()
}

async fn read_nodes(app: &Router, run_id: Uuid) -> Vec<(NodeRun, Node)> {
    let mut response = request(
        app,
        Method::GET,
        &format!("/runs/{run_id}"),
        Value::Null,
        StatusCode::OK,
    )
    .await;
    assert_eq!(response["run"]["uuid"], json!(run_id));
    assert_eq!(response["run"]["revision"], 0);
    serde_json::from_value(response["node_runs"].take()).unwrap()
}

fn node_run(nodes: &[(NodeRun, Node)], node_id: Uuid) -> &NodeRun {
    let (run, node) = nodes.iter().find(|(_, node)| node.id == node_id).unwrap();
    assert_eq!(run.node_id, node.id);
    run
}

fn workflow() -> DAG {
    let mut nodes: Vec<_> = ["build.v2", "consume", "finish"]
        .into_iter()
        .map(|name| Node {
            id: Uuid::new_v4(),
            name: name.into(),
            node_type: "docker".into(),
            assets: vec![],
            settings: NodeSettings {
                config: json!({"image": "test", "cpu_millicores": 1000, "memory_bytes": 512, "timeout": "120000ms"}),
                overrides: Default::default(),
            },
            inputs: vec![],
            outputs: vec![],
        })
        .collect();
    nodes[0].outputs.push(Output {
        name: "result.txt".into(),
        kind: Kind::File,
    });
    nodes[0].outputs.push(Output {
        name: "report".into(),
        kind: Kind::Directory,
    });
    let producer = &nodes[0];
    nodes[1].inputs = producer
        .outputs
        .iter()
        .cloned()
        .map(|output| Input {
            node_id: producer.id,
            output,
        })
        .collect();
    DAG {
        id: Uuid::new_v4(),
        name: "server-workflow".into(),
        edges: vec![(nodes[0].id, nodes[1].id), (nodes[1].id, nodes[2].id)],
        nodes,
        ..DAG::default()
    }
}

#[tokio::test]
async fn binary_connect_round_trips_integers_at_full_precision() {
    support::with_test_database(|db| async move {
        let app = router(App::new(db.clone(), Config::default(), db));
        let mut graph = workflow();
        let graph_id = graph.id;
        let counter = u64::MAX - 2;
        graph.nodes[0].settings.config["counter"] = json!(counter);

        let write: WriteGraphDraftRequest =
            from_domain(&json!({"graph_id": graph_id, "graph": graph})).unwrap();
        let written: WriteGraphDraftResponse =
            protobuf(&app, "GraphService/WriteGraphDraft", &write).await;
        let read = ReadGraphDraftRequest {
            graph_id: graph_id.to_string(),
            ..Default::default()
        };
        let found: ReadGraphDraftResponse =
            protobuf(&app, "GraphService/ReadGraphDraft", &read).await;
        let written: DAG = to_domain(&written).unwrap();
        let found: DAG = to_domain(&found).unwrap();
        assert_eq!(found.id, graph_id);
        assert_eq!(found, written);
        assert_eq!(found.nodes[0].settings.config["counter"].as_u64(), Some(counter));

        let request = connect::request("GraphService/ReadGraphDraft")
            .body(Body::from(json!({"graphId": graph_id}).to_string()))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let output: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(output["graph"]["id"], json!(graph_id));
        assert_eq!(
            output["graph"]["nodes"][0]["settings"]["config"]["object"]["fields"]["counter"]
                ["unsignedInteger"],
            counter.to_string(),
        );
    })
    .await;
}

async fn protobuf<T: Message>(app: &Router, procedure: &str, message: &impl Message) -> T {
    let response = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/rayflow.v1.{procedure}"))
                .header(header::CONTENT_TYPE, "application/proto")
                .header("connect-protocol-version", "1")
                .body(Body::from(message.encode_to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, 1024 * 1024).await.unwrap();
    assert_eq!(
        parts.status,
        StatusCode::OK,
        "{procedure}: {}",
        String::from_utf8_lossy(&bytes)
    );
    assert_eq!(parts.headers[header::CONTENT_TYPE], "application/proto");
    T::decode_from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn connect_applies_protocol_version_and_deadline() {
    support::with_test_database(|db| async move {
        let app = router(App::new(db.clone(), Config::default(), db));
        let (_, error) = connect::call(
            &app,
            Request::post("/api/v1/rayflow.v1.GraphService/ListGraphs")
                .header(header::CONTENT_TYPE, "application/json")
                .header("connect-protocol-version", "2")
                .body(Body::from("{}"))
                .unwrap(),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(error["code"], "invalid_argument");

        let (_, error) = connect::call(
            &app,
            connect::request("JobService/PollJobs")
                .header("connect-timeout-ms", "20")
                .body(Body::from(
                    json!({
                        "agentId": Uuid::new_v4(),
                        "batch": 1,
                        "resources": {"cpuCores": 1, "memoryBytes": "4096"},
                        "waitMs": "500",
                    })
                    .to_string(),
                ))
                .unwrap(),
            StatusCode::GATEWAY_TIMEOUT,
        )
        .await;
        assert_eq!(error["code"], "deadline_exceeded");

        for (path, expected) in [
            ("/api/v1/graphs", StatusCode::NOT_FOUND),
            ("/api/v1/health", StatusCode::OK),
        ] {
            let response = app
                .clone()
                .oneshot(Request::get(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), expected, "{path}");
        }
    })
    .await;
}

async fn commit_artifact(
    app: &Router,
    job_id: Uuid,
    agent_id: Uuid,
    filename: &str,
    size: u64,
    format: &str,
) -> Uuid {
    let prepared = post(
        app,
        "/job/output/prepare",
        json!({"job_id": job_id, "agent_id": agent_id, "filename": filename, "size": size, "format": format}),
        StatusCode::OK,
    )
    .await;
    let catalog_uuid: Uuid = serde_json::from_value(prepared["catalog_uuid"].clone()).unwrap();
    assert_eq!(prepared["catalog"]["uuid"], json!(catalog_uuid));
    assert_eq!(prepared["catalog"]["uploaded"], false);
    assert_eq!(prepared["presigned"]["operation"], "upload");
    let commit_body = json!({"job_id": job_id, "agent_id": agent_id, "filename": filename, "catalog_uuid": catalog_uuid});
    let committed = post(
        app,
        "/job/output/commit",
        commit_body.clone(),
        StatusCode::OK,
    )
    .await;
    let file_uuid: Uuid = serde_json::from_value(committed["file_uuid"].clone()).unwrap();
    assert!(!file_uuid.is_nil());
    let catalog: catalog::model::Catalog =
        serde_json::from_value(committed["catalog"].clone()).unwrap();
    assert_eq!(catalog.uuid, catalog_uuid);
    assert!(catalog.uploaded);
    assert_eq!(catalog.size, size);
    assert_eq!(catalog.format, format);
    for field in ["id", "key", "url", "created_at"] {
        assert_eq!(committed["catalog"][field], prepared["catalog"][field]);
    }
    assert_eq!(
        post(app, "/job/output/commit", commit_body, StatusCode::OK).await,
        committed
    );
    catalog_uuid
}

fn storage_config() -> Config {
    Config {
        storage: Some(StorageConfig {
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "workflow-test".into(),
            prefix: "artifacts".into(),
            asset_import_prefix: None,
            region: "us-east-1".into(),
            access_key: "test-key".into(),
            secret_key: "test-secret".into(),
            multipart_enabled: false,
            session_token: None,
            credential_expiry: None,
            presign_ttl: Duration::from_secs(900),
        }),
        ..Config::default()
    }
}

async fn run_workflow(mut db: toasty::Db) {
    let app = router(App::new(db.clone(), storage_config(), db.clone()));
    let mut pilot = test_pilot(&db);
    let graph = workflow();
    let graph_id = graph.id;
    let producer = graph.nodes[0].id;
    let consumer = graph.nodes[1].id;
    let normal_priority = "has(annotations.priority) && annotations.priority == 'normal'";
    let mut graph = json!(graph);
    graph["nodes"][0]["settings"]["overrides"] = json!({
        "large": {
            "annotation_match": normal_priority,
            "cpu_millicores": 4000, "memory_bytes": 1024
        },
        "short": {"image": "alternate", "timeout": "5s", "annotation_match": ""}
    });
    let data_id = Uuid::new_v4();
    let owner = Uuid::new_v4();
    let other_agent = Uuid::new_v4();
    request(
        &app,
        Method::PUT,
        &format!("/graphs/{graph_id}/draft"),
        json!({"graph": graph, "actor": "workflow-test"}),
        StatusCode::OK,
    )
    .await;
    let published = post(
        &app,
        &format!("/graphs/{graph_id}/publish"),
        json!({"actor": "workflow-test"}),
        StatusCode::OK,
    )
    .await;
    let version = published["version"].as_u64().unwrap();
    let configs = NodeConfig::filter_by_node_id(producer)
        .filter(NodeConfig::fields().version().eq(version))
        .exec(&mut db)
        .await
        .unwrap();
    assert_eq!(configs.len(), 3);
    for (name, annotation_match, config, lease, cpu, memory) in [
        ("default", "", json!({"image": "test"}), 120_000, 1, 512),
        (
            "large",
            normal_priority,
            json!({"image": "test"}),
            120_000,
            4,
            1024,
        ),
        ("short", "", json!({"image": "alternate"}), 5_000, 1, 512),
    ] {
        let row = configs.iter().find(|row| row.name == name).unwrap();
        assert_eq!(row.annotation_match, annotation_match);
        assert_eq!(row.config["image"], config["image"]);
        assert_eq!(row.lease, Some(lease));
        assert_eq!(row.config["cpu_millicores"], cpu * 1000);
        assert_eq!(row.config["memory_bytes"], memory);
        assert_eq!(row.created_by, "workflow-test");
        assert_eq!(row.updated_by, "workflow-test");
    }
    let annotations = json!({"dataset": "filetest", "priority": "normal"});
    let started = post(
        &app,
        "/runs/start",
        json!({"data_id": data_id, "graph_id": graph_id, "annotations": annotations}),
        StatusCode::OK,
    )
    .await;
    let command_id: Uuid = serde_json::from_value(started["id"].clone()).unwrap();
    let entry = CommandEntry::filter_by_id(command_id)
        .get(&mut db)
        .await
        .unwrap();
    let Command::Start {
        run_config_id: Some(config_id),
        ..
    } = entry.command.0
    else {
        panic!("Start command must reference the saved config");
    };
    let config = RunConfig::filter_by_uuid(config_id)
        .get(&mut db)
        .await
        .unwrap();
    assert_eq!(config.run_id, None);
    assert_eq!(json!(config.annotation.0), annotations);

    assert_eq!(pilot.step().await.unwrap().tasks, 1);
    let initial = poll_one(&app, owner, producer).await;
    let initial_node = job_node(&mut db, initial.task_id).await;
    assert_eq!(initial.required_cpu_millicores, 4000);
    assert_eq!(initial.required_memory_bytes, 1024);
    let config = RunConfig::filter_by_run_id(initial_node.run_id)
        .get(&mut db)
        .await
        .unwrap();
    assert_eq!(config.uuid, config_id);
    assert_eq!(config.run_id, Some(initial_node.run_id));
    assert_eq!(json!(config.annotation.0), annotations);

    let rejection = post(
        &app,
        "/job/yield",
        json!({"job_id": initial.id, "agent_id": other_agent}),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(rejection["error_code"], "RAYFLOW_JOB_CONFLICT");
    assert_eq!(pilot.step().await.unwrap().events, 0);
    assert_eq!(
        node_run(&read_nodes(&app, initial_node.run_id).await, producer).status,
        "Running"
    );

    let yield_body = json!({"job_id": initial.id, "agent_id": owner});
    post(&app, "/job/yield", yield_body.clone(), StatusCode::OK).await;
    post(&app, "/job/yield", yield_body, StatusCode::OK).await;
    assert_eq!(pilot.step().await.unwrap().events, 1);
    let nodes = read_nodes(&app, initial_node.run_id).await;
    assert_eq!(nodes.len(), 1);
    assert_eq!(node_run(&nodes, producer).status, "Pending");
    assert!(poll(&app, owner).await.is_empty());

    let archived = post(
        &app,
        "/job/result/prepare",
        json!({"job_id": initial.id, "agent_id": owner, "size": 32}),
        StatusCode::OK,
    )
    .await;
    post(
        &app,
        "/job/result/commit",
        json!({"job_id": initial.id, "agent_id": owner, "catalog_uuid": archived["catalog_uuid"]}),
        StatusCode::OK,
    )
    .await;

    post(
        &app,
        "/runs/resume",
        json!({"data_id": data_id, "graph_id": graph_id, "node": producer}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(pilot.step().await.unwrap().tasks, 1);
    let resumed = poll_one(&app, owner, producer).await;
    assert_ne!(resumed.id, initial.id);
    assert_ne!(resumed.task_id, initial.task_id);
    let resumed_node = job_node(&mut db, resumed.task_id).await;
    assert_eq!(resumed_node.uuid, initial_node.uuid);
    assert_eq!(resumed.config, initial.config);
    let result = request(
        &app,
        Method::GET,
        &format!(
            "/runs/{}/node-runs/{}/artifacts/result.json",
            resumed_node.run_id, resumed_node.uuid
        ),
        Value::Null,
        StatusCode::OK,
    )
    .await;
    assert!(result.is_null());

    post(
        &app,
        "/job/output/prepare",
        json!({
            "job_id": resumed.id,
            "agent_id": owner,
            "filename": "report-other/file.txt",
            "size": 4,
            "format": "text/plain"
        }),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let catalog_uuid =
        commit_artifact(&app, resumed.id, owner, "result.txt", 4, "text/plain").await;
    let member_uuid = commit_artifact(
        &app,
        resumed.id,
        owner,
        "report/nested/file.txt",
        4,
        "text/plain",
    )
    .await;
    let manifest_uuid = commit_artifact(
        &app,
        resumed.id,
        owner,
        &format!("report/{DIRECTORY_MANIFEST}"),
        100,
        DIRECTORY_FORMAT,
    )
    .await;
    post(
        &app,
        "/job/succeed",
        json!({"job_id": resumed.id, "agent_id": owner}),
        StatusCode::OK,
    )
    .await;
    let step = pilot.step().await.unwrap();
    assert_eq!((step.events, step.commands, step.tasks), (1, 1, 1));
    let nodes = read_nodes(&app, resumed_node.run_id).await;
    assert_eq!(node_run(&nodes, producer).status, "Succeeded");
    assert_eq!(node_run(&nodes, consumer).status, "Running");

    let downstream = poll_one(&app, owner, consumer).await;
    let input = post(
        &app,
        "/job/input/presign",
        json!({"job_id": downstream.id, "agent_id": owner, "filename": "result.txt"}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(input["catalog"]["uuid"], json!(catalog_uuid));
    assert_eq!(input["catalog"]["uploaded"], true);
    assert_eq!(input["catalog"]["size"], 4);
    assert_eq!(input["presigned"]["operation"], "download");

    let browser = post(
        &app,
        &format!("/runs/{}/files/download", resumed_node.run_id),
        json!({"node_id": consumer, "file_name": "result.txt", "direction": "input"}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(browser["catalog"]["uuid"], json!(catalog_uuid));
    assert_eq!(browser["presigned"]["operation"], "download");

    let browser_directory = post(
        &app,
        &format!("/runs/{}/files/download", resumed_node.run_id),
        json!({"node_id": consumer, "file_name": "report", "direction": "input"}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(browser_directory["catalog"]["uuid"], json!(manifest_uuid));
    assert_eq!(browser_directory["presigned"]["operation"], "download");

    for (filename, expected_catalog_uuid) in [
        ("report", manifest_uuid),
        ("report/nested/file.txt", member_uuid),
    ] {
        let transfer = post(
            &app,
            "/job/input/presign",
            json!({"job_id": downstream.id, "agent_id": owner, "filename": filename}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(transfer["catalog"]["uuid"], json!(expected_catalog_uuid));
        assert_eq!(transfer["catalog"]["uploaded"], true);
        assert_eq!(transfer["presigned"]["operation"], "download");
    }

    post(
        &app,
        "/job/fail",
        json!({"job_id": downstream.id, "agent_id": owner}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(pilot.step().await.unwrap().events, 1);
    assert_eq!(pilot.step().await.unwrap().tasks, 0);
    let nodes = read_nodes(&app, resumed_node.run_id).await;
    assert_eq!(
        nodes.len(),
        2,
        "failure must leave the final node unstarted"
    );
    assert_eq!(node_run(&nodes, producer).status, "Succeeded");
    assert_eq!(node_run(&nodes, consumer).status, "Failed");
    assert!(poll(&app, owner).await.is_empty());

    let jobs = request(
        &app,
        Method::GET,
        &format!("/jobs?run_id={}", resumed_node.run_id),
        Value::Null,
        StatusCode::OK,
    )
    .await;
    let jobs = jobs["items"].as_array().unwrap();
    assert_eq!(jobs.len(), 3);
    for (job, status) in [
        (initial, "Yielded"),
        (resumed, "Succeeded"),
        (downstream, "Failed"),
    ] {
        let terminal = jobs
            .iter()
            .find(|row| row["uuid"] == json!(job.id))
            .unwrap();
        assert_eq!(terminal["status"], status);
        assert!(terminal["agent_id"].is_null());
    }
}

#[tokio::test]
async fn workflow_yields_resumes_presigns_artifacts_and_stops_at_failure() {
    support::with_test_database(run_workflow).await;
}

const GPU_MEMORY_BYTES: u64 = 256 << 20;
const GPU_0_CDI: &str = "nvidia.com/gpu=0";
const GPU_1_CDI: &str = "nvidia.com/gpu=1";

async fn start_gpu_workflows(db: &toasty::Db, modes: &[&str]) -> Router {
    let app = router(App::new(db.clone(), Config::default(), db.clone()));
    let mut pilot = test_pilot(db);
    let mut graph = workflow();
    let graph_id = graph.id;
    let node = &mut graph.nodes[0];
    node.node_type = "docker".into();
    node.settings.config["image"] = json!("example");
    node.settings.overrides.insert(
        "gpu".into(),
        json!({"annotation_match": "annotations.mode == 'gpu'", "gpu_memory_bytes": GPU_MEMORY_BYTES}),
    );
    request(
        &app,
        Method::PUT,
        &format!("/graphs/{graph_id}/draft"),
        json!({"graph": graph}),
        StatusCode::OK,
    )
    .await;
    post(
        &app,
        &format!("/graphs/{graph_id}/publish"),
        json!({}),
        StatusCode::OK,
    )
    .await;
    for mode in modes {
        post(
            &app,
            "/runs/start",
            json!({"data_id": Uuid::new_v4(), "graph_id": graph_id, "annotations": {"mode": mode}}),
            StatusCode::OK,
        )
        .await;
    }
    assert_eq!(pilot.step().await.unwrap().tasks, modes.len());
    app
}

async fn poll_gpu(
    app: &Router,
    agent_id: Uuid,
    devices: &[GpuDevice],
    active_jobs: &[Uuid],
    batch: u32,
) -> Vec<AgentJob> {
    let response: v1::PollJobsResponse = protobuf(
        app,
        "JobService/PollJobs",
        &v1::PollJobsRequest {
            agent_id: agent_id.to_string(),
            batch,
            resources: v1::ResourceCapacity {
                cpu_cores: 8,
                memory_bytes: 2147483648,
                ..Default::default()
            }
            .into(),
            gpu_devices: devices
                .iter()
                .map(|device| v1::GpuDevice {
                    cdi_device: device.cdi_device.clone(),
                    memory_bytes: device.memory_bytes,
                    ..Default::default()
                })
                .collect(),
            active_jobs: active_jobs.iter().map(Uuid::to_string).collect(),
            wait_ms: Some(0),
            ..Default::default()
        },
    )
    .await;
    response
        .jobs
        .iter()
        .map(|job| to_domain(job).unwrap())
        .collect()
}

fn gpu_device(cdi_device: &str, memory_bytes: u64) -> GpuDevice {
    GpuDevice {
        cdi_device: cdi_device.into(),
        memory_bytes,
    }
}

#[tokio::test]
async fn gpu_device_budgets_are_individual_and_inventory_is_reported() {
    support::with_test_database(|mut db| async move {
        let app = start_gpu_workflows(&db, &["gpu"]).await;
        let agent_id = Uuid::new_v4();
        let devices = [
            gpu_device(GPU_0_CDI, GPU_MEMORY_BYTES / 2),
            gpu_device(GPU_1_CDI, GPU_MEMORY_BYTES / 2),
        ];
        assert!(poll_gpu(&app, agent_id, &devices, &[], 8).await.is_empty());
        let inventory = Instance::filter_by_uuid(agent_id)
            .get(&mut db)
            .await
            .unwrap();
        assert_eq!(inventory.gpu_memory_bytes, GPU_MEMORY_BYTES);
        assert_eq!(inventory.gpu_devices.unwrap().0, devices);

        let offline_id = Uuid::new_v4();
        assert!(
            poll_gpu(&app, offline_id, &devices, &[], 8)
                .await
                .is_empty()
        );
        Instance::filter_by_uuid(offline_id)
            .update()
            .online_until(jiff::Timestamp::UNIX_EPOCH)
            .exec(&mut db)
            .await
            .unwrap();

        let mut before = None;
        for (id, online) in [(offline_id, false), (agent_id, true)] {
            let response: v1::ListAgentsResponse = protobuf(
                &app,
                "AgentService/ListAgents",
                &v1::ListAgentsRequest {
                    before,
                    limit: Some(1),
                    ..Default::default()
                },
            )
            .await;
            assert_eq!(response.items.len(), 1);
            assert_eq!(response.items[0].uuid, id.to_string());
            assert_eq!(response.items[0].online, online);
            assert_eq!(response.next_cursor.is_some(), !online);
            before = response.next_cursor;
        }
        let online: v1::ListAgentsResponse = protobuf(
            &app,
            "AgentService/ListAgents",
            &v1::ListAgentsRequest {
                online: Some(true),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(online.items.len(), 1);
        assert_eq!(online.items[0].uuid, agent_id.to_string());
    })
    .await;
}

#[tokio::test]
async fn gpu_jobs_respect_the_batch_limit_and_redeliver_on_the_assigned_device() {
    support::with_test_database(|mut db| async move {
        let app = start_gpu_workflows(&db, &["gpu", "gpu", "gpu"]).await;
        let newest = Job::all()
            .order_by(Job::fields().id().desc())
            .first()
            .exec(&mut db)
            .await
            .unwrap()
            .unwrap();
        Job::filter_by_id(newest.id)
            .update()
            .priority(10)
            .exec(&mut db)
            .await
            .unwrap();
        let agent_id = Uuid::new_v4();
        let devices = [
            gpu_device(GPU_0_CDI, GPU_MEMORY_BYTES),
            gpu_device(GPU_1_CDI, GPU_MEMORY_BYTES),
        ];
        let mut response = poll_gpu(&app, agent_id, &devices, &[], 1).await;
        assert_eq!(response.len(), 1);
        let first = response.pop().unwrap();
        assert_eq!(first.id, newest.uuid);
        assert_eq!(first.priority, 10);
        assert_eq!(first.required_gpu_memory_bytes, GPU_MEMORY_BYTES);
        assert_eq!(first.assigned_gpu_cde_device.as_deref(), Some(GPU_0_CDI));
        let mut response = poll_gpu(&app, agent_id, &devices, &[first.id], 8).await;
        assert_eq!(response.len(), 1);
        let second = response.pop().unwrap();
        assert_eq!(second.assigned_gpu_cde_device.as_deref(), Some(GPU_1_CDI));
        assert_eq!(
            Job::filter(Job::fields().status().eq(Status::Scheduled))
                .exec(&mut db)
                .await
                .unwrap()
                .len(),
            1
        );

        let response = poll_gpu(&app, agent_id, &devices, &[second.id], 8).await;
        assert_eq!(response.len(), 1);
        assert_eq!(response[0].id, first.id);
        assert_eq!(
            response[0].assigned_gpu_cde_device,
            first.assigned_gpu_cde_device
        );
        assert_eq!(
            Job::get_by_uuid(&mut db, second.id)
                .await
                .unwrap()
                .expired_at,
            second.expired_at
        );
    })
    .await;
}

#[tokio::test]
async fn scalar_gpu_memory_does_not_create_device_capacity() {
    support::with_test_database(|mut db| async move {
        let app = start_gpu_workflows(&db, &["gpu"]).await;
        let agent_id = Uuid::new_v4();
        let response = post(
            &app,
            "/jobs/poll",
            json!({"agent_id": agent_id, "batch": 1, "resources": {
                "cpu_cores": 8, "memory_bytes": 2147483648_u64, "gpu_memory_bytes": GPU_MEMORY_BYTES
            }, "wait_ms": 0}),
            StatusCode::OK,
        )
        .await;
        assert!(response["jobs"].as_array().unwrap().is_empty());
        let inventory = Instance::filter_by_uuid(agent_id)
            .get(&mut db)
            .await
            .unwrap();
        assert_eq!(inventory.gpu_memory_bytes, 0);
    })
    .await;
}

#[tokio::test]
async fn job_config_matching_and_fallback_use_the_node_run_version() {
    support::with_test_database(|mut db| async move {
        let app = router(App::new(db.clone(), Config::default(), db.clone()));
        let mut pilot = test_pilot(&db);
        let graph = workflow();
        let graph_id = graph.id;
        let node_id = graph.nodes[0].id;
        let mut graph = json!(graph);
        let high_priority = "annotations.priority == 'high'";
        for (version, overrides, cases) in [
            (
                1,
                json!({
                    "aardvark": {"timeout": "1s"},
                    "zeta": {"annotation_match": high_priority},
                    "alpha": {"annotation_match": high_priority, "timeout": "5s", "image": "alpha"}
                }),
                vec![
                    (Some(json!({"priority": "high"})), "alpha"),
                    (Some(json!({"priority": "low"})), "default"),
                    (Some(json!({"dataset": "filetest"})), "default"),
                    (None, "default"),
                ],
            ),
            (
                2,
                json!({
                    "empty": {"annotation_match": "size(annotations) == 0", "image": "empty"},
                    "legacy": {"annotation_match": "has(annotations.other)"},
                    "tagged": {"annotation_match": "'dataset-id' in annotations && annotations['dataset-id'].startsWith('file')", "image": "tagged"}
                }),
                vec![
                    (Some(json!({"priority": "high"})), "default"),
                    (Some(json!({"priority": "high", "dataset-id": "filetest"})), "tagged"),
                    (Some(json!({})), "empty"),
                    (None, "empty"),
                ],
            ),
        ] {
            graph["nodes"][0]["settings"]["overrides"] = overrides;
            request(
                &app,
                Method::PUT,
                &format!("/graphs/{graph_id}/draft"),
                json!({"graph": graph}),
                StatusCode::OK,
            )
            .await;
            let published = post(
                &app,
                &format!("/graphs/{graph_id}/publish"),
                json!({}),
                StatusCode::OK,
            )
            .await;
            assert_eq!(published["version"], version);

            if version == 2 {
                // Simulate an override published while JSONPath was supported.
                NodeConfig::filter_by_node_id_and_version_and_name(node_id, version, "legacy")
                    .update()
                    .annotation_match("$.priority")
                    .exec(&mut db)
                    .await
                    .unwrap();
            }
            for (annotations, expected) in cases {
                post(
                    &app,
                    "/runs/start",
                    json!({"data_id": Uuid::new_v4(), "graph_id": graph_id, "annotations": annotations}),
                    StatusCode::OK,
                )
                .await;
                assert_eq!(pilot.step().await.unwrap().tasks, 1);
                let job = poll_one(&app, Uuid::new_v4(), node_id).await;
                assert_eq!(job.version, version);
                let image = if expected == "default" { "test" } else { expected };
                assert_eq!(job.config.unwrap()["image"], image);
                let row = Job::get_by_uuid(&mut db, job.id).await.unwrap();
                assert_eq!(row.lease_ms, if expected == "alpha" { 5_000 } else { 120_000 });
            }
        }
    })
    .await;
}

#[tokio::test]
async fn upgrade_restarts_a_shared_node_after_a_settings_only_publish() {
    support::with_test_database(|mut db| async move {
        let app = router(App::new(db.clone(), Config::default(), db.clone()));
        let mut pilot = test_pilot(&db);
        let mut graph = workflow();
        let graph_id = graph.id;
        let node_ids: Vec<_> = graph.nodes.iter().map(|node| node.id).collect();
        let node_id = node_ids[0];
        let data_id = Uuid::new_v4();
        let owner = Uuid::new_v4();
        let draft = format!("/graphs/{graph_id}/draft");
        let publish = format!("/graphs/{graph_id}/publish");

        request(
            &app,
            Method::PUT,
            &draft,
            json!({"graph": graph}),
            StatusCode::OK,
        )
        .await;
        post(&app, &publish, json!({}), StatusCode::OK).await;
        post(
            &app,
            "/runs/start",
            json!({"data_id": data_id, "graph_id": graph_id}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(pilot.step().await.unwrap().tasks, 1);
        let original = poll_one(&app, owner, node_id).await;
        assert_eq!(original.version, 1);
        post(
            &app,
            "/job/fail",
            json!({"job_id": original.id, "agent_id": owner}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(pilot.step().await.unwrap().events, 1);

        graph.nodes[0].settings.config["timeout"] = json!("30s");
        request(
            &app,
            Method::PUT,
            &draft,
            json!({"graph": graph}),
            StatusCode::OK,
        )
        .await;
        post(&app, &publish, json!({}), StatusCode::OK).await;
        let shared = request(
            &app,
            Method::GET,
            &format!("/graphs/{graph_id}/shared-nodes?from_version=1&version=2"),
            Value::Null,
            StatusCode::OK,
        )
        .await;
        assert_eq!(shared, json!(node_ids));

        post(
            &app,
            "/runs/upgrade",
            json!({"data_id": data_id, "graph_id": graph_id, "version": 2, "node": node_id}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(pilot.step().await.unwrap().tasks, 1);
        let upgraded = poll_one(&app, owner, node_id).await;
        let original_node = job_node(&mut db, original.task_id).await;
        let upgraded_node = job_node(&mut db, upgraded.task_id).await;
        assert_eq!(upgraded_node.run_id, original_node.run_id);
        assert_eq!(upgraded_node.revision, 1);
        assert_eq!(upgraded.version, 2);
        assert_eq!(
            Job::get_by_uuid(&mut db, upgraded.id)
                .await
                .unwrap()
                .lease_ms,
            30_000
        );
    })
    .await;
}

#[tokio::test]
async fn invalid_node_overrides_leave_the_graph_unpublished() {
    support::with_test_database(|mut db| async move {
        let app = router(App::new(db.clone(), Config::default(), db.clone()));
        let graph = workflow();
        let graph_id = graph.id;
        let node_id = graph.nodes[0].id;
        let mut graph = json!(graph);
        for (name, value) in [
            ("default", json!({})),
            ("short", json!({"timeout": "1us"})),
            (
                "broken",
                json!({"annotation_match": "has(annotations.priority"}),
            ),
            (
                "nonboolean",
                json!({"annotation_match": "annotations.priority"}),
            ),
            ("unknown", json!({"annotation_match": "priority == 'high'"})),
            ("jsonpath", json!({"annotation_match": "$.priority"})),
            ("zero_gpu", json!({"gpu_memory_bytes": 0})),
        ] {
            graph["nodes"][0]["settings"]["overrides"] = json!({(name): value});
            request(
                &app,
                Method::PUT,
                &format!("/graphs/{graph_id}/draft"),
                json!({"graph": graph}),
                StatusCode::OK,
            )
            .await;
            let error = post(
                &app,
                &format!("/graphs/{graph_id}/publish"),
                json!({}),
                StatusCode::BAD_REQUEST,
            )
            .await;
            assert_eq!(error["error_code"], "RAYFLOW_INVALID_GRAPH");
            assert!(error["message"].as_str().unwrap().contains(name));
            if name == "nonboolean" {
                assert!(
                    error["message"]
                        .as_str()
                        .unwrap()
                        .contains("must return a boolean")
                );
            }
        }
        assert!(
            GraphRecord::filter_by_uuid(graph_id)
                .first()
                .exec(&mut db)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            NodeConfig::filter_by_node_id(node_id)
                .first()
                .exec(&mut db)
                .await
                .unwrap()
                .is_none()
        );
    })
    .await;
}

#[tokio::test]
async fn start_rejects_missing_and_attached_config_ids() {
    support::with_test_database(|mut db| async move {
        let app = router(App::new(db.clone(), Config::default(), db.clone()));
        let mut pilot = test_pilot(&db);
        let graph = workflow();
        let graph_id = graph.id;
        request(
            &app,
            Method::PUT,
            &format!("/graphs/{graph_id}/draft"),
            json!({"graph": graph}),
            StatusCode::OK,
        )
        .await;
        post(
            &app,
            &format!("/graphs/{graph_id}/publish"),
            json!({}),
            StatusCode::OK,
        )
        .await;
        post(
            &app,
            "/runs/start",
            json!({"data_id": Uuid::new_v4(), "graph_id": graph_id, "annotations": {}}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(pilot.step().await.unwrap().tasks, 1);
        let job = poll_one(&app, Uuid::new_v4(), graph.nodes[0].id).await;
        let node = job_node(&mut db, job.task_id).await;
        let config_id = RunConfig::filter_by_run_id(node.run_id)
            .get(&mut db)
            .await
            .unwrap()
            .uuid;

        for (run_config_id, code) in [
            (Uuid::new_v4(), "RAYFLOW_RUN_CONFIG_NOT_FOUND"),
            (config_id, "RAYFLOW_RUN_CONFIG_IN_USE"),
        ] {
            let data_id = Uuid::new_v4();
            let entry = CommandEntry::append(
                &mut db,
                data_id,
                graph_id,
                Command::Start {
                    nodes: vec![],
                    run_config_id: Some(run_config_id),
                },
            )
            .await
            .unwrap();
            let step = pilot.step().await.unwrap();
            assert_eq!(step.commands, 1);
            assert_eq!(step.tasks, 0);
            let failure = CommandResult::filter_by_command_id(entry.id)
                .get(&mut db)
                .await
                .unwrap();
            assert_eq!(failure.error_code, code);
            assert!(
                Run::filter_by_data_id_and_graph_id(data_id, graph_id)
                    .first()
                    .exec(&mut db)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        let config = RunConfig::filter_by_uuid(config_id)
            .get(&mut db)
            .await
            .unwrap();
        assert_eq!(config.run_id, Some(node.run_id));
        assert!(config.annotation.0.is_empty());
    })
    .await;
}

#[tokio::test]
async fn job_result_upload_survives_expiry_and_preserves_catalog_ownership() {
    support::with_test_database(|mut db| async move {
        let mut config = storage_config();
        // A committed archive can be signed without contacting storage.
        let endpoint = "https://storage.example.invalid";
        config.storage.as_mut().unwrap().endpoint = endpoint.into();
        let app = router(App::new(db.clone(), config, db.clone()));
        let mut pilot = test_pilot(&db);
        let mut graph = workflow();
        let graph_id = graph.id;
        graph.nodes[0].outputs.push(Output {
            name: "result.json".into(),
            kind: Kind::File,
        });
        request(
            &app, Method::PUT, &format!("/graphs/{graph_id}/draft"),
            json!({"graph": graph, "actor": "workflow-test"}), StatusCode::OK,
        ).await;
        post(
            &app, &format!("/graphs/{graph_id}/publish"),
            json!({"actor": "workflow-test"}), StatusCode::OK,
        ).await;
        post(
            &app, "/runs/start",
            json!({"data_id": Uuid::new_v4(), "graph_id": graph_id}), StatusCode::OK,
        ).await;
        assert_eq!(pilot.step().await.unwrap().tasks, 1);

        let owner = Uuid::new_v4();
        let job = Job::filter(Job::fields().status().eq(Status::Scheduled))
            .first()
            .exec(&mut db)
            .await
            .unwrap()
            .unwrap();
        assert!(RunConfig::all().first().exec(&mut db).await.unwrap().is_none());
        let now = jiff::Timestamp::now();
        // Reproduce a claim delivered by an older server without a result row.
        Job::filter_by_id(job.id)
            .update()
            .status(Status::Polled)
            .agent_id(Some(owner))
            .polled_at(Some(now))
            .expired_at(Some(now.checked_add(Duration::from_secs(120)).unwrap()))
            .exec(&mut db)
            .await
            .unwrap();
        let node = job_node(&mut db, job.task_id).await;
        let archive_path = |filename| format!("/runs/{}/node-runs/{}/artifacts/{filename}", node.run_id, node.uuid);
        let assert_signed_archive = |filename: &str, catalog: &Value, mut body: Value| {
            assert_eq!(body.as_object_mut().unwrap().remove("catalog").as_ref(), Some(catalog));
            let signed: PresignedUrl = serde_json::from_value(body.clone()).unwrap();
            assert_eq!(body, serde_json::to_value(&signed).unwrap());
            assert_eq!(signed.operation, PresignOperation::Download);
            let url = reqwest::Url::parse(&signed.url).unwrap();
            assert_eq!(url.origin().ascii_serialization(), endpoint);
            assert_eq!(url.path(), format!("/workflow-test/artifacts/jobs/{}/{filename}", job.uuid));
            assert!(url.query_pairs().any(|(name, value)| name == "X-Amz-Signature" && !value.is_empty()));
        };
        let output_key = format!(
            "/artifacts/{}/{}/{}/{}/{}/result.json",
            node.run_id, node.graph_id, node.version, node.node_id, node.revision,
        );
        let output = db.upsert_catalog(CatalogOptionalData {
            url: Some(format!("s3://workflow-test{output_key}")),
            key: Some(output_key),
            size: Some(16),
            format: Some("application/json".into()),
            uploaded: Some(true),
        }).await.unwrap();
        db.upsert_file(&FileInput::new(node.uuid, "result.json", output))
            .await.unwrap();
        let prepare = |agent_id, size| json!({"job_id": job.uuid, "agent_id": agent_id, "size": size});
        let commit = |agent_id, catalog_uuid| json!({"job_id": job.uuid, "agent_id": agent_id, "catalog_uuid": catalog_uuid});
        let other_agent = Uuid::new_v4();
        let conflict = post(&app, "/job/result/prepare", prepare(other_agent, 42), StatusCode::CONFLICT).await;
        assert_eq!(conflict["error_code"], "RAYFLOW_JOB_CONFLICT");
        post(&app, "/job/result/commit", commit(owner, output), StatusCode::BAD_REQUEST).await;

        let without_storage = router(App::new(db.clone(), Config::default(), db.clone()));
        let error = post(&without_storage, "/job/result/prepare", prepare(owner, 42), StatusCode::SERVICE_UNAVAILABLE).await;
        assert_eq!(error["error_code"], "RAYFLOW_STORAGE_UNAVAILABLE");

        Job::filter_by_id(job.id).update().expired_at(Some(jiff::Timestamp::UNIX_EPOCH))
            .exec(&mut db).await.unwrap();
        let prepared = post(&app, "/job/result/prepare", prepare(owner, 42), StatusCode::OK).await;
        let result_id: Uuid = serde_json::from_value(prepared["catalog_uuid"].clone()).unwrap();
        assert_ne!(result_id, output);
        assert_eq!(prepared["catalog"]["key"], format!("/artifacts/jobs/{}/result.json", job.uuid));
        assert_eq!(prepared["catalog"]["size"], 42);
        assert_eq!(prepared["catalog"]["format"], "application/json");
        assert_eq!(prepared["catalog"]["uploaded"], false);
        assert!(request(&app, Method::GET, &archive_path("result.json"), Value::Null, StatusCode::OK).await.is_null());
        assert_eq!(prepared["presigned"]["operation"], "upload");
        assert_eq!(prepared["multipart"], false);
        let retry = post(&app, "/job/result/prepare", prepare(owner, 42), StatusCode::OK).await;
        assert_eq!(retry["catalog"], prepared["catalog"]);
        post(&app, "/job/result/prepare", prepare(owner, 43), StatusCode::BAD_REQUEST).await;

        assert_eq!(pilot.step().await.unwrap().events, 1);
        let expired = Job::filter_by_id(job.id).get(&mut db).await.unwrap();
        assert_eq!(expired.status, Status::Failed);
        assert_eq!(expired.agent_id, None);
        let conflict = post(&app, "/job/result/prepare", prepare(other_agent, 42), StatusCode::CONFLICT).await;
        assert_eq!(conflict["error_code"], "RAYFLOW_JOB_CONFLICT");
        post(&app, "/job/result/commit", commit(other_agent, result_id), StatusCode::CONFLICT).await;
        post(&app, "/job/result/commit", commit(owner, output), StatusCode::BAD_REQUEST).await;
        let prepared_after_expiry = post(&app, "/job/result/prepare", prepare(owner, 42), StatusCode::OK).await;
        assert_eq!(prepared_after_expiry["catalog_uuid"], json!(result_id));
        for _ in 0..2 {
            let acknowledged = post(&app, "/job/result/commit", commit(owner, result_id), StatusCode::OK).await;
            let catalog = db.get_catalog(result_id).await.unwrap().unwrap();
            assert!(catalog.uploaded);
            assert_eq!(acknowledged, json!({"catalog_uuid": result_id, "catalog": catalog}));
        }
        let committed = post(&app, "/job/result/prepare", prepare(owner, 42), StatusCode::OK).await;
        assert_eq!(committed["catalog_uuid"], json!(result_id));
        assert_eq!(committed["catalog"]["uploaded"], true);
        assert_eq!(committed["presigned"]["operation"], "download");
        assert_signed_archive(
            "result.json",
            &committed["catalog"],
            request(&app, Method::GET, &archive_path("result.json"), Value::Null, StatusCode::OK).await,
        );
        let different_run = format!("/runs/{}/node-runs/{}/artifacts/result.json", Uuid::new_v4(), node.uuid);
        assert!(request(&app, Method::GET, &different_run, Value::Null, StatusCode::OK).await.is_null());
        let usage_prepare = |agent_id, size| json!({
            "job_id": job.uuid, "agent_id": agent_id, "filename": "usage.json", "size": size,
        });
        let usage_commit = |catalog_uuid| json!({
            "job_id": job.uuid, "agent_id": owner, "filename": "usage.json", "catalog_uuid": catalog_uuid,
        });
        post(&app, "/job/result/prepare", usage_prepare(other_agent, 21), StatusCode::CONFLICT).await;
        post(&app, "/job/result/commit", usage_commit(result_id), StatusCode::BAD_REQUEST).await;
        let usage = post(&app, "/job/result/prepare", usage_prepare(owner, 21), StatusCode::OK).await;
        let usage_id: Uuid = serde_json::from_value(usage["catalog_uuid"].clone()).unwrap();
        assert_ne!(usage_id, result_id);
        assert_eq!(usage["catalog"]["key"], format!("/artifacts/jobs/{}/usage.json", job.uuid));
        assert_eq!(usage["presigned"]["operation"], "upload");
        assert!(request(&app, Method::GET, &archive_path("usage.json"), Value::Null, StatusCode::OK).await.is_null());
        post(&app, "/job/result/prepare", usage_prepare(owner, 22), StatusCode::BAD_REQUEST).await;
        post(&app, "/job/result/commit", commit(owner, usage_id), StatusCode::BAD_REQUEST).await;
        let acknowledged = post(&app, "/job/result/commit", usage_commit(usage_id), StatusCode::OK).await;
        let usage = post(&app, "/job/result/prepare", usage_prepare(owner, 21), StatusCode::OK).await;
        assert_eq!(usage["catalog_uuid"], json!(usage_id));
        assert_eq!(acknowledged, json!({"catalog_uuid": usage_id, "catalog": usage["catalog"]}));
        assert_eq!(usage["presigned"]["operation"], "download");
        assert_signed_archive(
            "usage.json",
            &usage["catalog"],
            request(&app, Method::GET, &archive_path("usage.json"), Value::Null, StatusCode::OK).await,
        );
        let invalid = json!({
            "job_id": job.uuid, "agent_id": owner, "filename": "../usage.json", "size": 21,
        });
        let (_, error) = connect::call(
            &app,
            connect::request("JobService/PrepareJobArtifact")
                .body(connect::body("JobService/PrepareJobArtifact", invalid))
                .unwrap(),
            StatusCode::BAD_REQUEST,
        ).await;
        assert_eq!(error["code"], "invalid_argument");
        let files = catalog::model::File::filter_by_node_run_id(node.uuid)
            .exec(&mut db)
            .await
            .unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].filename, "result.json");
        assert_eq!(files[0].catalog_uuid, output);

        post(
            &app, "/runs/start",
            json!({"data_id": Uuid::new_v4(), "graph_id": graph_id}), StatusCode::OK,
        ).await;
        assert_eq!(pilot.step().await.unwrap().tasks, 1);
        let legacy = Job::filter(Job::fields().status().eq(Status::Scheduled))
            .first()
            .exec(&mut db)
            .await
            .unwrap()
            .unwrap();
        let legacy_prepare = json!({"job_id": legacy.uuid, "agent_id": owner, "size": 42});
        let conflict = post(&app, "/job/result/prepare", legacy_prepare.clone(), StatusCode::CONFLICT).await;
        assert_eq!(conflict["error_code"], "RAYFLOW_JOB_CONFLICT");
        // Reproduce a job polled before upgrade and expired before any result request.
        Job::filter_by_id(legacy.id)
            .update()
            .status(Status::Polled)
            .agent_id(Some(owner))
            .polled_at(Some(now))
            .expired_at(Some(jiff::Timestamp::UNIX_EPOCH))
            .exec(&mut db)
            .await
            .unwrap();
        assert_eq!(pilot.step().await.unwrap().events, 1);
        let conflict = post(&app, "/job/result/prepare", legacy_prepare, StatusCode::CONFLICT).await;
        assert_eq!(conflict["error_code"], "RAYFLOW_JOB_RESULT_OWNER_UNKNOWN");
        let conflict = post(
            &app, "/job/result/commit",
            json!({"job_id": legacy.uuid, "agent_id": owner, "catalog_uuid": result_id}),
            StatusCode::CONFLICT,
        ).await;
        assert_eq!(conflict["error_code"], "RAYFLOW_JOB_CONFLICT");
    }).await;
}

#[tokio::test]
async fn core_graph_responses_and_persisted_audit_fields() {
    support::with_test_database(|mut db| async move {
        let app = router(App::new(db.clone(), Config::default(), db.clone()));
        let mut graph = serde_json::to_value(workflow()).unwrap();
        let graph_id: Uuid = serde_json::from_value(graph["id"].clone()).unwrap();
        let draft_path = format!("/graphs/{graph_id}/draft");
        graph["created_by"] = json!("payload-actor");
        graph["updated_by"] = json!("payload-actor");
        graph["created_at"] = json!("1970-01-01T00:00:00Z");
        graph["updated_at"] = json!("1970-01-01T00:00:00Z");

        let created = request(
            &app,
            Method::PUT,
            &draft_path,
            json!({"graph": graph, "actor": "alice"}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(created["id"], graph["id"]);
        assert_eq!(graph_nodes(&created), graph_nodes(&graph));
        assert_eq!(created["edges"], graph["edges"]);
        let draft_row = GraphDraftRecord::filter_by_uuid(graph_id)
            .first()
            .exec(&mut db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(graph_nodes(&draft_row.graph.0), graph_nodes(&created));
        let created_at = draft_row.created_at;
        assert!(created_at > jiff::Timestamp::UNIX_EPOCH);
        assert_eq!(draft_row.updated_at, created_at);
        assert_eq!(draft_row.created_by, "alice");
        assert_eq!(draft_row.updated_by, "alice");
        assert_eq!(created["created_by"], draft_row.created_by);
        assert_eq!(created["updated_by"], draft_row.updated_by);
        assert_eq!(created["created_at"], json!(draft_row.created_at));
        assert_eq!(created["updated_at"], json!(draft_row.updated_at));
        // Use JSON_REMOVE to reproduce a legacy payload while preserving the row audit columns.
        toasty::sql::statement(
            "UPDATE graph_draft SET graph = JSON_REMOVE(graph, '$.created_by', '$.created_at', \
             '$.updated_by', '$.updated_at'), updated_at = updated_at WHERE id = ?",
        )
        .bind(draft_row.id)
        .exec(&mut db)
        .await
        .unwrap();
        let legacy_draft =
            request(&app, Method::GET, &draft_path, Value::Null, StatusCode::OK).await;
        assert_eq!(legacy_draft, created);

        graph["name"] = json!("updated workflow");
        let updated = request(
            &app,
            Method::PUT,
            &draft_path,
            json!({"graph": graph, "actor": "bob"}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(updated["name"], graph["name"]);
        let draft_row = GraphDraftRecord::filter_by_uuid(graph_id)
            .first()
            .exec(&mut db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(graph_nodes(&draft_row.graph.0), graph_nodes(&updated));
        let updated_at = draft_row.updated_at;
        assert!(updated_at >= created_at);
        assert_eq!(draft_row.created_at, created_at);
        assert_eq!(draft_row.created_by, "alice");
        assert_eq!(draft_row.updated_by, "bob");
        assert_eq!(updated["created_by"], draft_row.created_by);
        assert_eq!(updated["updated_by"], draft_row.updated_by);
        assert_eq!(updated["created_at"], json!(draft_row.created_at));
        assert_eq!(updated["updated_at"], json!(draft_row.updated_at));

        let draft = request(&app, Method::GET, &draft_path, Value::Null, StatusCode::OK).await;
        assert_eq!(draft, updated);
        let drafts = request(
            &app,
            Method::GET,
            "/graph_drafts",
            Value::Null,
            StatusCode::OK,
        )
        .await;
        assert_eq!(drafts["items"], json!([draft]));
        assert!(drafts.get("next_cursor").is_none());

        let published = post(
            &app,
            &format!("/graphs/{graph_id}/publish"),
            json!({"actor": "carol"}),
            StatusCode::OK,
        )
        .await;
        let graph_row = GraphRecord::filter_by_uuid(graph_id)
            .first()
            .exec(&mut db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(graph_nodes(&graph_row.graph.0), graph_nodes(&published));
        assert!(graph_row.created_at >= updated_at);
        assert_eq!(graph_row.updated_at, graph_row.created_at);
        assert_eq!(graph_row.created_by, "carol");
        assert_eq!(graph_row.updated_by, "carol");
        assert_eq!(published["created_by"], graph_row.created_by);
        assert_eq!(published["updated_by"], graph_row.updated_by);
        assert_eq!(published["created_at"], json!(graph_row.created_at));
        assert_eq!(published["updated_at"], json!(graph_row.updated_at));
        // Reproduce the legacy published payload with the same column audit values.
        toasty::sql::statement(
            "UPDATE graph SET graph = JSON_REMOVE(graph, '$.created_by', '$.created_at', \
             '$.updated_by', '$.updated_at'), updated_at = updated_at WHERE id = ?",
        )
        .bind(graph_row.id)
        .exec(&mut db)
        .await
        .unwrap();

        let version = published["version"].as_u64().unwrap();
        let read = request(
            &app,
            Method::GET,
            &format!("/graphs/{graph_id}?version={version}"),
            Value::Null,
            StatusCode::OK,
        )
        .await;
        assert_eq!(read, published);
        let graphs = request(
            &app,
            Method::GET,
            &format!("/graphs?graph_id={graph_id}"),
            Value::Null,
            StatusCode::OK,
        )
        .await;
        assert_eq!(graphs["items"], json!([read]));
        assert!(graphs.get("next_cursor").is_none());
    })
    .await;
}

fn graph_nodes(graph: &Value) -> Vec<Node> {
    serde_json::from_value(graph["nodes"].clone()).unwrap()
}

#[tokio::test]
async fn graph_diff_compares_exact_published_versions() {
    support::with_test_database(|db| async move {
        let app = router(App::new(db.clone(), Config::default(), db));
        let mut before = workflow();
        before.nodes[1].settings.config["timeout"] = json!("10000ms");
        let graph_id = before.id;
        let node_id = before.nodes[1].id.to_string();
        let expression = "has(annotations.priority) && annotations.priority == 'high'";
        let mut after = before.clone();
        after.nodes[1].name = "process".into();
        let settings = &mut after.nodes[1].settings;
        settings.config["image"] = json!("build:v2");
        settings.config["args"] = json!(["--safe"]);
        settings.config["cpu_millicores"] = json!(2000);
        settings.config["memory_bytes"] = json!(1024);
        settings.config["timeout"] = json!("20000ms");
        settings.overrides.insert(
            "high".into(),
            json!({"annotation_match": expression, "timeout": "5s"}),
        );
        let other = workflow();
        let other_id = other.id;

        for (graph, version) in [(&before, 1), (&after, 2), (&other, 1)] {
            let id = graph.id;
            request(
                &app,
                Method::PUT,
                &format!("/graphs/{id}/draft"),
                json!({"graph": graph}),
                StatusCode::OK,
            )
            .await;
            let published = post(
                &app,
                &format!("/graphs/{id}/publish"),
                json!({}),
                StatusCode::OK,
            )
            .await;
            assert_eq!(published["version"], version);
        }

        let diff = request(
            &app,
            Method::GET,
            &format!("/graphs/{graph_id}/diff?from_version=1&version=2"),
            Value::Null,
            StatusCode::OK,
        )
        .await;
        assert_eq!(diff["before_node_names"][&node_id], "consume");
        assert_eq!(diff["after_node_names"][&node_id], "process");
        let changes = diff["changes"].as_array().unwrap();
        assert!(changes.contains(&json!({"field": "version", "change": [1, 2]})));
        let structure = changes
            .iter()
            .find(|item| item["field"] == "structure")
            .unwrap();
        let node = &structure["change"]["node_diffs"][0];
        assert_eq!(node[0], node_id);
        assert_eq!(
            node[1][0],
            json!({"field": "name", "change": ["consume", "process"]})
        );
        let settings = &node[1][1]["change"];
        let before = &settings[0]["change"][0];
        let after = &settings[0]["change"][1];
        assert_eq!(before["cpu_millicores"], 1000);
        assert_eq!(after["cpu_millicores"], 2000);
        assert_eq!(after["memory_bytes"], 1024);
        assert_eq!(after["image"], "build:v2");
        assert_eq!(after["timeout"], "20000ms");
        assert_eq!(
            settings[1]["change"][0]["after"]["annotation_match"],
            expression
        );

        let diff = request(
            &app,
            Method::GET,
            &format!("/graphs/{graph_id}/diff?from_graph_id={other_id}&from_version=1&version=2"),
            Value::Null,
            StatusCode::OK,
        )
        .await;
        let changes = diff["changes"].as_array().unwrap();
        assert!(changes.contains(&json!({"field": "id", "change": [other_id, graph_id]})));

        let missing = request(
            &app,
            Method::GET,
            &format!("/graphs/{graph_id}/diff?from_version=1&version=3"),
            Value::Null,
            StatusCode::NOT_FOUND,
        )
        .await;
        assert_eq!(missing["error_code"], "RAYFLOW_GRAPH_NOT_FOUND");
    })
    .await;
}
