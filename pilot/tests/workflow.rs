use std::time::Duration;

use autopilot::{CommandEntry, CommandResult};
use jiff::Timestamp;
use pilot::Pilot;
use rayflow_api::agent::ResourceCapacity;
use rayflow_core::{
    errors::Error,
    execution::{
        Command, Status as NodeStatus,
        db::{NodeRun, Run, Task},
    },
    graph::{
        GraphStore,
        domain::{dag::DAG, node::Node},
    },
    pagination::{Page, PageRequest},
    scheduler::{
        db::{Job, JobResult, NodeConfig, Status},
        domain::Job as AgentJob,
    },
};
use uuid::Uuid;

#[path = "../../server/tests/support/mod.rs"]
mod support;

#[derive(Clone)]
struct TestGraphStore {
    graph: DAG,
}

impl GraphStore<Uuid> for TestGraphStore {
    type G = DAG;
    type Err = Error;

    async fn graphs(
        &mut self,
        _page: PageRequest,
        _graph_id: Option<Uuid>,
    ) -> Result<Page<DAG>, Error> {
        Ok(Page {
            items: vec![self.graph.clone()],
            next_cursor: None,
        })
    }

    async fn load(&mut self, graph_id: Uuid, _version: Option<u64>) -> Result<DAG, Error> {
        assert_eq!(self.graph.id, graph_id);
        Ok(self.graph.clone())
    }
}

fn graph() -> (TestGraphStore, Uuid, [Uuid; 3]) {
    let graph_id = Uuid::new_v4();
    let nodes = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    let [first, second, third] = nodes;
    let graph = DAG {
        id: graph_id,
        name: "workflow-test".into(),
        version: 1,
        nodes: nodes
            .into_iter()
            .enumerate()
            .map(|(position, id)| Node {
                id,
                name: format!("node-{position}"),
                node_type: "test".into(),
                assets: vec![],
                settings: Default::default(),
                inputs: vec![],
                outputs: vec![],
            })
            .collect(),
        edges: vec![(first, second), (second, third)],
        ..DAG::default()
    };
    (TestGraphStore { graph }, graph_id, nodes)
}

async fn insert_node_configs(db: &mut toasty::Db, node_ids: [Uuid; 3]) {
    let now = Timestamp::now();
    for node_id in node_ids {
        NodeConfig::create()
            .uuid(Uuid::new_v4())
            .node_id(node_id)
            .version(1)
            .annotation_match(String::new())
            .name("default")
            .config(serde_json::json!({"image": "test", "cpu_millicores": 1000, "memory_bytes": 1}))
            .lease(Some(60_000))
            .created_at(now)
            .updated_at(now)
            .created_by("workflow-test")
            .updated_by("workflow-test")
            .exec(db)
            .await
            .expect("insert node config");
    }
}

async fn start_run(
    pilot: &mut Pilot<coordinator::mysql::MySqlLeaderElection, TestGraphStore>,
    db: &mut toasty::Db,
    data_id: Uuid,
    graph_id: Uuid,
) {
    let command = CommandEntry::append(
        db,
        data_id,
        graph_id,
        Command::Start {
            nodes: vec![],
            run_config_id: None,
        },
    )
    .await
    .expect("emit start command");
    let step = pilot.step().await.expect("consume start and first task");
    assert_eq!((step.commands, step.tasks, step.events), (1, 1, 0));
    let result = CommandResult::filter_by_command_id(command.id)
        .get(db)
        .await
        .unwrap();
    assert_eq!(result.command_offset, command.command_offset);
    assert!(result.error_code.is_empty());
    assert!(result.error_message.is_empty());
}

fn app(db: &toasty::Db) -> server::App<toasty::Db> {
    server::App::new(db.clone(), server::Config::default(), db.clone())
}

async fn job_node(db: &mut toasty::Db, job: &AgentJob) -> NodeRun {
    let task = Task::get_by_id(db, job.task_id).await.unwrap();
    NodeRun::get_by_id(db, task.node_run_id).await.unwrap()
}

async fn run_job(db: &mut toasty::Db, run_id: Uuid, agent_id: Uuid) -> AgentJob {
    let mut jobs = app(db)
        .poll(
            agent_id,
            ResourceCapacity {
                cpu_cores: 4,
                memory_bytes: 1 << 30,
            },
            &[],
            &[],
            10,
        )
        .await
        .expect("poll scheduled job");
    assert_eq!(jobs.len(), 1);
    let job = jobs.pop().unwrap();
    assert_eq!(job_node(db, &job).await.run_id, run_id);
    job
}

#[tokio::test]
async fn pilot_materializes_successor_and_stops_after_failure() {
    support::with_test_database(success_then_failure).await;
}

async fn success_then_failure(mut db: toasty::Db) {
    let (store, graph_id, nodes) = graph();
    let [first, second, third] = nodes;
    insert_node_configs(&mut db, nodes).await;
    let data_id = Uuid::new_v4();
    let election = coordinator::mysql::MySqlLeaderElection::new(
        db.clone(),
        format!("workflow-{data_id}"),
        format!("pilot-{data_id}"),
        Duration::from_secs(30),
    );
    let mut pilot =
        Pilot::new(election, db.clone(), 100, Duration::from_millis(1)).with_graph_store(store);

    start_run(&mut pilot, &mut db, data_id, graph_id).await;
    let run = Run::filter_by_data_id_and_graph_id(data_id, graph_id)
        .first()
        .exec(&mut db)
        .await
        .unwrap()
        .unwrap();
    let first_agent = Uuid::new_v4();
    let first_job = run_job(&mut db, run.uuid, first_agent).await;
    assert_eq!(first_job.node_id, first);
    assert_eq!(first_job.config.as_ref().unwrap()["cpu_millicores"], 1000);
    app(&db)
        .succeed_job(first_job.id, first_agent)
        .await
        .expect("succeed first job");
    let step = pilot.step().await.expect("consume first success");
    assert_eq!((step.commands, step.tasks, step.events), (1, 1, 1));
    let result = JobResult::filter_by_job_id(first_job.id)
        .first()
        .exec(&mut db)
        .await
        .unwrap()
        .unwrap();
    let command = CommandEntry::get_by_id(&mut db, result.id).await.unwrap();
    assert_eq!(*command.command, Command::Succeed { node: first });
    let outcome = CommandResult::filter_by_command_id(command.id)
        .get(&mut db)
        .await
        .unwrap();
    assert_eq!(outcome.command_offset, command.command_offset);
    assert!(outcome.error_code.is_empty());
    assert_eq!(pilot.step().await.unwrap(), pilot::Step::default());

    let second_run =
        NodeRun::filter_by_run_id_and_node_id_and_revision(run.uuid, second, run.revision)
            .get(&mut db)
            .await
            .unwrap();
    assert_eq!(second_run.status, NodeStatus::Running.to_string());
    let second_agent = Uuid::new_v4();
    let second_job = run_job(&mut db, run.uuid, second_agent).await;
    assert_eq!(job_node(&mut db, &second_job).await.uuid, second_run.uuid);
    app(&db)
        .fail_job(second_job.id, second_agent)
        .await
        .expect("fail successor job");
    let step = pilot.step().await.expect("consume successor failure");
    assert_eq!((step.commands, step.tasks, step.events), (1, 0, 1));

    let failed = NodeRun::filter_by_id(second_run.id)
        .get(&mut db)
        .await
        .unwrap();
    assert_eq!(failed.status, NodeStatus::Failed.to_string());
    let blocked = NodeRun::filter_by_run_id_and_node_id_and_revision(run.uuid, third, run.revision)
        .first()
        .exec(&mut db)
        .await
        .unwrap();
    assert!(blocked.is_none());
    let tasks: Vec<_> = Task::all()
        .filter(Task::fields().data_id().eq(data_id))
        .exec(&mut db)
        .await
        .unwrap();
    assert_eq!(tasks.len(), 2);
}

#[tokio::test]
async fn pilot_yield_and_resume_create_a_fresh_task() {
    support::with_test_database(yield_and_resume).await;
}

async fn yield_and_resume(mut db: toasty::Db) {
    let (store, graph_id, nodes) = graph();
    let [first, ..] = nodes;
    insert_node_configs(&mut db, nodes).await;
    let data_id = Uuid::new_v4();
    let election = coordinator::mysql::MySqlLeaderElection::new(
        db.clone(),
        format!("yield-{data_id}"),
        format!("pilot-{data_id}"),
        Duration::from_secs(30),
    );
    let mut pilot =
        Pilot::new(election, db.clone(), 100, Duration::from_millis(1)).with_graph_store(store);

    start_run(&mut pilot, &mut db, data_id, graph_id).await;
    let run = Run::filter_by_data_id_and_graph_id(data_id, graph_id)
        .first()
        .exec(&mut db)
        .await
        .unwrap()
        .unwrap();
    let first_agent = Uuid::new_v4();
    let first_job = run_job(&mut db, run.uuid, first_agent).await;
    let agent_id = first_agent;
    app(&db)
        .yield_job(first_job.id, agent_id)
        .await
        .expect("yield first job");
    let step = pilot.step().await.expect("consume yield");
    assert_eq!((step.commands, step.tasks, step.events), (1, 0, 1));

    let pending = job_node(&mut db, &first_job).await;
    assert_eq!(pending.status, NodeStatus::Pending.to_string());
    let yielded = Job::filter_by_uuid(first_job.id)
        .get(&mut db)
        .await
        .unwrap();
    assert_eq!(yielded.status, Status::Yielded);
    assert_eq!(yielded.agent_id, None);

    CommandEntry::append(&mut db, data_id, graph_id, Command::Resume { node: first })
        .await
        .expect("emit resume command");
    let step = pilot.step().await.expect("materialize resumed task");
    assert_eq!((step.commands, step.tasks, step.events), (1, 1, 0));

    let resumed = run_job(&mut db, run.uuid, agent_id).await;
    assert_ne!(resumed.id, yielded.uuid);
    assert_ne!(resumed.task_id, yielded.task_id);
    let resumed_node = job_node(&mut db, &resumed).await;
    assert_eq!(resumed_node.uuid, pending.uuid);
    assert_eq!(resumed_node.revision, pending.revision);
    let running = NodeRun::filter_by_id(pending.id)
        .get(&mut db)
        .await
        .unwrap();
    assert_eq!(running.status, NodeStatus::Running.to_string());
}

#[tokio::test]
async fn a_result_command_cannot_complete_a_replacement_task() {
    support::with_test_database(|mut db| async move {
        let (store, graph_id, nodes) = graph();
        let [first, ..] = nodes;
        insert_node_configs(&mut db, nodes).await;
        let data_id = Uuid::new_v4();
        let election = coordinator::mysql::MySqlLeaderElection::new(
            db.clone(),
            "replacement-task",
            "pilot",
            Duration::from_secs(30),
        );
        let mut pilot =
            Pilot::new(election, db.clone(), 100, Duration::from_millis(1)).with_graph_store(store);
        start_run(&mut pilot, &mut db, data_id, graph_id).await;
        let run = Run::filter_by_data_id_and_graph_id(data_id, graph_id)
            .get(&mut db)
            .await
            .unwrap();

        let agent_id = Uuid::new_v4();
        let first_job = run_job(&mut db, run.uuid, agent_id).await;
        app(&db).succeed_job(first_job.id, agent_id).await.unwrap();
        for command in [
            Command::Pend { node: first },
            Command::Resume { node: first },
        ] {
            CommandEntry::append(&mut db, data_id, graph_id, command)
                .await
                .unwrap();
        }

        let step = pilot.step().await.unwrap();
        assert_eq!((step.commands, step.tasks, step.events), (3, 1, 1));
        let result = JobResult::filter_by_job_id(first_job.id)
            .first()
            .exec(&mut db)
            .await
            .unwrap()
            .unwrap();
        let outcome = CommandResult::filter_by_command_id(result.id)
            .get(&mut db)
            .await
            .unwrap();
        assert!(outcome.error_code.is_empty());

        let replacement = run_job(&mut db, run.uuid, agent_id).await;
        assert_eq!(replacement.node_id, first);
        assert_ne!(replacement.task_id, first_job.task_id);
        assert_eq!(
            job_node(&mut db, &replacement).await.status,
            NodeStatus::Running.to_string()
        );
    })
    .await;
}

#[tokio::test]
async fn scheduling_failure_rolls_back_the_lease_and_job_before_retry() {
    support::with_test_database(rollback_then_retry).await;
}

async fn rollback_then_retry(mut db: toasty::Db) {
    let (store, graph_id, nodes) = graph();
    let data_id = Uuid::new_v4();
    let election = |owner| {
        coordinator::mysql::MySqlLeaderElection::new(
            db.clone(),
            "workflow-test",
            owner,
            Duration::from_secs(30),
        )
    };
    let mut rejecting = Pilot::new(
        election("rejecting"),
        db.clone(),
        16,
        Duration::from_millis(10),
    )
    .with_graph_store(store.clone());
    let mut retry = Pilot::new(election("retry"), db.clone(), 16, Duration::from_millis(10))
        .with_graph_store(store)
        .with_gap_timeout(Duration::from_millis(10));
    CommandEntry::append(
        &mut db,
        data_id,
        graph_id,
        Command::Start {
            nodes: vec![],
            run_config_id: None,
        },
    )
    .await
    .unwrap();

    assert!(matches!(rejecting.step().await, Err(pilot::Error::Core(_))));
    assert!(!rejecting.is_leader().await.unwrap());
    assert!(Run::all().exec(&mut db).await.unwrap().is_empty());
    assert!(Task::all().exec(&mut db).await.unwrap().is_empty());
    assert!(Job::all().exec(&mut db).await.unwrap().is_empty());

    insert_node_configs(&mut db, nodes).await;
    let first_pass = retry.step().await.unwrap();
    assert_eq!(first_pass.commands, 1);
    // Rolling back an insert may leave a gap in the task table's auto-increment IDs.
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut tasks = first_pass.tasks;
        while tasks == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            tasks += retry.step().await.unwrap().tasks;
        }
        assert_eq!(tasks, 1);
    })
    .await
    .expect("retry applies the previously unacknowledged start command");
    assert!(retry.is_leader().await.unwrap());
    let run = Run::filter_by_data_id_and_graph_id(data_id, graph_id)
        .get(&mut db)
        .await
        .unwrap();
    let job = run_job(&mut db, run.uuid, Uuid::new_v4()).await;
    assert_eq!(job.node_id, nodes[0]);
}
