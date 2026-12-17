use jiff::Timestamp;
use rayflow_core::{Poller, execution::Command, poll};
use toasty::{Executor, Json, Transaction};
use uuid::Uuid;

/// A command queued for the actuator.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "command_entry"]
pub struct CommandEntry {
    #[key]
    #[auto]
    #[column("id")]
    pub command_offset: u64,
    #[unique]
    #[column("uuid")]
    pub id: Uuid,
    pub data_id: Uuid,
    pub graph_id: Uuid,
    #[column(type = json)]
    pub command: Json<Command>,
    pub created_at: Timestamp,
}

impl CommandEntry {
    /// Queues a command for the run identified by the data and graph IDs.
    pub async fn append(
        db: &mut impl Executor,
        data_id: Uuid,
        graph_id: Uuid,
        command: Command,
    ) -> toasty::Result<Self> {
        Self::append_with_id(db, Uuid::new_v4(), data_id, graph_id, command).await
    }

    pub(crate) async fn append_with_id(
        db: &mut impl Executor,
        id: Uuid,
        data_id: Uuid,
        graph_id: Uuid,
        command: Command,
    ) -> toasty::Result<Self> {
        Self::create()
            .id(id)
            .data_id(data_id)
            .graph_id(graph_id)
            .command(Json(command))
            .created_at(Timestamp::now())
            .exec(db)
            .await
    }
}

impl Poller<CommandEntry> for Transaction<'_> {
    const EVENT_NAME: &'static str = "command_entry";
    type Err = toasty::Error;

    async fn poll(
        &mut self,
        maximum: usize,
        config: poll::Config,
    ) -> toasty::Result<impl Iterator<Item = CommandEntry>> {
        let name = <Self as Poller<CommandEntry>>::EVENT_NAME;
        let state = poll::load(self, name).await?;
        let fields = CommandEntry::fields();
        let rows = CommandEntry::filter(fields.command_offset().gt(state.offset))
            .order_by(fields.command_offset().asc())
            .limit(maximum)
            .exec(self)
            .await?;
        let plan = poll::plan(
            rows,
            state,
            Timestamp::now(),
            |row| row.command_offset,
            config,
        );
        if plan.changed {
            poll::save(self, name, plan.state).await?;
        }
        Ok(plan.rows.into_iter())
    }

    async fn ack(&mut self, offset: u64, config: poll::Config) -> toasty::Result<()> {
        poll::ack(
            self,
            <Self as Poller<CommandEntry>>::EVENT_NAME,
            offset,
            config,
        )
        .await
    }
}

/// Recorded outcome of applying a command. Empty error fields indicate success.
#[derive(Debug, toasty::Model)]
#[table = "command_result"]
pub struct CommandResult {
    #[key]
    #[auto]
    pub id: u64,
    #[unique]
    pub command_id: Uuid,
    pub command_offset: u64,
    pub data_id: Uuid,
    pub graph_id: Uuid,
    #[column(type = varchar(64))]
    pub error_code: String,
    #[column(type = text)]
    pub error_message: String,
    pub created_at: Timestamp,
}
