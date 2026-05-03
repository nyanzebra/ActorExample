use std::path::PathBuf;

use ractor::{
    Actor, ActorProcessingErr, ActorRef, async_trait,
    factory::{WorkerBuilder, WorkerId, WorkerMessage, worker::WorkerStartContext},
};

use crate::{
    actor::job::{
        JobId,
        task::{
            collector::{self, Collector},
            uploader::Uploader,
        },
    },
    grpc::Payload,
};

pub(crate) struct Coordinator;

pub(crate) struct CoordinatorState {
    collector: ActorRef<collector::Message>,
}

pub(crate) struct CoordinatorBuilder;

impl WorkerBuilder<Coordinator, ()> for CoordinatorBuilder {
    fn build(&mut self, _wid: WorkerId) -> (Coordinator, ()) {
        (Coordinator, ())
    }
}

#[async_trait]
impl Actor for Coordinator {
    type Msg = WorkerMessage<JobId, Payload>;
    type State = CoordinatorState;
    type Arguments = WorkerStartContext<JobId, Payload, ()>;

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        _args: Self::Arguments,
    ) -> Result<Self::State, ActorProcessingErr> {
        let (uploader, _) = Actor::spawn(None, Uploader, ()).await?;
        let (collector, _) = Actor::spawn(None, Collector, uploader).await?;

        Ok(CoordinatorState { collector })
    }

    async fn handle(
        &self,
        _myself: ActorRef<Self::Msg>,
        message: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        log::info!("coordinating message handling");
        if let WorkerMessage::Dispatch(job) = message {
            let payload = job.msg;
            let cwd = std::env::current_dir()?;
            let temp_dir = cwd.join("collector").join(payload.job_id.to_string());
            tokio::fs::create_dir_all(&temp_dir).await?;

            let sources = if payload.action_name == "Collect" {
                vec![collector::Source::Command {
                    cmd: "ls".to_owned(),
                    args: vec![".".to_owned()],
                    dst: PathBuf::from("stuff.txt"),
                }]
            } else {
                vec![]
            };

            state.collector.send_message(collector::Message {
                id: payload.job_id,
                temp_dir,
                upload_location: payload.upload_location,
                action_name: payload.action_name,
                sources,
                reply: payload.reply,
            })?;
        }

        Ok(())
    }
}
