use std::path::PathBuf;

use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort, async_trait};

use crate::{actor::job::JobId, grpc::SubmitResponse};

pub(crate) struct Uploader;

pub(crate) struct State;

pub(crate) struct Message {
    pub(crate) id: JobId,
    pub(crate) zip: PathBuf,
    pub(crate) upload_location: String,
    pub(crate) reply: RpcReplyPort<SubmitResponse>,
}

#[async_trait]
impl Actor for Uploader {
    type Msg = Message;
    type State = State;
    type Arguments = ();

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        _args: (),
    ) -> Result<Self::State, ActorProcessingErr> {
        Ok(State)
    }

    async fn handle(
        &self,
        _myself: ActorRef<Self::Msg>,
        message: Self::Msg,
        _state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        let Message {
            id,
            zip,
            upload_location,
            reply,
        } = message;

        log::debug!("uploading '{id:?}' to '{upload_location}'");

        // TODO: real upload logic here
        // tokio::fs::remove_file(&zip).await?;

        reply.send(SubmitResponse {
            job_id: id.to_string(),
            success: true,
            message: format!("uploaded to {upload_location}"),
        })?;

        Ok(())
    }
}
