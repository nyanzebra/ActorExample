use ractor::{
    ActorRef,
    factory::{FactoryMessage, Job, JobOptions},
};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::actor::job::JobId;

tonic::include_proto!("theatre");

pub struct Service {
    pub factory: ActorRef<FactoryMessage<JobId, Payload>>,
}

pub struct Payload {
    pub job_id: JobId,
    pub upload_location: String,
    pub action_name: String,
    pub reply: ractor::RpcReplyPort<SubmitResponse>,
}

#[tonic::async_trait]
impl service_server::Service for Service {
    async fn submit(
        &self,
        request: Request<SubmitRequest>,
    ) -> Result<Response<SubmitResponse>, Status> {
        let req = request.into_inner();

        let job_id = Uuid::parse_str(&req.job_id)
            .map_err(|_| Status::invalid_argument("job_id must be a valid UUID"))?
            .into();

        let (tx, rx) = ractor::concurrency::oneshot();
        let reply = ractor::RpcReplyPort::from(tx);

        self.factory
            .send_message(FactoryMessage::Dispatch(Job {
                key: job_id,
                msg: Payload {
                    job_id,
                    upload_location: req.upload_location,
                    action_name: req.action_name,
                    reply,
                },
                options: JobOptions::default(),
                accepted: None,
            }))
            .map_err(|e| Status::internal(e.to_string()))?;

        tokio::time::timeout(std::time::Duration::from_secs(30), rx)
            .await
            .map_err(|_| Status::deadline_exceeded("worker timed out"))?
            .map_err(|_| Status::internal("worker dropped reply port"))
            .map(|reply| Response::new(reply))
    }
}
