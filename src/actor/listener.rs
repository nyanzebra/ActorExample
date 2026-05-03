use ractor::{Actor, ActorProcessingErr, ActorRef, async_trait, factory::FactoryMessage};
use std::net::SocketAddr;
use tonic::transport::Server;

use crate::{
    actor::job::JobId,
    grpc::{Payload, Service, service_server::ServiceServer},
};

pub struct ListenerActor;

pub struct ListenerArguments {
    pub addr: SocketAddr,
    pub factory: ActorRef<FactoryMessage<JobId, Payload>>,
}

pub struct ListenerState {
    pub factory: ActorRef<FactoryMessage<JobId, Payload>>,
    pub shutdown_tx: tokio::sync::oneshot::Sender<()>,
}

// No messages needed from outside - listener is fire and forget
pub enum ListenerMessage {}

#[async_trait]
impl Actor for ListenerActor {
    type Msg = ListenerMessage;
    type State = ListenerState;
    type Arguments = ListenerArguments;

    async fn pre_start(
        &self,
        myself: ActorRef<Self::Msg>,
        args: ListenerArguments,
    ) -> Result<Self::State, ActorProcessingErr> {
        let service = Service {
            factory: args.factory.clone(),
        };

        let addr = args.addr;

        // Notify the actor when the server stops so it can shut down cleanly
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();

        tokio::spawn(async move {
            pub(crate) const FILE_DESCRIPTOR_SET: &[u8] =
                tonic::include_file_descriptor_set!("theatre");

            let reflection_service = tonic_reflection::server::Builder::configure()
                .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
                .build_v1()
                .expect("reflection");

            Server::builder()
                .add_service(reflection_service)
                .add_service(ServiceServer::new(service))
                .serve_with_shutdown(addr, async {
                    shutdown_rx.await.ok();
                })
                .await
                .expect("gRPC server failed");

            // Server has stopped, stop the actor too
            myself.stop(Some("grpc server stopped".to_string()));
        });

        Ok(ListenerState {
            factory: args.factory,
            shutdown_tx,
        })
    }
}
