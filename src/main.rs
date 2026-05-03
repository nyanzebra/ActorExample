use std::net::SocketAddr;

use ractor::{
    Actor,
    factory::{Factory, FactoryArguments, queues::DefaultQueue, routing::RoundRobinRouting},
};

mod actor;
use actor::{
    job::{
        JobId,
        coordinator::{Coordinator, CoordinatorBuilder},
    },
    listener::{ListenerActor, ListenerArguments},
};

mod grpc;
use grpc::Payload;

#[macro_use]
mod log;

type AppFactory = Factory<
    JobId,
    Payload,
    (),
    Coordinator,
    RoundRobinRouting<JobId, Payload>,
    DefaultQueue<JobId, Payload>,
>;

#[tokio::main]
async fn main() {
    env_logger::init();

    ::log::info!("Opening the theatre...");

    let (factory, _factory_handle) = Actor::spawn(
        Some("factory".to_owned()),
        AppFactory::default(),
        FactoryArguments::builder()
            .num_initial_workers(8)
            .worker_builder(Box::new(CoordinatorBuilder))
            .router(RoundRobinRouting::default())
            .queue(DefaultQueue::default())
            .build(),
    )
    .await
    .expect("factory");

    let addr: SocketAddr = "0.0.0.0:50051".parse().expect("invalid address");

    let (_listener, listener_handle) = Actor::spawn(
        Some("listener".to_owned()),
        ListenerActor,
        ListenerArguments { addr, factory },
    )
    .await
    .expect("listener");

    listener_handle.await.unwrap();
}
