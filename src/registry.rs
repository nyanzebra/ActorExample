use std::{
    any::{Any, TypeId},
    sync::Arc,
};

use dashmap::DashMap;
use ractor::ActorRef;

#[derive(Clone, Default)]
pub(crate) struct Registry(Arc<DashMap<TypeId, Box<dyn Any + Send + Sync + 'static>>>);

impl Registry {
    pub(crate) fn new() -> Self {
        Self(Arc::new(DashMap::new()))
    }

    pub(crate) fn insert<T>(&self, value: ActorRef<T>)
    where
        T: Any,
    {
        self.0.insert(TypeId::of::<T>(), Box::new(value));
    }

    pub(crate) fn get<T>(&self) -> Option<ActorRef<T>>
    where
        T: Any,
    {
        self.0
            .get(&TypeId::of::<T>())
            .and_then(|v| v.downcast_ref().map(|a: &ActorRef<T>| a.clone()))
    }
}
