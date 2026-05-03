use uuid::Uuid;

pub(crate) mod coordinator;
pub(crate) mod task;

#[derive(Copy, Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct JobId(Uuid);

impl From<Uuid> for JobId {
    fn from(uuid: Uuid) -> Self {
        Self(uuid)
    }
}

impl ToString for JobId {
    fn to_string(&self) -> String {
        self.0.to_string()
    }
}
