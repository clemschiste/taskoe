#[derive(Debug)]
pub enum BrokerError {
    SkillError(String),
    WorkerError(String),
    TaskError(String),
}

impl std::fmt::Display for BrokerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BrokerError::SkillError(e) => write!(f, "Broker error (skills): {e}"),
            BrokerError::WorkerError(e) => write!(f, "Broker error (worker): {e}"),
            BrokerError::TaskError(e) => write!(f, "Broker error (task): {e}"),
        }
    }
}
