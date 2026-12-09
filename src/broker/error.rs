#[derive(Debug)]
pub enum BrokerError {
    SkillError(String),
    WorkerError(String),
}
