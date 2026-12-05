use std::collections::HashMap;

type Handler = fn(serde_json::Value) -> Result<serde_json::Value, HandlerError>;

#[derive(Debug)]
pub enum HandlerError {
    RegistryError,
    MissingParams(String),
    InvalidParams(String),
    TaskError(String),
}
impl std::error::Error for HandlerError {}

impl std::fmt::Display for HandlerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HandlerError::RegistryError => write!(
                f,
                "the handler is not register. worker is therefore unable to execute the task."
            ),
            HandlerError::InvalidParams(e) => write!(f, "invalid params: {e}"),
            HandlerError::MissingParams(e) => write!(f, "missing params: {e}"),
            HandlerError::TaskError(e) => write!(f, "task could not be executed: {e}"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct HandlerRegistry {
    handlers: HashMap<String, Handler>,
}

impl HandlerRegistry {
    pub fn new() -> HandlerRegistry {
        let handlers: HashMap<String, Handler> = HashMap::new();

        HandlerRegistry { handlers }
    }

    pub fn register(&mut self, handler_name: &str, handler: Handler) {
        self.handlers.insert(handler_name.to_string(), handler);
    }

    pub fn get(&self, handler_name: &str) -> Option<&Handler> {
        self.handlers.get(handler_name)
    }

    pub fn execute(
        &self,
        handler_name: &str,
        handler_params: serde_json::Value,
    ) -> Result<serde_json::Value, HandlerError> {
        if let Some(&handler) = self.get(handler_name) {
            let result = handler(handler_params)?;
            Ok(result)
        } else {
            Err(HandlerError::RegistryError)
        }
    }
}

impl Default for HandlerRegistry {
    fn default() -> Self {
        HandlerRegistry::new()
    }
}
