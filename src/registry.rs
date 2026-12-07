use std::collections::HashMap;
use std::pin::Pin;
use serde_json::Value;

type HandlerFuture = Pin<Box<dyn Future<Output = Result<Value, HandlerError>> + Send >>;
type Handler = fn(Value) -> HandlerFuture;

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
                "the handler is not registered. worker is therefore unable to execute the task."
            ),
            HandlerError::InvalidParams(e) => write!(f, "invalid params: {e}"),
            HandlerError::MissingParams(e) => write!(f, "missing params: {e}"),
            HandlerError::TaskError(e) => write!(f, "task could not be executed: {e}"),
        }
    }
}

#[derive(Debug)]
pub struct HandlerRegistry {
    pub handlers: HashMap<String, Handler>,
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

    pub fn list(&self) -> Vec<String> {
        self.handlers.keys().cloned().collect()
    }

    pub async fn execute(
        &self,
        handler_name: &str,
        handler_params: Value,
    ) -> Result<serde_json::Value, HandlerError> {
        let handler = self.get(handler_name).ok_or(HandlerError::RegistryError)?;

        handler(handler_params).await
    }
}

impl Default for HandlerRegistry {
    fn default() -> Self {
        HandlerRegistry::new()
    }
}

async fn analyze_text(params: Value) -> Result<Value, HandlerError> {
    let _params = params;
    Ok(Value::Null)
}
async fn process_image(params: Value) -> Result<Value, HandlerError> {
    let _params = params;
    Ok(Value::Null)
}
async fn generate_report(params: Value) -> Result<Value, HandlerError> {
    let _params = params;
    Ok(Value::Null)
}
pub fn analyze_text_handler(params: Value) -> HandlerFuture {
    Box::pin(analyze_text(params))
}
pub fn process_image_handler(params: Value) -> HandlerFuture {
    Box::pin(process_image(params))
}
pub fn generate_report_handler(params: Value) -> HandlerFuture {
    Box::pin(generate_report(params))
}

