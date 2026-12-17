//! `redistower.v1.Keys`.

use std::sync::Arc;

use futures::stream;
use redis_tower::RedisExecutor;
use redis_tower::commands::Scan;
use tonic::{Request, Response, Status};

use super::ResponseStream;
use crate::pb::keys_server::Keys;
use crate::pb::{ScanRequest, ScanResponse};
use crate::{Backend, Call};

/// The `redistower.v1.Keys` service over any redis-tower executor.
#[derive(Clone)]
pub struct KeysService<E> {
    backend: Backend<E>,
}

impl<E> KeysService<E> {
    /// Serve keyspace commands from `backend`.
    pub fn new(backend: Backend<E>) -> Self {
        Self { backend }
    }
}

#[tonic::async_trait]
impl<E> Keys for KeysService<E>
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
    type ScanStream = ResponseStream<ScanResponse>;

    /// Run the SCAN cursor loop, one page per pull.
    ///
    /// `try_unfold` runs its closure only when tonic asks for the next item,
    /// and tonic asks only when HTTP/2 flow control has room. So the next
    /// `SCAN` is sent when the caller has taken the previous page, and a
    /// cancelled call drops the state between two commands: there is nothing
    /// to clean up, because the shared executor holds no per-scan state.
    async fn scan(
        &self,
        request: Request<ScanRequest>,
    ) -> Result<Response<Self::ScanStream>, Status> {
        let call = Call::of(&request)?;
        let filter = Arc::new(request.into_inner());
        let backend = self.backend.clone();

        // The state is the cursor for the next page; `None` after the last.
        let first = Some("0".to_owned());
        let pages = stream::try_unfold(first, move |cursor| {
            let backend = backend.clone();
            let filter = Arc::clone(&filter);
            async move {
                let Some(mut cursor) = cursor else {
                    return Ok(None);
                };
                loop {
                    let page = backend.run(call, scan_command(&filter, &cursor)).await?;
                    let next = (!page.is_finished()).then_some(page.cursor);
                    if !page.results.is_empty() {
                        return Ok(Some((ScanResponse { keys: page.results }, next)));
                    }
                    // An empty page is not worth a message: keep scanning.
                    match next {
                        Some(next) => cursor = next,
                        None => return Ok(None),
                    }
                }
            }
        });
        Ok(Response::new(Box::pin(pages)))
    }
}

fn scan_command(filter: &ScanRequest, cursor: &str) -> Scan {
    let mut command = Scan::new().cursor(cursor);
    if let Some(pattern) = &filter.pattern {
        command = command.match_pattern(pattern);
    }
    if let Some(count) = filter.count_hint {
        command = command.count(count);
    }
    if let Some(type_filter) = &filter.type_filter {
        command = command.key_type(type_filter);
    }
    command
}
