use axum::{
    extract::{MatchedPath, Request},
    middleware::Next,
    response::Response,
};

use opentelemetry::{
    global::{self},
    trace::{FutureExt, Span, Status, TraceContextExt, Tracer},
    Context, KeyValue,
};

/// Matched route template, or `unmatched`. Never the raw path or query, which
/// carry the ids of the requester and of whom they look at.
fn http_route(request: &Request) -> String {
    request
        .extensions()
        .get::<MatchedPath>()
        .map_or("unmatched", MatchedPath::as_str)
        .to_string()
}

// middleware for tracing
pub async fn tracing_middleware(request: Request, next: Next) -> Response {
    let tracer = global::tracer("nexus.service");
    let route = http_route(&request);
    let mut span = tracer.start(route.clone());
    span.set_attribute(KeyValue::new("http.method", request.method().to_string()));
    span.set_attribute(KeyValue::new("http.route", route));

    let cx = Context::new().with_span(span);

    let response = next.run(request).with_context(cx.clone()).await;

    let span = cx.span();
    let status = response.status().as_u16() as i64;
    span.set_attribute(KeyValue::new("http.status_code", status));
    match status {
        400..=499 => span.set_status(Status::Error {
            description: "Expected Error".into(),
        }),
        500..=599 => span.set_status(Status::Error {
            description: "Internal Server Error".into(),
        }),
        _ => span.set_status(Status::Ok),
    };
    span.end();

    response
}

#[cfg(test)]
mod tests {
    use super::http_route;
    use axum::body::{to_bytes, Body};
    use axum::extract::Request;
    use axum::middleware::{from_fn, Next};
    use axum::{routing::get, Router};
    use tower::ServiceExt;

    /// The route recorded for a request to `uri`, on a router with one route.
    async fn recorded_route(uri: &str) -> String {
        let app = Router::new()
            .route("/user/{user_id}/relationship/{viewer_id}", get(|| async {}))
            .layer(from_fn(|request: Request, _: Next| async move {
                http_route(&request)
            }));
        let request = Request::builder().uri(uri).body(Body::empty()).unwrap();
        let response = app.oneshot(request).await.unwrap();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        String::from_utf8(body.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn recorded_route_never_carries_ids() {
        assert_eq!(
            recorded_route("/user/alice/relationship/bob?viewer_id=bob").await,
            "/user/{user_id}/relationship/{viewer_id}"
        );
        assert_eq!(recorded_route("/nope/bob?viewer_id=bob").await, "unmatched");
    }
}
