//! Embedded zero-CDN WebUI static assets with strict CSP and anti-clickjacking headers.

use axum::Router;
use axum::http::{HeaderValue, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;

const INDEX_HTML: &str = include_str!("../assets/index.html");
const STYLE_CSS: &str = include_str!("../assets/style.css");
const APP_JS: &str = include_str!("../assets/app.js");

const STRICT_CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'self'; object-src 'none'; frame-ancestors 'none'";

/// Builds the unauthenticated static-asset router serving the BetterFDM v2 WebUI shell.
///
/// All data/control API calls from the WebUI target `/v1/*` and `/v2/*`, which remain strictly
/// protected by 256-bit constant-time Bearer token verification.
pub fn webui_router() -> Router {
    Router::new()
        .route("/", get(serve_index))
        .route("/assets/style.css", get(serve_css))
        .route("/assets/app.js", get(serve_js))
}

fn asset_response(content_type: &'static str, body: &'static str) -> Response {
    let mut resp = body.into_response();
    let headers = resp.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(STRICT_CSP),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

async fn serve_index() -> Response {
    asset_response("text/html; charset=utf-8", INDEX_HTML)
}

async fn serve_css() -> Response {
    asset_response("text/css; charset=utf-8", STYLE_CSS)
}

async fn serve_js() -> Response {
    asset_response("application/javascript; charset=utf-8", APP_JS)
}
