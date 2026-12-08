use axum::Json;
use axum::extract::multipart::MultipartRejection;
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{FromRequest, FromRequestParts, Path, Query, Request};
use axum::http::header::{RETRY_AFTER, WWW_AUTHENTICATE};
use axum::http::request::Parts;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use larkport_types::{ApiErrorResponse, ErrorCode, LarkPortError};
use serde::de::DeserializeOwned;

/// Convenience result alias for HTTP handlers.
pub type ApiResult<T> = std::result::Result<T, AppError>;

/// HTTP error wrapper converting [`LarkPortError`] into a structured [`ApiErrorResponse`].
#[derive(Debug)]
pub struct AppError {
    status_override: Option<StatusCode>,
    inner: LarkPortError,
}

impl AppError {
    #[must_use]
    pub const fn new(inner: LarkPortError) -> Self {
        Self {
            status_override: None,
            inner,
        }
    }

    #[must_use]
    pub const fn with_status(status: StatusCode, inner: LarkPortError) -> Self {
        Self {
            status_override: Some(status),
            inner,
        }
    }

    #[must_use]
    pub fn payload_too_large(message: impl Into<String>) -> Self {
        Self::with_status(
            StatusCode::PAYLOAD_TOO_LARGE,
            LarkPortError::InvalidArgument(message.into()),
        )
    }
}

impl From<LarkPortError> for AppError {
    fn from(inner: LarkPortError) -> Self {
        Self::new(inner)
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let status = self.status_override.unwrap_or_else(|| {
            StatusCode::from_u16(self.inner.http_status_code())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
        });
        let body: ApiErrorResponse = self.inner.to_api_response();

        if status.is_server_error() {
            tracing::error!(
                code = ?body.error.code,
                status = status.as_u16(),
                error = %self.inner,
                "request failed with server error"
            );
        } else {
            tracing::debug!(
                code = ?body.error.code,
                status = status.as_u16(),
                error = %self.inner,
                "request failed with client error"
            );
        }

        let mut response = (status, Json(body)).into_response();

        if matches!(self.inner, LarkPortError::Unauthorized(_)) {
            response.headers_mut().insert(
                WWW_AUTHENTICATE,
                HeaderValue::from_static("Bearer realm=\"larkport\""),
            );
        }

        if let LarkPortError::RateLimited {
            retry_after_ms: Some(ms),
            ..
        } = &self.inner
        {
            let secs = ms.div_ceil(1000).max(1);
            if let Ok(val) = HeaderValue::from_str(&secs.to_string()) {
                response.headers_mut().insert(RETRY_AFTER, val);
            }
        }

        response
    }
}

/// JSON body extractor that converts Axum rejections into structured [`ApiErrorResponse`] errors.
#[derive(Debug, Clone, Copy, Default)]
pub struct ApiJson<T>(pub T);

impl<S, T> FromRequest<S> for ApiJson<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = AppError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        match Json::<T>::from_request(req, state).await {
            Ok(Json(value)) => Ok(Self(value)),
            Err(rejection) => Err(map_json_rejection(rejection)),
        }
    }
}

fn map_json_rejection(rejection: JsonRejection) -> AppError {
    let status = rejection.status();
    if status == StatusCode::PAYLOAD_TOO_LARGE {
        AppError::payload_too_large(rejection.body_text())
    } else {
        AppError::new(LarkPortError::InvalidArgument(rejection.body_text()))
    }
}

/// Query string extractor returning structured [`ApiErrorResponse`] errors on rejection.
#[derive(Debug, Clone, Copy, Default)]
pub struct ApiQuery<T>(pub T);

impl<S, T> FromRequestParts<S> for ApiQuery<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(value)) => Ok(Self(value)),
            Err(rejection) => Err(map_query_rejection(rejection)),
        }
    }
}

fn map_query_rejection(rejection: QueryRejection) -> AppError {
    AppError::new(LarkPortError::InvalidArgument(rejection.body_text()))
}

/// Path parameter extractor returning structured [`ApiErrorResponse`] errors on rejection.
#[derive(Debug, Clone, Copy, Default)]
pub struct ApiPath<T>(pub T);

impl<S, T> FromRequestParts<S> for ApiPath<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Path::<T>::from_request_parts(parts, state).await {
            Ok(Path(value)) => Ok(Self(value)),
            Err(rejection) => Err(map_path_rejection(rejection)),
        }
    }
}

fn map_path_rejection(rejection: PathRejection) -> AppError {
    AppError::new(LarkPortError::InvalidArgument(rejection.body_text()))
}

/// Maps a multipart rejection into a structured [`AppError`].
#[must_use]
pub fn map_multipart_rejection(rejection: MultipartRejection) -> AppError {
    AppError::new(LarkPortError::InvalidArgument(rejection.body_text()))
}

/// Fallback handler for unmatched routes returning a structured `404 NOT_FOUND` JSON body.
pub async fn not_found_handler() -> Response {
    let body = ApiErrorResponse::new(ErrorCode::NotFound, "endpoint not found", false, None);
    (StatusCode::NOT_FOUND, Json(body)).into_response()
}
