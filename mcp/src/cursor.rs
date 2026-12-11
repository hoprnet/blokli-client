use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::{from_slice, to_vec};

use crate::error::{ToolError, ToolErrorCode};

#[derive(Debug, Deserialize, Serialize)]
struct CursorPayload {
    offset: usize,
    args: String,
}

/// A page of tool results.
#[derive(Debug, Serialize)]
pub struct Page<T> {
    /// Items on this page.
    pub items: Vec<T>,
    /// Number of items matching the query across all pages.
    pub total: usize,
    /// Cursor for the next page, or `None` on the last page.
    pub next_cursor: Option<String>,
}

/// Resolves a cursor to its offset and checks that it belongs to the supplied query arguments.
pub fn resolve_offset(cursor: Option<&str>, args: &str) -> Result<usize, ToolError> {
    let Some(cursor) = cursor else {
        return Ok(0);
    };

    let decoded = URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| ToolError::invalid_cursor("cursor is not valid base64"))?;
    let payload: CursorPayload =
        from_slice(&decoded).map_err(|_| ToolError::invalid_cursor("cursor does not contain a paging position"))?;

    if payload.args != args {
        return Err(ToolError::invalid_cursor(
            "cursor belongs to a different query; restart paging without a cursor",
        ));
    }

    Ok(payload.offset)
}

/// Slices one page out of a complete result set and builds the next cursor.
pub fn paginate<T>(items: Vec<T>, offset: usize, page_size: usize, args: &str) -> Result<Page<T>, ToolError> {
    let total = items.len();
    let start = offset.min(total);
    let end = start.saturating_add(page_size).min(total);

    let items = items.into_iter().skip(start).take(end.saturating_sub(start)).collect();
    let next_cursor = if end < total {
        let payload = CursorPayload {
            offset: end,
            args: args.to_owned(),
        };
        let encoded =
            to_vec(&payload).map_err(|error| ToolError::new(ToolErrorCode::UpstreamError, error.to_string()))?;
        Some(URL_SAFE_NO_PAD.encode(encoded))
    } else {
        None
    };

    Ok(Page {
        items,
        total,
        next_cursor,
    })
}
