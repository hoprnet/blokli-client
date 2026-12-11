use std::{net::TcpListener, thread, time::Duration};

use blokli_client::{BlokliClientError, ErrorKind};
use blokli_mcp::{ToolError, ToolErrorCode};
use cynic::http::CynicReqwestError;
use reqwest::{Client, Error};

#[test]
fn blokli_error_codes_are_stable() {
    let invalid_transaction = BlokliClientError::from(ErrorKind::BlokliError {
        kind: "invalid transaction id",
        code: "invalid_transaction_id".into(),
        message: "bad transaction id".into(),
    });
    assert_eq!(
        ToolError::from(invalid_transaction).code(),
        ToolErrorCode::InvalidArgument
    );

    let no_data = BlokliClientError::from(ErrorKind::NoData);
    assert_eq!(ToolError::from(no_data).code(), ToolErrorCode::NotFound);

    let invalid_input = BlokliClientError::from(ErrorKind::InvalidInput("bad input"));
    assert_eq!(ToolError::from(invalid_input).code(), ToolErrorCode::InvalidArgument);

    let timeout = BlokliClientError::from(ErrorKind::Timeout);
    assert_eq!(ToolError::from(timeout).code(), ToolErrorCode::Timeout);
}

#[tokio::test]
async fn reqwest_errors_hide_credentials_from_the_message() {
    let error = Client::new()
        .get("http://user:secret@127.0.0.1:1/")
        .send()
        .await
        .expect_err("the test port must refuse the connection");
    let error = ToolError::from(BlokliClientError::from(ErrorKind::Reqwest(error)));

    assert_eq!(error.code(), ToolErrorCode::UpstreamUnavailable);
    assert_eq!(error.to_string(), "Blokli request failed");
    assert!(!error.to_string().contains("user"));
    assert!(!error.to_string().contains("secret"));
}

#[tokio::test]
async fn reqwest_timeouts_map_to_timeout() {
    let error = timeout_error().await;
    assert!(error.is_timeout(), "the request must time out");
    let error = ToolError::from(BlokliClientError::from(ErrorKind::Reqwest(error)));
    assert_eq!(error.code(), ToolErrorCode::Timeout);
}

#[tokio::test]
async fn cynic_wrapped_reqwest_timeouts_map_to_timeout() {
    let error = CynicReqwestError::ReqwestError(timeout_error().await);
    let error = ToolError::from(BlokliClientError::from(ErrorKind::Cynic(error)));
    assert_eq!(error.code(), ToolErrorCode::Timeout);
}

async fn timeout_error() -> Error {
    let listener = TcpListener::bind("127.0.0.1:0").expect("test listener binds");
    let address = listener.local_addr().expect("test listener address");
    thread::spawn(move || {
        let (_stream, _) = listener.accept().expect("test listener accepts");
        thread::sleep(Duration::from_secs(1));
    });

    Client::builder()
        .timeout(Duration::from_millis(20))
        .build()
        .expect("test client builds")
        .get(format!("http://{address}/"))
        .send()
        .await
        .expect_err("the test request must time out")
}
