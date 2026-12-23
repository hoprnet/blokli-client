mod queries;
#[cfg(test)]
mod sse_test_server;
mod subscription_hub;
mod subscriptions;
#[cfg(feature = "testing")]
mod testing;
mod transactions;

use std::{
    fmt::Debug,
    future::Future,
    io,
    net::{IpAddr, SocketAddr},
    sync::{Arc, OnceLock},
    time::Duration,
};

use cynic::GraphQlResponse;
use eventsource_client::Error as SseError;
use futures::{StreamExt, TryFutureExt, TryStreamExt};
use launchdarkly_sdk_transport::{ByteStream, HttpTransport, ResponseFuture, TransportError};
use reqwest::redirect::Policy as RedirectPolicy;
use subscription_hub::{SlotEvent, SubscriptionHub, SubscriptionSpec};
#[cfg(feature = "testing")]
pub use testing::{
    BlokliTestClient, BlokliTestState, BlokliTestStateMutator, BlokliTestStateSnapshot, NopStateMutator,
    SimulatedPolicyOutcome,
};

use crate::{
    api::VERSION,
    errors::{BlokliClientError, ErrorKind},
    health::{HealthTracker, SubscriptionHealthHandle, SubscriptionProblem},
};

const MIN_RECONNECTION_DELAY: Duration = Duration::from_millis(1);
/// First wait before reconnecting after a malformed event, used when no stream restart delay is configured.
const DEFAULT_MALFORMED_EVENT_DELAY: Duration = Duration::from_secs(1);

/// Schema version sent with every request via `X-Blokli-Schema-Version`.
pub const SCHEMA_VERSION: u32 = 1;

/// Builds the next request from an entry delivered by a resumable subscription.
pub(crate) type ResumeQuery<Q> = Arc<dyn Fn(&Q) -> Option<SubscriptionSpec> + Send + Sync>;

/// DNS resolution override for the Blokli base URL host.
///
/// This pins the configured Blokli URL hostname to a fixed socket address in reqwest without rewriting the request
/// URL. That keeps HTTP `Host`, TLS SNI, and certificate validation based on the original hostname while avoiding
/// system DNS lookups for that host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlokliDnsOverride {
    /// IP address to connect to for the Blokli base URL host.
    pub ip: IpAddr,
    /// Optional port override.
    ///
    /// When `None`, the request URL port or scheme default is used. When `Some`, the override port is used for
    /// requests.
    pub port: Option<u16>,
}

/// Configuration for the [`BlokliClient`].
///
/// The same configuration is used for one-shot GraphQL operations and SSE subscriptions. Non-streaming requests use
/// [`timeout`](BlokliClientConfig::timeout) as a request timeout. Subscriptions use it as the connection timeout and
/// then apply the subscription-specific read, reconnect, keepalive, and restart settings.
#[derive(Clone, Debug, PartialEq, Eq, smart_default::SmartDefault)]
pub struct BlokliClientConfig {
    /// General timeout for non-streaming requests and SSE connection establishment.
    #[default(Duration::from_secs(10))]
    pub timeout: Duration,
    /// Maximum delay used by SSE reconnect backoff.
    #[default(Duration::from_secs(30))]
    pub stream_reconnect_timeout: Duration,
    /// Per-read timeout for SSE streams.
    ///
    /// If `None`, established streams may stay open indefinitely while waiting for the next event.
    #[default(Some(Duration::from_secs(60)))]
    pub subscription_read_timeout: Option<Duration>,
    /// TCP keepalive interval for SSE streams.
    #[default(Duration::from_secs(15))]
    pub subscription_tcp_keepalive: Duration,
    /// Delay before recreating a completed SSE stream.
    ///
    /// If `None`, completed streams are not recreated and the returned subscription stream terminates.
    #[default(Some(Duration::from_secs(1)))]
    pub subscription_stream_restart_delay: Option<Duration>,
    /// How long a subscription may go without any traffic before its health reports it as
    /// [`Stalled`](crate::SubscriptionStatus::Stalled). `None` turns stall detection off.
    ///
    /// Traffic includes the keepalive comments Blokli sends while nothing changes (every 15 s by default), so a quiet
    /// subscription does not stall. The check uses elapsed time, not the number of failures, and runs while the
    /// stream is being polled even if no error arrives.
    ///
    /// If the server's keepalives are turned off, a quiet subscription has no traffic between reconnects. With a
    /// [read timeout](Self::subscription_read_timeout) it reconnects every time the timeout passes, which counts as
    /// traffic but replays the server's snapshot each time. Without a read timeout it is reported as stalled after
    /// this threshold, so turn stall detection off in that setup.
    #[default(Some(Duration::from_secs(90)))]
    pub subscription_stall_threshold: Option<Duration>,
    /// Optional DNS override for the Blokli base URL host.
    ///
    /// When `None`, the client uses system DNS. When set, both GraphQL requests and SSE subscription connections use
    /// the override.
    pub dns_override: Option<BlokliDnsOverride>,
}

#[derive(Clone, Debug)]
pub struct ReqwestTransport {
    client: reqwest::Client,
}

impl ReqwestTransport {
    pub fn new(client: reqwest::Client) -> Self {
        Self { client }
    }
}

/// Wraps a reqwest error for eventsource-client without the request URL.
///
/// eventsource-client logs transport errors itself on every retry, and reqwest names the URL in its errors. The URL
/// can carry credentials, so it is removed here, before anything can log it.
fn transport_error(error: reqwest::Error) -> TransportError {
    TransportError::new(error.without_url())
}

impl HttpTransport for ReqwestTransport {
    fn request(&self, request: http::Request<Option<bytes::Bytes>>) -> ResponseFuture {
        let client = self.client.clone();
        Box::pin(async move {
            let (parts, body) = request.into_parts();
            let request = http::Request::from_parts(parts, body.map(reqwest::Body::from).unwrap_or_default());
            let request = reqwest::Request::try_from(request).map_err(transport_error)?;
            let response = client.execute(request).await.map_err(transport_error)?;

            let status = response.status();
            let version = response.version();
            let headers = response.headers().clone();
            let body: ByteStream = Box::pin(response.bytes_stream().map_err(transport_error));

            let mut response_builder = http::Response::builder().status(status).version(version);
            if let Some(response_headers) = response_builder.headers_mut() {
                *response_headers = headers;
            }

            response_builder.body(body).map_err(TransportError::new)
        })
    }
}

/// Client implementation of the Blokli API.
///
/// The client implements the following Blokli API traits:
/// - [`BlokliQueryClient`](crate::api::BlokliQueryClient)
/// - [`BlokliSubscriptionClient`](crate::api::BlokliSubscriptionClient).
/// - [`BlokliTransactionClient`](crate::api::BlokliTransactionClient)
#[derive(Clone, Debug)]
pub struct BlokliClient {
    base_url: url::Url,
    cfg: BlokliClientConfig,
    // Outside `BlokliClientConfig` so adding it keeps struct literals of the config compiling
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    interface: Option<String>,
    // Shared by all clones so requests reuse pooled connections instead of paying a TLS handshake each
    query_client: Arc<OnceLock<reqwest::Client>>,
    subscription_client: Arc<OnceLock<reqwest::Client>>,
    // Until when the server is assumed unable to diagnose unmined transactions; shared by all clones
    unmined_diagnosis_backoff: Arc<transactions::UnminedDiagnosisBackoff>,
    // Shared by all clones so one client holds one SSE connection for all of its subscriptions
    subscriptions: SubscriptionHub,
}

const REDIRECT_LIMIT: usize = 3;

/// Contains all GraphQL queries used by the Blokli client.
pub struct GraphQlQueries;

impl BlokliClient {
    /// Creates a new instance given Blokli base URL and configuration.
    pub fn new(base_url: url::Url, cfg: BlokliClientConfig) -> Self {
        let subscriptions = SubscriptionHub::new(base_url.clone(), cfg.clone());

        Self {
            base_url,
            cfg,
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            interface: None,
            query_client: Arc::default(),
            subscription_client: Arc::default(),
            unmined_diagnosis_backoff: Arc::default(),
            subscriptions,
        }
    }

    /// Like [`Self::new`], but builds both HTTP clients up front so configuration errors surface here.
    pub fn try_new(base_url: url::Url, cfg: BlokliClientConfig) -> Result<Self, BlokliClientError> {
        let client = Self::new(base_url, cfg);
        client.query_client()?;
        client.subscription_client()?;
        Ok(client)
    }

    /// Returns the client's base Blokli URL.
    pub fn base_url(&self) -> &url::Url {
        &self.base_url
    }

    /// Returns the client's configuration.
    pub fn config(&self) -> &BlokliClientConfig {
        &self.cfg
    }

    /// Binds all GraphQL and SSE sockets to `interface`, even when a VPN owns the default route.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub fn with_interface(mut self, interface: impl Into<String>) -> Self {
        self.interface = Some(interface.into());
        // Clients built before, e.g. by `try_new`, would ignore the interface.
        self.query_client = Arc::default();
        self.subscription_client = Arc::default();
        self
    }

    /// Returns the interface set by [`Self::with_interface`]; `None` follows the routing table.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub fn interface(&self) -> Option<&str> {
        self.interface.as_deref()
    }

    fn graphql_url(&self) -> Result<url::Url, BlokliClientError> {
        derive_graphql_url(&self.base_url)
    }

    fn apply_dns_override(&self, builder: reqwest::ClientBuilder) -> Result<reqwest::ClientBuilder, BlokliClientError> {
        let Some(dns_override) = &self.cfg.dns_override else {
            return Ok(builder);
        };
        let host = self
            .base_url
            .host_str()
            .ok_or(ErrorKind::InvalidInput("DNS override requires a Blokli base URL host"))?;
        let port = dns_override
            .port
            .or_else(|| self.base_url.port_or_known_default())
            .ok_or(ErrorKind::InvalidInput(
                "DNS override requires a Blokli base URL port or known default",
            ))?;
        let addr = SocketAddr::new(dns_override.ip, port);

        Ok(builder.resolve(host, addr))
    }

    fn apply_interface(&self, builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some(interface) = &self.interface {
            return builder.interface(interface);
        }
        builder
    }

    fn query_client(&self) -> Result<reqwest::Client, BlokliClientError> {
        if let Some(client) = self.query_client.get() {
            return Ok(client.clone());
        }
        let client = self.build_reqwest_client()?;
        Ok(self.query_client.get_or_init(|| client).clone())
    }

    fn subscription_client(&self) -> Result<reqwest::Client, BlokliClientError> {
        if let Some(client) = self.subscription_client.get() {
            return Ok(client.clone());
        }
        let client = self.build_subscription_reqwest_client()?;
        Ok(self.subscription_client.get_or_init(|| client).clone())
    }

    fn build_reqwest_client(&self) -> Result<reqwest::Client, BlokliClientError> {
        let client_builder = reqwest::Client::builder()
            .timeout(self.cfg.timeout)
            .brotli(true)
            .gzip(true)
            .zstd(true)
            .deflate(true)
            .user_agent(format!("blokli-client/{}-{}", env!("CARGO_PKG_VERSION"), VERSION))
            .redirect(RedirectPolicy::limited(REDIRECT_LIMIT));

        Ok(self
            .apply_dns_override(self.apply_interface(client_builder))?
            .build()
            .map_err(ErrorKind::from)?)
    }

    fn build_subscription_reqwest_client(&self) -> Result<reqwest::Client, BlokliClientError> {
        let mut client_builder = reqwest::Client::builder()
            .connect_timeout(self.cfg.timeout)
            .tcp_keepalive(self.cfg.subscription_tcp_keepalive)
            .brotli(true)
            .gzip(true)
            .zstd(true)
            .deflate(true)
            .user_agent(format!("blokli-client/{}-{}", env!("CARGO_PKG_VERSION"), VERSION))
            .redirect(RedirectPolicy::limited(REDIRECT_LIMIT));

        if let Some(read_timeout) = self.cfg.subscription_read_timeout {
            client_builder = client_builder.read_timeout(read_timeout);
        }

        Ok(self
            .apply_dns_override(self.apply_interface(client_builder))?
            .build()
            .map_err(ErrorKind::from)?)
    }

    /// Opens the subscription `op` and returns its stream together with its health.
    ///
    /// `name` says what the subscription is for; it identifies the subscription in health reports.
    ///
    /// The long-running subscriptions of one client share a single SSE connection, so this registers a slot on the
    /// client's hub instead of opening a connection of its own.
    fn build_subscription_stream<Q, V>(
        &self,
        op: cynic::StreamingOperation<Q, V>,
        name: &'static str,
    ) -> Result<
        (
            impl futures::Stream<Item = Result<Q, BlokliClientError>> + Send + 'static,
            SubscriptionHealthHandle,
        ),
        BlokliClientError,
    >
    where
        Q: cynic::QueryFragment + cynic::serde::de::DeserializeOwned + Send + 'static,
        V: cynic::QueryVariables + cynic::serde::Serialize,
    {
        self.subscribe_on(self.subscriptions.clone(), op, name)
    }

    /// Opens the subscription `op` on an SSE connection of its own and returns its stream together with its health.
    ///
    /// Used for subscriptions that must not share the client's connection: short-lived ones, whose arrival and
    /// departure would otherwise reconnect every long-running subscription, and `health`, which Blokli only serves
    /// alone while it is not ready.
    fn build_dedicated_subscription_stream<Q, V>(
        &self,
        op: cynic::StreamingOperation<Q, V>,
        name: &'static str,
    ) -> Result<
        (
            impl futures::Stream<Item = Result<Q, BlokliClientError>> + Send + 'static,
            SubscriptionHealthHandle,
        ),
        BlokliClientError,
    >
    where
        Q: cynic::QueryFragment + cynic::serde::de::DeserializeOwned + Send + 'static,
        V: cynic::QueryVariables + cynic::serde::Serialize,
    {
        let hub = SubscriptionHub::dedicated(self.base_url.clone(), self.cfg.clone());
        self.subscribe_on(hub, op, name)
    }

    fn subscribe_on<Q, V>(
        &self,
        hub: SubscriptionHub,
        op: cynic::StreamingOperation<Q, V>,
        name: &'static str,
    ) -> Result<
        (
            impl futures::Stream<Item = Result<Q, BlokliClientError>> + Send + 'static,
            SubscriptionHealthHandle,
        ),
        BlokliClientError,
    >
    where
        Q: cynic::QueryFragment + cynic::serde::de::DeserializeOwned + Send + 'static,
        V: cynic::QueryVariables + cynic::serde::Serialize,
    {
        self.subscribe_on_with_resume(hub, op, name, None)
    }

    /// Registers a resumable subscription on the client's shared connection.
    fn build_resumable_subscription_stream<Q, V>(
        &self,
        op: cynic::StreamingOperation<Q, V>,
        name: &'static str,
        resume: Option<ResumeQuery<Q>>,
    ) -> Result<
        (
            impl futures::Stream<Item = Result<Q, BlokliClientError>> + Send + 'static,
            SubscriptionHealthHandle,
        ),
        BlokliClientError,
    >
    where
        Q: cynic::QueryFragment + cynic::serde::de::DeserializeOwned + Send + 'static,
        V: cynic::QueryVariables + cynic::serde::Serialize,
    {
        self.subscribe_on_with_resume(self.subscriptions.clone(), op, name, resume)
    }

    fn subscribe_on_with_resume<Q, V>(
        &self,
        hub: SubscriptionHub,
        op: cynic::StreamingOperation<Q, V>,
        name: &'static str,
        resume: Option<ResumeQuery<Q>>,
    ) -> Result<
        (
            impl futures::Stream<Item = Result<Q, BlokliClientError>> + Send + 'static,
            SubscriptionHealthHandle,
        ),
        BlokliClientError,
    >
    where
        Q: cynic::QueryFragment + cynic::serde::de::DeserializeOwned + Send + 'static,
        V: cynic::QueryVariables + cynic::serde::Serialize,
    {
        let mut spec = SubscriptionSpec::new(op)?;
        if let Some(resume) = resume {
            spec = spec.with_resume(resume);
        }
        let reqwest_client = self.subscription_client()?;
        let (health, handle) = HealthTracker::new(name);

        Ok((
            hub.subscribe(spec, health, reqwest_client)
                .map(|event| match event {
                    // The hub decoded the payload with the decoder of this subscription's spec, so it is a `Q`.
                    SlotEvent::Data(payload) => payload
                        .downcast::<Q>()
                        .map(|value| *value)
                        .map_err(|_| ErrorKind::ParseError.into()),
                    SlotEvent::Error(error) => Err(error),
                })
                .boxed(),
            handle,
        ))
    }

    fn build_raw_operation<Q, V>(
        &self,
        op: cynic::Operation<Q, V>,
    ) -> Result<impl Future<Output = Result<GraphQlResponse<Q>, BlokliClientError>>, BlokliClientError>
    where
        Q: cynic::QueryFragment + cynic::serde::de::DeserializeOwned + Debug + 'static,
        V: cynic::QueryVariables + cynic::serde::Serialize,
    {
        let client = self.query_client()?;
        tracing::debug!(query = ?serde_json::to_string(&op), "sending Blokli query");

        Ok(client
            .post(self.graphql_url()?)
            .header("Accept", "application/json")
            .header("X-Blokli-Schema-Version", SCHEMA_VERSION.to_string())
            .json(&op)
            .send()
            .map_err(BlokliClientError::from)
            .and_then(|resp| async {
                let body = resp.bytes().await.map_err(BlokliClientError::from)?;
                tracing::trace!(body = %String::from_utf8_lossy(body.as_ref()), "received Blokli response");
                serde_json::from_slice(&body).map_err(BlokliClientError::from)
            })
            .inspect_ok(|resp| tracing::debug!(?resp, "decoded Blokli response")))
    }

    fn build_query<Q, V>(
        &self,
        op: cynic::Operation<Q, V>,
    ) -> Result<impl Future<Output = Result<GraphQlResponse<Q>, BlokliClientError>>, BlokliClientError>
    where
        Q: cynic::QueryFragment + cynic::serde::de::DeserializeOwned + Debug + 'static,
        V: cynic::QueryVariables + cynic::serde::Serialize,
    {
        self.build_raw_operation(op)
    }
}

/// Derives the GraphQL endpoint URL from a Blokli base URL.
fn derive_graphql_url(base_url: &url::Url) -> Result<url::Url, BlokliClientError> {
    let mut base = base_url.clone();
    if !base.path().ends_with('/') {
        base.set_path(&format!("{}/", base.path()));
    }
    Ok(base.join("graphql").map_err(ErrorKind::from)?)
}

/// What an SSE error says about the subscription.
fn problem_of(error: &SseError) -> SubscriptionProblem {
    match error {
        SseError::TimedOut => SubscriptionProblem::Timeout,
        // reqwest reports its read timeout as a transport error.
        SseError::Transport(_) | SseError::HttpStream(_) if caused_by_timeout(error) => SubscriptionProblem::Timeout,
        SseError::UnexpectedResponse(response, _) => SubscriptionProblem::HttpStatus(response.status()),
        SseError::Eof => SubscriptionProblem::Closed,
        SseError::UnexpectedEof | SseError::InvalidLine(_) | SseError::InvalidEvent => {
            SubscriptionProblem::MalformedEvent
        }
        _ => SubscriptionProblem::Transport,
    }
}

/// A short description of an SSE error for logs.
///
/// For transport errors this is the root cause, such as "Connection refused", which says more than reqwest's
/// generic "error sending request". Invalid lines are not quoted, because they are event payload.
fn describe(error: &SseError) -> String {
    match error {
        SseError::InvalidLine(_) => "invalid SSE line".to_owned(),
        SseError::Transport(_) | SseError::HttpStream(_) => {
            let mut root = error.source();
            while let Some(cause) = root.and_then(|cause| cause.source()) {
                root = Some(cause);
            }
            root.map_or_else(|| "transport error".to_owned(), ToString::to_string)
        }
        other => other.to_string(),
    }
}

/// Whether an HTTP status means Blokli refuses the subscription, rather than being briefly unavailable.
fn is_rejection(status: u16) -> bool {
    (400..500).contains(&status) && !matches!(status, 408 | 425 | 429)
}

/// The wait before retrying a subscription Blokli rejected: the longest reconnect wait.
fn rejected_retry_delay(cfg: &BlokliClientConfig) -> Duration {
    cfg.stream_reconnect_timeout.max(MIN_RECONNECTION_DELAY)
}

/// Whether a timeout anywhere in the error's causes made the SSE request fail.
fn caused_by_timeout(error: &SseError) -> bool {
    let mut cause = error.source();
    while let Some(error) = cause {
        let timed_out = error
            .downcast_ref::<reqwest::Error>()
            .is_some_and(reqwest::Error::is_timeout)
            || error
                .downcast_ref::<io::Error>()
                .is_some_and(|error| error.kind() == io::ErrorKind::TimedOut);
        if timed_out {
            return true;
        }
        cause = error.source();
    }
    false
}

pub(crate) fn response_to_data<Q>(response: GraphQlResponse<Q>) -> crate::api::Result<Q> {
    match (response.data, response.errors) {
        (Some(data), None) => Ok(data),
        (Some(data), Some(errors)) => {
            tracing::error!(?errors, "operation succeeded but errors were encountered");
            Ok(data)
        }
        (None, Some(errors)) => Err(errors
            .into_iter()
            .reduce(|mut acc, next_err| {
                acc.message += &format!("{}{}", if acc.message.is_empty() { "" } else { ", " }, next_err.message,);

                if let Some(next_locs) = next_err.locations {
                    acc.locations.get_or_insert_default().extend(next_locs);
                }

                if let Some(next_paths) = next_err.path {
                    acc.path.get_or_insert_default().extend(next_paths);
                }

                acc
            })
            .map(ErrorKind::GraphQLError)
            .unwrap_or(ErrorKind::NoData)
            .into()),
        (None, None) => Err(ErrorKind::NoData.into()),
    }
}

#[cfg(test)]
mod tests {
    use std::{net::IpAddr, time::Duration};

    use anyhow::Result;
    use cynic::GraphQlResponse;
    use futures::{StreamExt, TryStreamExt};
    use launchdarkly_sdk_transport::HttpTransport;
    use mockito::{Matcher, Server};
    use serde_json::{Value, json};
    use tokio::time::timeout;

    use super::{
        BlokliClient, BlokliClientConfig, BlokliDnsOverride, ReqwestTransport, SCHEMA_VERSION, response_to_data,
        sse_test_server::{Connection, SseTestServer, Step, event},
        subscription_hub::SLOT_CHANNEL_CAPACITY,
    };
    use crate::{
        SubscriptionProblem, SubscriptionStatus,
        api::{
            AccountSelector, BlokliQueryClient, BlokliSubscriptionClient, BlokliTransactionClient, types::ChannelStatus,
        },
        errors::ErrorKind,
    };

    fn graph_event(status: &str, cursor: Value) -> String {
        let account = json!({
            "chainKey": "0x1111111111111111111111111111111111111111",
            "keyid": 1,
            "multiAddresses": [],
            "packetKey": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "safeAddress": null,
        });
        let payload = json!({
            "data": {"s0": {
                "cursor": cursor,
                "channel": {
                    "balance": "0 wxHOPR",
                    "closureTime": null,
                    "concreteChannelId": "0x1111111111111111111111111111111111111111111111111111111111111111",
                    "destination": 1,
                    "epoch": 1,
                    "source": 1,
                    "status": status,
                    "ticketIndex": "0",
                },
                "destination": account,
                "source": account,
            }}
        });
        format!("event: next\ndata: {payload}\n\n")
    }

    #[tokio::test]
    async fn graph_reconnects_with_the_last_cursor_and_delivers_missed_closures() -> Result<()> {
        let mut server = Server::new_async().await;
        let initial_query = Matcher::PartialJson(json!({"variables": {"s0_after": null}}));
        let unavailable = server
            .mock("POST", "/graphql")
            .match_body(initial_query.clone())
            .with_status(503)
            .expect(2)
            .create_async()
            .await;
        let cursor = json!({"block": "10", "transactionIndex": "2", "logIndex": "3"});
        let snapshot = server
            .mock("POST", "/graphql")
            .match_body(initial_query)
            .with_header("content-type", "text/event-stream")
            .with_body(
                [
                    graph_event("OPEN", json!(null)),
                    graph_event("OPEN", cursor.clone()),
                    // A cursor-less entry must not erase the last known resume position.
                    graph_event("OPEN", json!(null)),
                ]
                .concat(),
            )
            .expect(1)
            .create_async()
            .await;
        let next_cursor = json!({"block": "11", "transactionIndex": "0", "logIndex": "1"});
        let resumed = server
            .mock("POST", "/graphql")
            .match_body(Matcher::PartialJson(json!({"variables": {"s0_after": cursor}})))
            .with_header("content-type", "text/event-stream")
            .with_body(graph_event("CLOSED", next_cursor))
            .expect(1)
            .create_async()
            .await;
        let client = BlokliClient::new(
            server.url().parse()?,
            BlokliClientConfig {
                stream_reconnect_timeout: Duration::from_millis(100),
                ..Default::default()
            },
        );
        let mut stream = client.subscribe_graph()?;
        for _ in 0..3 {
            let entry = timeout(Duration::from_secs(5), stream.next())
                .await?
                .expect("snapshot entry")?;
            assert_eq!(entry.channel.status, ChannelStatus::Open);
        }
        let closure = timeout(Duration::from_secs(5), stream.next())
            .await?
            .expect("missed closure")?;
        assert_eq!(closure.channel.status, ChannelStatus::Closed);
        let position = closure.cursor.expect("resumed entry has a cursor");
        insta::assert_json_snapshot!(json!({
            "block": position.block.0,
            "transaction_index": position.transaction_index.0,
            "log_index": position.log_index.0,
        }), @r###"
        {
          "block": "11",
          "transaction_index": "0",
          "log_index": "1"
        }
        "###);
        unavailable.assert_async().await;
        snapshot.assert_async().await;
        resumed.assert_async().await;
        Ok(())
    }

    #[tokio::test]
    async fn graph_shares_connections_and_resumes_after_delivered_not_queued_entries() -> Result<()> {
        let cursor = |block: &str| json!({"block": block, "transactionIndex": "0", "logIndex": "1"});
        let account = json!({"data": {"s1": {
            "chainKey": "0x1111111111111111111111111111111111111111",
            "keyid": 7,
            "multiAddresses": [],
            "packetKey": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "safeAddress": null,
        }}});
        let ticket_params = json!({"data": {"s2": {
            "ticketPrice": "0.001 wxHOPR", "minTicketWinningProbability": 0.5,
        }}});
        let server = SseTestServer::start(vec![
            Connection::ok(vec![
                Step::Send(graph_event("OPEN", cursor("10"))),
                Step::Send(graph_event("OPEN", cursor("20"))),
                event(&account.to_string()),
                Step::Hang,
            ]),
            Connection::ok(vec![
                event(&ticket_params.to_string()),
                Step::Send(graph_event("CLOSED", cursor("30"))),
                Step::Hang,
            ]),
        ])
        .await?;
        let client = BlokliClient::new(server.url(), BlokliClientConfig::default());
        let mut graph = client.subscribe_graph()?;
        let mut accounts = client.subscribe_accounts(AccountSelector::Any)?;
        let (first, account) = timeout(Duration::from_secs(5), async {
            tokio::join!(graph.next(), accounts.next())
        })
        .await?;
        assert_eq!(first.expect("graph entry")?.cursor.expect("cursor").block.0, "10");
        assert_eq!(account.expect("account entry")?.keyid, 7);
        assert_eq!(server.connections(), 1, "graph and accounts must share a connection");

        // The cursor at block 20 is queued, but the caller has not received it. Adding a third subscription
        // rebuilds the shared document and must resume the graph after block 10, so queued data is not skipped.
        let mut tickets = client.subscribe_ticket_params()?;
        timeout(Duration::from_secs(5), tickets.next())
            .await?
            .expect("ticket parameters")?;
        let requests = server.requests();
        assert_eq!(requests.len(), 2);
        let (_, body) = requests[1].split_once("\r\n\r\n").expect("HTTP request body");
        let request: Value = serde_json::from_str(body)?;
        assert_eq!(request["variables"]["s0_after"], cursor("10"));
        assert!(request["query"].as_str().expect("query").contains("s1: accountUpdated"));
        let queued = timeout(Duration::from_secs(5), graph.next())
            .await?
            .expect("queued graph entry")?;
        assert_eq!(queued.cursor.expect("queued cursor").block.0, "20");
        let closure = timeout(Duration::from_secs(5), graph.next()).await?.expect("closure")?;
        assert_eq!(closure.channel.status, ChannelStatus::Closed);
        assert_eq!(closure.cursor.expect("closure cursor").block.0, "30");
        Ok(())
    }

    fn graph_cursor(block: usize) -> Value {
        json!({"block": block.to_string(), "transactionIndex": "0", "logIndex": "1"})
    }

    /// The `after` variable of the graph subscription in the raw request `index` that the server received.
    fn requested_after(server: &SseTestServer, index: usize) -> Value {
        let requests = server.requests();
        let (_, body) = requests[index].split_once("\r\n\r\n").expect("HTTP request body");
        let request: Value = serde_json::from_str(body).expect("JSON request body");
        request["variables"]["s0_after"].clone()
    }

    #[tokio::test]
    async fn a_graph_slot_that_dropped_snapshot_entries_resyncs_from_a_new_snapshot() -> Result<()> {
        // Snapshot entries carry no cursor, so the entries the slot delivered give no point to resume from.
        let mut flood: Vec<Step> = (0..SLOT_CHANNEL_CAPACITY + 100)
            .map(|_| Step::Send(graph_event("OPEN", json!(null))))
            .collect();
        flood.push(Step::Hang);
        let server = SseTestServer::start(vec![
            Connection::ok(flood),
            Connection::ok(vec![Step::Send(graph_event("OPEN", graph_cursor(5))), Step::Hang]),
        ])
        .await?;
        let client = BlokliClient::new(
            server.url(),
            BlokliClientConfig {
                subscription_stream_restart_delay: None,
                ..Default::default()
            },
        );
        let (mut graph, health) = client.subscribe_graph_with_health()?;
        assert!(futures::FutureExt::now_or_never(graph.next()).is_none());
        timeout(Duration::from_secs(5), async {
            while health.get().last_problem != Some(SubscriptionProblem::Lagged) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;

        timeout(Duration::from_secs(5), async {
            while let Some(entry) = graph.next().await {
                if entry?.cursor.is_some_and(|cursor| cursor.block.0 == "5") {
                    return anyhow::Ok(());
                }
            }
            anyhow::bail!("the stream ended before the new snapshot arrived")
        })
        .await??;

        assert_eq!(server.connections(), 2);
        assert!(requested_after(&server, 0).is_null());
        assert!(
            requested_after(&server, 1).is_null(),
            "the resync must start a new snapshot"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_graph_slot_that_dropped_live_updates_resumes_before_the_gap() -> Result<()> {
        let mut flood: Vec<Step> = (0..SLOT_CHANNEL_CAPACITY + 100)
            .map(|block| Step::Send(graph_event("OPEN", graph_cursor(block))))
            .collect();
        // An update after the gap, sent once the consumer has made room in its queue.
        flood.push(Step::Wait(Duration::from_millis(500)));
        flood.push(Step::Send(graph_event("OPEN", graph_cursor(1_000_000))));
        flood.push(Step::Hang);
        let server = SseTestServer::start(vec![
            Connection::ok(flood),
            Connection::ok(vec![
                Step::Send(graph_event("CLOSED", graph_cursor(2_000_000))),
                Step::Hang,
            ]),
        ])
        .await?;
        let client = BlokliClient::new(
            server.url(),
            BlokliClientConfig {
                subscription_stream_restart_delay: None,
                ..Default::default()
            },
        );
        let (mut graph, health) = client.subscribe_graph_with_health()?;
        assert!(futures::FutureExt::now_or_never(graph.next()).is_none());
        timeout(Duration::from_secs(5), async {
            while health.get().last_problem != Some(SubscriptionProblem::Lagged) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;

        // Reads a single entry, which leaves room in the queue, and keeps the rest queued while the update after the
        // gap arrives.
        let first = timeout(Duration::from_secs(5), graph.next())
            .await?
            .expect("graph entry")?;
        assert_eq!(first.cursor.expect("cursor").block.0, "0");
        tokio::time::sleep(Duration::from_millis(800)).await;

        let blocks = timeout(Duration::from_secs(10), async {
            let mut blocks = Vec::new();
            while let Some(entry) = graph.next().await {
                let block: usize = entry?.cursor.expect("cursor").block.0.parse()?;
                blocks.push(block);
                if block == 2_000_000 {
                    return anyhow::Ok(blocks);
                }
            }
            anyhow::bail!("the stream ended before the resync arrived")
        })
        .await??;

        assert!(
            !blocks.contains(&1_000_000),
            "an update after the gap must not reach the consumer"
        );
        assert_eq!(
            requested_after(&server, 1),
            graph_cursor(SLOT_CHANNEL_CAPACITY - 1),
            "the resync must resume from the last entry the consumer received before the gap"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_resume_cursor_the_server_keeps_rejecting_falls_back_to_a_new_snapshot() -> Result<()> {
        let rejection = Step::Send("data: {\"data\":null,\"errors\":[{\"message\":\"cursor rejected\"}]}\n\n".into());
        let server = SseTestServer::start(vec![
            // The first request is the snapshot; its stream ends, and the three requests that resume from its cursor
            // are rejected.
            Connection::ok(vec![Step::Send(graph_event("OPEN", graph_cursor(10)))]),
            Connection::ok(vec![rejection.clone()]),
            Connection::ok(vec![rejection.clone()]),
            Connection::ok(vec![rejection]),
            Connection::ok(vec![Step::Send(graph_event("OPEN", graph_cursor(20))), Step::Hang]),
        ])
        .await?;
        let client = BlokliClient::new(
            server.url(),
            BlokliClientConfig {
                stream_reconnect_timeout: Duration::from_millis(50),
                subscription_stream_restart_delay: None,
                ..Default::default()
            },
        );
        let (mut graph, health) = client.subscribe_graph_with_health()?;
        let entry = timeout(Duration::from_secs(5), graph.next())
            .await?
            .expect("graph entry")?;
        assert_eq!(entry.cursor.expect("cursor").block.0, "10");

        let entry = timeout(Duration::from_secs(10), async {
            loop {
                match graph.next().await {
                    Some(Ok(entry)) => return Some(entry),
                    Some(Err(_)) => continue,
                    None => return None,
                }
            }
        })
        .await?
        .expect("graph entry after the fallback");
        assert_eq!(entry.cursor.expect("cursor").block.0, "20");
        assert_ne!(health.get().status, SubscriptionStatus::Rejected);

        assert_eq!(server.connections(), 5);
        assert!(requested_after(&server, 0).is_null());
        for index in 1..4 {
            assert_eq!(requested_after(&server, index), graph_cursor(10), "request {index}");
        }
        assert!(
            requested_after(&server, 4).is_null(),
            "the request after the rejections must start a new snapshot"
        );
        Ok(())
    }

    #[tokio::test]
    async fn reqwest_transport_returns_streaming_response_body() {
        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("GET", "/sse")
            .with_status(200)
            .with_header("Content-Type", "text/event-stream")
            .with_body("data: hello\n\n")
            .create_async()
            .await;

        let transport = ReqwestTransport::new(reqwest::Client::new());
        let request = launchdarkly_sdk_transport::Request::builder()
            .method("GET")
            .uri(format!("{}/sse", server.url()))
            .body(None)
            .expect("failed to build request");

        let response = transport.request(request).await.expect("request should succeed");
        let body_chunks: Vec<bytes::Bytes> = response
            .into_body()
            .try_collect()
            .await
            .expect("failed to collect response body");

        let body = body_chunks.into_iter().fold(Vec::new(), |mut acc, chunk| {
            acc.extend_from_slice(&chunk);
            acc
        });
        assert_eq!(body, b"data: hello\n\n");
    }

    #[tokio::test]
    async fn reqwest_transport_returns_error_for_invalid_request_uri() {
        let transport = ReqwestTransport::new(reqwest::Client::new());
        let request = launchdarkly_sdk_transport::Request::builder()
            .method("GET")
            .uri("/relative-only")
            .body(None)
            .expect("failed to build request");

        let error = match transport.request(request).await {
            Ok(_) => panic!("relative URI should fail"),
            Err(error) => error,
        };

        assert!(error.to_string().contains("builder error"));
    }

    #[test]
    fn try_new_reports_dns_override_errors_that_new_defers_to_the_first_request() {
        let hostless_url = url::Url::parse("data:text/plain,blokli").expect("valid URL");
        let cfg = BlokliClientConfig {
            dns_override: Some(BlokliDnsOverride {
                ip: IpAddr::from([203, 0, 113, 10]),
                port: Some(443),
            }),
            ..Default::default()
        };

        let lazy = BlokliClient::new(hostless_url.clone(), cfg.clone());
        assert!(lazy.query_client().is_err());
        assert!(BlokliClient::try_new(hostless_url, cfg).is_err());
    }

    #[test]
    fn graphql_url_appends_graphql_when_base_url_has_no_trailing_slash() {
        let client = BlokliClient::new(
            url::Url::parse("http://example.com/api").expect("valid URL"),
            BlokliClientConfig::default(),
        );

        let graphql_url = client.graphql_url().expect("graphql URL should be derived");

        assert_eq!(graphql_url.as_str(), "http://example.com/api/graphql");
    }

    #[test]
    fn graphql_url_preserves_trailing_slash() {
        let client = BlokliClient::new(
            url::Url::parse("http://example.com/api/").expect("valid URL"),
            BlokliClientConfig::default(),
        );

        let graphql_url = client.graphql_url().expect("graphql URL should be derived");

        assert_eq!(graphql_url.as_str(), "http://example.com/api/graphql");
    }

    #[test]
    fn response_to_data_returns_data_even_when_graphql_errors_are_present() {
        let response: GraphQlResponse<serde_json::Value> = serde_json::from_value(json!({
            "data": {
                "version": "1.2.3"
            },
            "errors": [
                {
                    "message": "partial failure"
                }
            ]
        }))
        .expect("response should deserialize");

        let data = response_to_data(response).expect("data should still be returned");

        assert_eq!(data["version"], "1.2.3");
    }

    #[test]
    fn response_to_data_merges_graphql_errors_when_data_is_missing() {
        let response: GraphQlResponse<serde_json::Value> = serde_json::from_value(json!({
            "errors": [
                {
                    "message": "first problem",
                    "locations": [{ "line": 1, "column": 2 }],
                    "path": ["query", "fieldA"]
                },
                {
                    "message": "second problem",
                    "locations": [{ "line": 3, "column": 4 }],
                    "path": ["query", "fieldB"]
                }
            ]
        }))
        .expect("response should deserialize");

        let error = response_to_data(response).expect_err("missing data should fail");

        match error.kind() {
            ErrorKind::GraphQLError(graphql_error) => {
                assert_eq!(graphql_error.message, "first problem, second problem");
                assert_eq!(graphql_error.locations.as_ref().map(Vec::len), Some(2));
                assert_eq!(graphql_error.path.as_ref().map(Vec::len), Some(4));
            }
            other => panic!("expected GraphQLError, got {other:?}"),
        }
    }

    #[test]
    fn response_to_data_returns_no_data_error_when_response_is_empty() {
        let response = GraphQlResponse::<serde_json::Value> {
            data: None,
            errors: None,
        };

        let error = response_to_data(response).expect_err("empty response should fail");

        assert!(matches!(error.kind(), ErrorKind::NoData));
    }

    #[tokio::test]
    async fn requests_include_schema_version_header() {
        let mut server = Server::new_async().await;
        let client = BlokliClient::new(server.url().parse().expect("valid URL"), BlokliClientConfig::default());

        let _mock = server
            .mock("POST", "/graphql")
            .match_header("x-blokli-schema-version", SCHEMA_VERSION.to_string().as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"data":{"version":"0.19.1"}}"#)
            .create_async()
            .await;

        client
            .query_version()
            .await
            .expect("request should include schema version header");
    }

    #[tokio::test]
    async fn queries_do_not_preflight_compatibility() {
        let mut server = Server::new_async().await;
        let client = BlokliClient::new(server.url().parse().expect("valid URL"), BlokliClientConfig::default());

        let version_mock = server
            .mock("POST", "/graphql")
            .match_body(Matcher::Regex("QueryVersion".into()))
            .expect(2)
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"data":{"version":"0.19.1"}}"#)
            .create_async()
            .await;

        client.query_version().await.expect("first query should succeed");
        client.query_version().await.expect("second query should succeed");

        version_mock.assert_async().await;
    }

    #[tokio::test]
    async fn submit_transaction_does_not_preflight_compatibility() {
        let mut server = Server::new_async().await;
        let client = BlokliClient::new(server.url().parse().expect("valid URL"), BlokliClientConfig::default());

        let mutation_mock = server
            .mock("POST", "/graphql")
            .match_body(Matcher::Regex("MutateSendTransaction".into()))
            .expect(1)
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                  "data": {
                    "sendTransaction": {
                      "__typename": "SendTransactionSuccess",
                      "transactionHash": "0x0101010101010101010101010101010101010101010101010101010101010101"
                    }
                  }
                }"#,
            )
            .create_async()
            .await;

        client
            .submit_transaction(&[0x42; 4])
            .await
            .expect("transaction submission should succeed");

        mutation_mock.assert_async().await;
    }
}
