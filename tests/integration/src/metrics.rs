//! Optional scrape of bloklid's Prometheus metrics during a load run (`LOAD_METRICS_URL`).

use std::{collections::BTreeMap, time::Duration};

use anyhow::{Context, Result};
use reqwest::Client;
use serde::Serialize;
use tokio::{sync::oneshot, task::JoinHandle};
use tracing::warn;

const SCRAPE_TIMEOUT: Duration = Duration::from_secs(5);
const SAMPLE_INTERVAL: Duration = Duration::from_secs(5);

const CONNECTIONS: &str = "blokli_subscription_connections";
const ACTIVE: &str = "blokli_subscriptions_active";
const DELIVERED: &str = "blokli_subscription_events_delivered_total";
const LOST: &str = "blokli_subscription_events_lost_total";
const LATENCY: &str = "blokli_subscription_event_latency_seconds";
const FILL_RATIO: &str = "blokli_event_bus_fill_ratio";

/// Parsed Prometheus text exposition: series values summed over their labels, keyed by metric name, plus histogram
/// buckets keyed by metric name and upper bound.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Scrape {
    values: BTreeMap<String, f64>,
    buckets: BTreeMap<String, Vec<(f64, f64)>>,
}

/// Cumulative histogram: bucket upper bounds with cumulative counts, the sum and the count.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Histogram {
    pub buckets: Vec<(f64, f64)>,
    pub sum: f64,
    pub count: f64,
}

/// Parses the text exposition format. Comment lines and lines that do not parse are skipped.
pub fn parse_scrape(text: &str) -> Scrape {
    let mut scrape = Scrape::default();
    for line in text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let (series, value) = match line.rsplit_once(char::is_whitespace) {
            Some(parts) => parts,
            None => continue,
        };
        let Ok(value) = value.parse::<f64>() else { continue };
        let (name, labels) = match series.split_once('{') {
            Some((name, rest)) => (name, rest.trim_end_matches('}')),
            None => (series, ""),
        };
        if let Some(base) = name.strip_suffix("_bucket") {
            let le = labels.split(',').find_map(|label| {
                let (key, raw) = label.split_once('=')?;
                (key.trim() == "le").then(|| raw.trim().trim_matches('"').to_string())
            });
            let bound = match le.as_deref() {
                Some("+Inf") => Some(f64::INFINITY),
                Some(raw) => raw.parse::<f64>().ok(),
                None => None,
            };
            if let Some(bound) = bound {
                let entry = scrape.buckets.entry(base.to_string()).or_default();
                match entry.iter_mut().find(|(b, _)| *b == bound) {
                    Some((_, count)) => *count += value,
                    None => entry.push((bound, value)),
                }
            }
            continue;
        }
        *scrape.values.entry(name.to_string()).or_default() += value;
    }
    for buckets in scrape.buckets.values_mut() {
        buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
    }
    scrape
}

impl Scrape {
    /// Value of a gauge or counter, summed over its label sets.
    pub fn value(&self, name: &str) -> Option<f64> {
        self.values.get(name).copied()
    }

    /// The histogram `name`, if its buckets are present.
    pub fn histogram(&self, name: &str) -> Option<Histogram> {
        let buckets = self.buckets.get(name)?.clone();
        Some(Histogram {
            buckets,
            sum: self.value(&format!("{name}_sum")).unwrap_or_default(),
            count: self.value(&format!("{name}_count")).unwrap_or_default(),
        })
    }
}

impl Histogram {
    /// The histogram of observations made between `earlier` and `self`.
    pub fn since(&self, earlier: &Histogram) -> Histogram {
        let buckets = self
            .buckets
            .iter()
            .map(|(bound, count)| {
                let before = earlier
                    .buckets
                    .iter()
                    .find(|(b, _)| b == bound)
                    .map_or(0.0, |(_, c)| *c);
                (*bound, (count - before).max(0.0))
            })
            .collect();
        Histogram {
            buckets,
            sum: (self.sum - earlier.sum).max(0.0),
            count: (self.count - earlier.count).max(0.0),
        }
    }

    /// Estimates the quantile `q` (0 to 1) like Prometheus `histogram_quantile`: linear interpolation inside the
    /// bucket that holds the rank. A rank in the `+Inf` bucket returns the last finite bound.
    pub fn quantile(&self, q: f64) -> Option<f64> {
        let total = self.buckets.last().map(|(_, count)| *count)?;
        if total <= 0.0 {
            return None;
        }
        let rank = q.clamp(0.0, 1.0) * total;
        let mut lower_bound = 0.0;
        let mut lower_count = 0.0;
        for (bound, count) in &self.buckets {
            if *count >= rank {
                if bound.is_infinite() {
                    return Some(lower_bound);
                }
                let width = count - lower_count;
                if width <= 0.0 {
                    return Some(*bound);
                }
                return Some(lower_bound + (bound - lower_bound) * (rank - lower_count) / width);
            }
            lower_bound = *bound;
            lower_count = *count;
        }
        Some(lower_bound)
    }
}

/// Latency histogram of the run, in seconds.
#[derive(Clone, Debug, Serialize)]
pub struct LatencySummary {
    pub count: f64,
    pub sum_secs: f64,
    pub p50_secs: Option<f64>,
    pub p95_secs: Option<f64>,
    pub p99_secs: Option<f64>,
}

/// What the metrics endpoint reported over the run; fields are `None` when the metric is not exposed.
#[derive(Clone, Debug, Serialize)]
pub struct MetricsReport {
    pub samples: usize,
    pub connections_peak: Option<f64>,
    pub subscriptions_active_peak: Option<f64>,
    pub events_delivered_delta: Option<f64>,
    pub events_lost_delta: Option<f64>,
    pub event_latency: Option<LatencySummary>,
    pub event_bus_fill_ratio_peak: Option<f64>,
    /// `blokli_subscription_connections` at the last scrape, taken after the observer sessions are gone: the
    /// steady-state connection count.
    pub connections_final: Option<f64>,
    /// `(seconds since the first scrape, connections)` at every sample.
    pub connections_series: Vec<(f64, f64)>,
}

#[derive(Default)]
struct Peaks {
    samples: usize,
    connections: Option<f64>,
    active: Option<f64>,
    fill: Option<f64>,
    series: Vec<(f64, f64)>,
}

impl Peaks {
    fn record(&mut self, scrape: &Scrape, elapsed: Duration) {
        fn peak(slot: &mut Option<f64>, value: Option<f64>) {
            if let Some(value) = value {
                *slot = Some(slot.map_or(value, |current| current.max(value)));
            }
        }
        self.samples += 1;
        peak(&mut self.connections, scrape.value(CONNECTIONS));
        peak(&mut self.active, scrape.value(ACTIVE));
        peak(&mut self.fill, scrape.value(FILL_RATIO));
        if let Some(connections) = scrape.value(CONNECTIONS) {
            self.series.push((elapsed.as_secs_f64(), connections));
        }
    }
}

fn delta(after: &Scrape, before: &Scrape, name: &str) -> Option<f64> {
    Some((after.value(name)? - before.value(name).unwrap_or_default()).max(0.0))
}

/// Builds the report from the first and last scrape and the peaks seen in between.
fn summarize(before: &Scrape, after: &Scrape, peaks: &Peaks) -> MetricsReport {
    let event_latency = after.histogram(LATENCY).map(|histogram| {
        let run = match before.histogram(LATENCY) {
            Some(earlier) => histogram.since(&earlier),
            None => histogram,
        };
        LatencySummary {
            count: run.count,
            sum_secs: run.sum,
            p50_secs: run.quantile(0.5),
            p95_secs: run.quantile(0.95),
            p99_secs: run.quantile(0.99),
        }
    });
    MetricsReport {
        samples: peaks.samples,
        connections_peak: peaks.connections,
        subscriptions_active_peak: peaks.active,
        events_delivered_delta: delta(after, before, DELIVERED),
        events_lost_delta: delta(after, before, LOST),
        event_latency,
        event_bus_fill_ratio_peak: peaks.fill,
        connections_final: after.value(CONNECTIONS),
        connections_series: peaks.series.clone(),
    }
}

async fn scrape(client: &Client, url: &str) -> Result<Scrape> {
    let text = client
        .get(url)
        .send()
        .await
        .and_then(|response| response.error_for_status())
        .with_context(|| format!("metrics scrape of {url} failed"))?
        .text()
        .await
        .context("metrics response was not text")?;
    Ok(parse_scrape(&text))
}

/// Scrapes the endpoint once at the start, every few seconds while running, and once more when stopped.
pub struct MetricsScraper {
    stop: oneshot::Sender<()>,
    task: JoinHandle<Option<MetricsReport>>,
}

impl MetricsScraper {
    /// Starts scraping `url`. The first scrape happens here; when it fails no report is produced.
    pub async fn start(url: String) -> Self {
        let (stop, mut stopped) = oneshot::channel();
        let client = Client::builder().timeout(SCRAPE_TIMEOUT).build().unwrap_or_default();
        let before = scrape(&client, &url).await;
        let task = tokio::spawn(async move {
            let before = match before {
                Ok(before) => before,
                Err(error) => {
                    warn!(error = ?error, "metrics scrape disabled");
                    return None;
                }
            };
            let mut peaks = Peaks::default();
            let started = tokio::time::Instant::now();
            peaks.record(&before, started.elapsed());
            let mut ticker = tokio::time::interval(SAMPLE_INTERVAL);
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    _ = ticker.tick() => match scrape(&client, &url).await {
                        Ok(sample) => peaks.record(&sample, started.elapsed()),
                        Err(error) => warn!(error = ?error, "metrics sample failed"),
                    },
                }
            }
            match scrape(&client, &url).await {
                Ok(after) => {
                    peaks.record(&after, started.elapsed());
                    Some(summarize(&before, &after, &peaks))
                }
                Err(error) => {
                    warn!(error = ?error, "final metrics scrape failed");
                    None
                }
            }
        });
        Self { stop, task }
    }

    /// Takes the final scrape and returns the report, if the scrape worked.
    pub async fn finish(self) -> Option<MetricsReport> {
        let _ = self.stop.send(());
        self.task.await.ok().flatten()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEXT: &str = r#"# HELP blokli_subscription_event_latency_seconds latency
# TYPE blokli_subscription_event_latency_seconds histogram
blokli_subscription_event_latency_seconds_bucket{le="0.1",otel_scope_name="x"} 50
blokli_subscription_event_latency_seconds_bucket{le="0.5",otel_scope_name="x"} 90
blokli_subscription_event_latency_seconds_bucket{le="1",otel_scope_name="x"} 100
blokli_subscription_event_latency_seconds_bucket{le="+Inf",otel_scope_name="x"} 100
blokli_subscription_event_latency_seconds_sum{otel_scope_name="x"} 20.5
blokli_subscription_event_latency_seconds_count{otel_scope_name="x"} 100
blokli_subscription_connections 7
blokli_subscription_events_lost_total{otel_scope_name="x"} 3
"#;

    #[test]
    fn parses_values_and_histograms() {
        let scrape = parse_scrape(TEXT);
        let histogram = scrape.histogram(LATENCY).expect("histogram");

        assert_eq!(scrape.value(CONNECTIONS), Some(7.0));
        assert_eq!(scrape.value(LOST), Some(3.0));
        assert_eq!(histogram.count, 100.0);
        assert_eq!(histogram.sum, 20.5);
        assert_eq!(histogram.buckets.len(), 4);
    }

    #[test]
    fn quantiles_interpolate_inside_buckets() {
        let histogram = parse_scrape(TEXT).histogram(LATENCY).expect("histogram");

        assert_eq!(histogram.quantile(0.5), Some(0.1));
        // rank 95 lies in (0.5, 1], 5 of its 10 observations in
        assert!((histogram.quantile(0.95).expect("p95") - 0.75).abs() < 1e-9);
        assert_eq!(Histogram::default().quantile(0.5), None);
    }

    #[test]
    fn quantile_in_the_overflow_bucket_returns_the_last_finite_bound() {
        let histogram = Histogram {
            buckets: vec![(1.0, 0.0), (5.0, 1.0), (f64::INFINITY, 10.0)],
            ..Histogram::default()
        };

        assert_eq!(histogram.quantile(0.99), Some(5.0));
    }

    #[test]
    fn since_subtracts_the_earlier_scrape() {
        let after = parse_scrape(TEXT).histogram(LATENCY).expect("histogram");
        let before = Histogram {
            buckets: vec![(0.1, 50.0), (0.5, 50.0), (1.0, 50.0), (f64::INFINITY, 50.0)],
            sum: 5.0,
            count: 50.0,
        };
        let run = after.since(&before);

        assert_eq!(run.count, 50.0);
        assert_eq!(run.buckets[0], (0.1, 0.0));
        assert_eq!(run.quantile(0.5), Some(0.1 + (0.5 - 0.1) * 25.0 / 40.0));
    }
}
