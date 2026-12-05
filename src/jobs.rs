//! Running a statement as a query job and waiting for it.

use std::time::{Duration, Instant};

use leylinedb::{
    CreateQueryJobInput, GetQueryJobInput, LeylineClient, ListQueryJobResultsInput, QueryJobData,
    QueryJobResult, QueryJobStatus, QueryParameters, ResultRow, ResultValue,
};
use serde::{Deserialize, Serialize};

use crate::client::{ErrorDetail, describe_error};
use crate::pricing;

/// How one query job ended, as a report records it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct JobOutcome {
    pub query: String,
    pub job_id: Option<String>,
    /// `succeeded`, `failed`, `cancelled`, `createFailed`, `pollFailed` or `timedOut`.
    pub status: String,
    pub failure_reason: Option<String>,
    /// From submitting the job to first seeing it ended, as this client saw
    /// it: it includes up to one poll interval after the job ended.
    pub wall_ms: f64,
    /// From the job's `createdAt` to its last state change, by the service's
    /// clock: queueing and the run, with no polling delay.
    pub server_seconds: Option<f64>,
    pub estimated_read_units: Option<u64>,
    pub read_units: Option<u64>,
    pub estimated_customer_usd: Option<f64>,
    /// Rows a read job stored.
    pub row_count: Option<u64>,
    pub error: Option<ErrorDetail>,
}

impl JobOutcome {
    pub fn succeeded(&self) -> bool {
        self.status == "succeeded"
    }

    fn ended(query: &str, status: &str, started: Instant) -> Self {
        Self {
            query: query.to_string(),
            job_id: None,
            status: status.to_string(),
            failure_reason: None,
            wall_ms: started.elapsed().as_secs_f64() * 1000.0,
            server_seconds: None,
            estimated_read_units: None,
            read_units: None,
            estimated_customer_usd: None,
            row_count: None,
            error: None,
        }
    }
}

/// Submit `query` as a query job and poll until it ends or `timeout` passes.
/// The second value is the job as last read, when it was read at all.
pub async fn run_query_job(
    client: &LeylineClient,
    org_id: &str,
    graph_id: &str,
    query: &str,
    poll: Duration,
    timeout: Duration,
) -> (JobOutcome, Option<QueryJobData>) {
    let started = Instant::now();
    let input = match CreateQueryJobInput::builder()
        .organization_id(org_id.to_string())
        .graph_id(graph_id.to_string())
        .query(query.to_string())
        .build()
    {
        Ok(input) => input,
        Err(e) => {
            let mut outcome = JobOutcome::ended(query, "createFailed", started);
            outcome.failure_reason = Some(format!("invalid input: {e}"));
            return (outcome, None);
        }
    };
    let created = match client.create_query_job(input).await {
        Ok(out) => out,
        Err(err) => {
            let mut outcome = JobOutcome::ended(query, "createFailed", started);
            outcome.error = Some(describe_error(&err));
            return (outcome, None);
        }
    };
    let job_id = created.job.id.clone();

    loop {
        tokio::time::sleep(poll).await;
        let input = match GetQueryJobInput::builder()
            .organization_id(org_id.to_string())
            .graph_id(graph_id.to_string())
            .job_id(job_id.clone())
            .build()
        {
            Ok(input) => input,
            Err(e) => {
                let mut outcome = JobOutcome::ended(query, "pollFailed", started);
                outcome.job_id = Some(job_id);
                outcome.failure_reason = Some(format!("invalid input: {e}"));
                return (outcome, None);
            }
        };
        let job = match client.get_query_job(input).await {
            Ok(out) => out.job,
            Err(err) => {
                let mut outcome = JobOutcome::ended(query, "pollFailed", started);
                outcome.job_id = Some(job_id);
                outcome.error = Some(describe_error(&err));
                return (outcome, None);
            }
        };

        let ended = matches!(
            job.status,
            QueryJobStatus::Succeeded | QueryJobStatus::Failed | QueryJobStatus::Cancelled
        );
        if !ended && started.elapsed() < timeout {
            continue;
        }

        let status = if ended {
            job.status.as_str()
        } else {
            "timedOut"
        };
        let mut outcome = JobOutcome::ended(query, status, started);
        outcome.job_id = Some(job_id);
        if ended {
            outcome.server_seconds = Some(seconds_between(job.created_at, job.updated_at));
        }
        outcome.failure_reason = job
            .failure_reason
            .value()
            .map(|reason| reason.as_str().to_string());
        outcome.estimated_read_units = job.estimated_read_units.value().map(|v| *v as u64);
        outcome.read_units = job.read_units.value().map(|v| *v as u64);
        outcome.estimated_customer_usd = outcome.read_units.map(pricing::read_units_usd);
        outcome.row_count = match job.result.value() {
            Some(QueryJobResult::Rows(rows)) => Some(rows.row_count.max(0) as u64),
            _ => None,
        };
        return (outcome, Some(job));
    }
}

/// Seconds from one service timestamp to a later one; never negative.
pub fn seconds_between(
    from: chrono::DateTime<chrono::Utc>,
    to: chrono::DateTime<chrono::Utc>,
) -> f64 {
    (to - from).num_milliseconds().max(0) as f64 / 1000.0
}

/// The first page of a finished read job's rows.
pub async fn first_job_rows(
    client: &LeylineClient,
    org_id: &str,
    graph_id: &str,
    job_id: &str,
) -> Result<Vec<ResultRow>, ErrorDetail> {
    let input = ListQueryJobResultsInput::builder()
        .organization_id(org_id.to_string())
        .graph_id(graph_id.to_string())
        .job_id(job_id.to_string())
        .build()
        .map_err(|e| ErrorDetail {
            label: "invalid_request".to_string(),
            message: Some(e.to_string()),
            ..ErrorDetail::default()
        })?;
    client
        .list_query_job_results(input)
        .await
        .map(|out| out.rows)
        .map_err(|err| describe_error(&err))
}

/// Write a float as a Cypher literal that always has a decimal point and never an exponent.
pub fn cypher_float(value: f64) -> String {
    let mut text = format!("{value:.12}");
    while text.ends_with('0') && !text.ends_with(".0") {
        text.pop();
    }
    text
}

fn cypher_literal(value: &Option<ResultValue>) -> Option<String> {
    Some(match value {
        None => "null".to_string(),
        Some(ResultValue::String(s)) => {
            format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
        }
        Some(ResultValue::Integer(n)) => n.to_string(),
        Some(ResultValue::Float(f)) => cypher_float(*f),
        Some(ResultValue::Boolean(b)) => b.to_string(),
        _ => return None,
    })
}

/// Replace each `$name` in `cypher` with its value as a literal. A query job
/// takes no parameters, so a parameterised statement is inlined to run as one.
/// `None` when a value has no literal form or a parameter is missing.
pub fn inline_parameters(cypher: &str, params: &QueryParameters) -> Option<String> {
    let mut out = String::with_capacity(cypher.len() + 32);
    let mut rest = cypher;
    while let Some(pos) = rest.find('$') {
        out.push_str(&rest[..pos]);
        let after = &rest[pos + 1..];
        let len = after
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(after.len());
        let name = &after[..len];
        out.push_str(&cypher_literal(params.get(name)?)?);
        rest = &after[len..];
    }
    out.push_str(rest);
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn server_seconds_come_from_the_service_timestamps() {
        let at = |text: &str| {
            chrono::DateTime::parse_from_rfc3339(text)
                .unwrap()
                .with_timezone(&chrono::Utc)
        };
        let created = at("2026-01-01T00:00:00Z");
        assert_eq!(
            seconds_between(created, at("2026-01-01T00:01:30.500Z")),
            90.5
        );
        // Clock skew between two service hosts never yields a negative duration.
        assert_eq!(seconds_between(at("2026-01-01T00:00:01Z"), created), 0.0);
    }

    #[test]
    fn floats_are_plain_decimals() {
        assert_eq!(cypher_float(0.85), "0.85");
        assert_eq!(cypher_float(0.0), "0.0");
        assert_eq!(cypher_float(1.0), "1.0");
        assert_eq!(cypher_float(0.0001), "0.0001");
        assert_eq!(cypher_float(1e-7), "0.0000001");
        assert!(!cypher_float(1e-9).contains('e'));
    }

    #[test]
    fn parameters_are_inlined_as_literals() {
        let mut params: QueryParameters = BTreeMap::new();
        params.insert(
            "key".to_string(),
            Some(ResultValue::String("Person:933".to_string())),
        );
        params.insert(
            "key2".to_string(),
            Some(ResultValue::String("O'Brien \\ co".to_string())),
        );
        params.insert("n".to_string(), Some(ResultValue::Integer(7)));
        params.insert("x".to_string(), Some(ResultValue::Float(0.5)));
        params.insert("none".to_string(), None);

        assert_eq!(
            inline_parameters(
                "MATCH (p:Person {key: $key})-[:knows]-(f {key: $key2}) WHERE f.n > $n RETURN $x, $none",
                &params
            )
            .unwrap(),
            "MATCH (p:Person {key: 'Person:933'})-[:knows]-(f {key: 'O\\'Brien \\\\ co'}) WHERE f.n > 7 RETURN 0.5, null"
        );
        assert_eq!(inline_parameters("RETURN 1", &params).unwrap(), "RETURN 1");
        assert_eq!(inline_parameters("RETURN $missing", &params), None);
    }
}
