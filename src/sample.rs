use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use clap::Args;
use leylinedb::{ExecuteQueryInput, LeylineClient, ResultValue};

use crate::client::ConnectionConfig;
use crate::import::write_json_file;
use crate::queries::SampledKeys;

#[derive(Args, Debug)]
pub struct SampleArgs {
    /// Graph ID to sample keys from.
    #[arg(long)]
    pub graph_id: String,

    /// Scale label (e.g., sf1, sf10, sf100).
    #[arg(long)]
    pub scale: String,

    /// Number of Person keys to sample.
    #[arg(long, default_value_t = 1000)]
    pub persons: usize,

    /// Number of Tag keys to sample.
    #[arg(long, default_value_t = 200)]
    pub tags: usize,

    /// Number of Forum keys to sample.
    #[arg(long, default_value_t = 200)]
    pub forums: usize,

    /// Output path for sampled keys JSON.
    #[arg(long)]
    pub out: PathBuf,
}

async fn query_strings(
    client: &LeylineClient,
    org_id: &str,
    graph_id: &str,
    cypher: &str,
) -> Result<Vec<String>> {
    let out = client
        .execute_query(
            ExecuteQueryInput::builder()
                .organization_id(org_id.to_string())
                .graph_id(graph_id.to_string())
                .query(cypher.to_string())
                .build()?,
        )
        .await
        .with_context(|| format!("sample query failed: {cypher}"))?;

    let mut values = Vec::with_capacity(out.rows.len());
    for row in out.rows {
        if let Some(Some(val)) = row.first() {
            match val {
                ResultValue::String(s) => values.push(s.clone()),
                ResultValue::Node(n) => values.push(n.key.clone()),
                _ => {}
            }
        }
    }
    Ok(values)
}

async fn query_count(
    client: &LeylineClient,
    org_id: &str,
    graph_id: &str,
    cypher: &str,
) -> Result<i64> {
    let out = client
        .execute_query(
            ExecuteQueryInput::builder()
                .organization_id(org_id.to_string())
                .graph_id(graph_id.to_string())
                .query(cypher.to_string())
                .build()?,
        )
        .await?;
    for row in out.rows {
        if let Some(Some(ResultValue::Integer(n))) = row.first() {
            return Ok(*n);
        }
    }
    Ok(0)
}

pub async fn run_sample(conn: &ConnectionConfig, args: SampleArgs) -> Result<()> {
    let client = conn.build_client(true, 8, 60)?;

    eprintln!("Sampling keys from graph {}...", args.graph_id);
    let person_keys = query_strings(
        &client,
        &conn.organization_id,
        &args.graph_id,
        &format!("MATCH (p:Person) RETURN p.key LIMIT {}", args.persons),
    )
    .await?;
    let tag_keys = query_strings(
        &client,
        &conn.organization_id,
        &args.graph_id,
        &format!("MATCH (t:Tag) RETURN t.key LIMIT {}", args.tags),
    )
    .await?;
    let forum_keys = query_strings(
        &client,
        &conn.organization_id,
        &args.graph_id,
        &format!("MATCH (f:Forum) RETURN f.key LIMIT {}", args.forums),
    )
    .await?;
    let birthdays = query_strings(
        &client,
        &conn.organization_id,
        &args.graph_id,
        "MATCH (p:Person) RETURN p.birthday LIMIT 10",
    )
    .await?;

    if person_keys.is_empty() {
        bail!("no Person nodes found in graph {}", args.graph_id);
    }

    // Rank first 25 sampled tags by incoming hasTag degree to find hot super-node hubs.
    let mut tag_degrees: Vec<(i64, String)> = Vec::new();
    for tag in tag_keys.iter().take(25) {
        let escaped = tag.replace('\'', "\\'");
        let deg = query_count(
            &client,
            &conn.organization_id,
            &args.graph_id,
            &format!("MATCH (t:Tag {{key: '{escaped}'}})<-[:hasTag]-(m) RETURN count(m)"),
        )
        .await
        .unwrap_or(0);
        tag_degrees.push((deg, tag.clone()));
    }
    tag_degrees.sort_by_key(|a| std::cmp::Reverse(a.0));
    let hot_tag_keys: Vec<String> = tag_degrees
        .iter()
        .take(10)
        .map(|(_, k)| k.clone())
        .collect();
    if let Some((top_deg, top_tag)) = tag_degrees.first() {
        eprintln!("Hottest sampled tag: {top_tag} (degree {top_deg})");
    }

    let sampled = SampledKeys {
        graph_id: args.graph_id,
        scale: args.scale,
        person_keys,
        tag_keys,
        hot_tag_keys,
        forum_keys,
        sample_birthday: birthdays
            .get(birthdays.len() / 2)
            .cloned()
            .unwrap_or_else(|| "1985-01-01".to_string()),
    };

    let json = serde_json::to_string_pretty(&sampled)?;
    write_json_file(&args.out, &json)?;
    eprintln!(
        "Saved {} persons, {} tags ({} hot), {} forums to {}",
        sampled.person_keys.len(),
        sampled.tag_keys.len(),
        sampled.hot_tag_keys.len(),
        sampled.forum_keys.len(),
        args.out.display()
    );
    Ok(())
}
