use std::collections::BTreeMap;

use leylinedb::{QueryParameters, ResultValue};
use serde::{Deserialize, Serialize};

/// Sampled keys from an imported SNB graph, saved by `sample` and consumed by `matrix` & `ladder`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SampledKeys {
    pub graph_id: String,
    pub scale: String,
    pub person_keys: Vec<String>,
    pub tag_keys: Vec<String>,
    pub hot_tag_keys: Vec<String>,
    pub forum_keys: Vec<String>,
    pub sample_birthday: String,
}

#[derive(Clone, Debug)]
pub struct QueryCase {
    pub name: &'static str,
    pub description: &'static str,
    pub cypher: &'static str,
    pub params: QueryParameters,
    pub is_write: bool,
}

pub fn str_param(val: impl Into<String>) -> Option<ResultValue> {
    Some(ResultValue::String(val.into()))
}

pub fn int_param(val: i64) -> Option<ResultValue> {
    Some(ResultValue::Integer(val))
}

pub fn params_one(key: &str, val: Option<ResultValue>) -> QueryParameters {
    let mut map = BTreeMap::new();
    map.insert(key.to_string(), val);
    map
}

/// The canonical 10-shape LDBC SNB benchmark matrix (reads + super-node hubs + write-readback).
pub fn build_matrix_cases(keys: &SampledKeys, run_tag: &str) -> Vec<QueryCase> {
    let person = keys
        .person_keys
        .first()
        .cloned()
        .unwrap_or_else(|| "Person:933".to_string());
    let hot_tag = keys
        .hot_tag_keys
        .first()
        .or_else(|| keys.tag_keys.first())
        .cloned()
        .unwrap_or_else(|| "Tag:0".to_string());
    let forum = keys
        .forum_keys
        .first()
        .cloned()
        .unwrap_or_else(|| "Forum:0".to_string());
    let birthday = if keys.sample_birthday.is_empty() {
        "1985-01-01".to_string()
    } else {
        keys.sample_birthday.clone()
    };

    vec![
        QueryCase {
            name: "point_lookup",
            description: "Point lookup by key (index path, smallest read)",
            cypher: "MATCH (p:Person {key: $key}) RETURN p",
            params: params_one("key", str_param(person.clone())),
            is_write: false,
        },
        QueryCase {
            name: "hop1_knows",
            description: "1-hop knows neighborhood (LIMIT 50)",
            cypher: "MATCH (p:Person {key: $key})-[:knows]->(f:Person) RETURN f.firstName, f.lastName LIMIT 50",
            params: params_one("key", str_param(person.clone())),
            is_write: false,
        },
        QueryCase {
            name: "hop2_knows_count",
            description: "2-hop friends-of-friends distinct count",
            cypher: "MATCH (p:Person {key: $key})-[:knows]->()-[:knows]->(f:Person) RETURN count(DISTINCT f)",
            params: params_one("key", str_param(person.clone())),
            is_write: false,
        },
        QueryCase {
            name: "hub_tag_page",
            description: "Super-node hub paginated read (LIMIT 100)",
            cypher: "MATCH (t:Tag {key: $key})<-[:hasTag]-(m) RETURN m.creationDate LIMIT 100",
            params: params_one("key", str_param(hot_tag.clone())),
            is_write: false,
        },
        QueryCase {
            name: "hub_tag_count",
            description: "Super-node hub degree count",
            cypher: "MATCH (t:Tag {key: $key})<-[:hasTag]-(m) RETURN count(m)",
            params: params_one("key", str_param(hot_tag)),
            is_write: false,
        },
        QueryCase {
            name: "forum_members_page",
            description: "Forum members 1-hop page (LIMIT 100)",
            cypher: "MATCH (f:Forum {key: $key})-[:hasMember]->(p:Person) RETURN p.firstName LIMIT 100",
            params: params_one("key", str_param(forum)),
            is_write: false,
        },
        QueryCase {
            name: "filtered_scan",
            description: "Unindexed predicate bounded scan (LIMIT 10)",
            cypher: "MATCH (p:Person) WHERE p.birthday > $birthday RETURN p.firstName, p.birthday LIMIT 10",
            params: params_one("birthday", str_param(birthday)),
            is_write: false,
        },
        QueryCase {
            name: "sorted_page",
            description: "ORDER BY + LIMIT 100 over Person",
            cypher: "MATCH (p:Person) RETURN p.firstName, p.lastName ORDER BY p.lastName LIMIT 100",
            params: BTreeMap::new(),
            is_write: false,
        },
        QueryCase {
            name: "label_count",
            description: "Label count (metadata fast path)",
            cypher: "MATCH (c:Comment) RETURN count(c)",
            params: BTreeMap::new(),
            is_write: false,
        },
        QueryCase {
            name: "write_sync",
            description: "Synchronous node create + read-your-writes verification",
            cypher: "CREATE (b:BenchProbe {key: $key, run: $run})",
            params: {
                let mut m = BTreeMap::new();
                m.insert(
                    "key".to_string(),
                    str_param(format!("BenchProbe:{run_tag}")),
                );
                m.insert("run".to_string(), str_param(run_tag.to_string()));
                m
            },
            is_write: true,
        },
    ]
}
