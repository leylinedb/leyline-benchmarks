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
    pub category: &'static str,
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

/// The canonical LDBC SNB benchmark matrix: core OLTP/hub shapes plus explicit weak-point / adversarial shapes.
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
        // --- Core OLTP & hub shapes ---
        QueryCase {
            name: "point_lookup",
            category: "core",
            description: "Point lookup by key (index path, smallest read)",
            cypher: "MATCH (p:Person {key: $key}) RETURN p",
            params: params_one("key", str_param(person.clone())),
            is_write: false,
        },
        QueryCase {
            name: "hop1_knows",
            category: "core",
            description: "1-hop knows neighborhood (LIMIT 50)",
            cypher: "MATCH (p:Person {key: $key})-[:knows]->(f:Person) RETURN f.firstName, f.lastName LIMIT 50",
            params: params_one("key", str_param(person.clone())),
            is_write: false,
        },
        QueryCase {
            name: "hop2_knows_count",
            category: "core",
            description: "2-hop friends-of-friends distinct count",
            cypher: "MATCH (p:Person {key: $key})-[:knows]->()-[:knows]->(f:Person) RETURN count(DISTINCT f)",
            params: params_one("key", str_param(person.clone())),
            is_write: false,
        },
        QueryCase {
            name: "hub_tag_page",
            category: "core",
            description: "Super-node hub paginated read (LIMIT 100)",
            cypher: "MATCH (t:Tag {key: $key})<-[:hasTag]-(m) RETURN m.creationDate LIMIT 100",
            params: params_one("key", str_param(hot_tag.clone())),
            is_write: false,
        },
        QueryCase {
            name: "hub_tag_count",
            category: "core",
            description: "Super-node hub degree count",
            cypher: "MATCH (t:Tag {key: $key})<-[:hasTag]-(m) RETURN count(m)",
            params: params_one("key", str_param(hot_tag.clone())),
            is_write: false,
        },
        QueryCase {
            name: "forum_members_page",
            category: "core",
            description: "Forum members 1-hop page (LIMIT 100)",
            cypher: "MATCH (f:Forum {key: $key})-[:hasMember]->(p:Person) RETURN p.firstName LIMIT 100",
            params: params_one("key", str_param(forum)),
            is_write: false,
        },
        QueryCase {
            name: "filtered_scan",
            category: "core",
            description: "Unindexed predicate bounded scan over Person (LIMIT 10)",
            cypher: "MATCH (p:Person) WHERE p.birthday > $birthday RETURN p.firstName, p.birthday LIMIT 10",
            params: params_one("birthday", str_param(birthday)),
            is_write: false,
        },
        QueryCase {
            name: "sorted_page",
            category: "core",
            description: "ORDER BY + LIMIT 100 over Person (unindexed sort)",
            cypher: "MATCH (p:Person) RETURN p.firstName, p.lastName ORDER BY p.lastName LIMIT 100",
            params: BTreeMap::new(),
            is_write: false,
        },
        QueryCase {
            name: "label_count",
            category: "core",
            description: "Label count (metadata fast path)",
            cypher: "MATCH (c:Comment) RETURN count(c)",
            params: BTreeMap::new(),
            is_write: false,
        },
        QueryCase {
            name: "write_sync",
            category: "core",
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
        // --- Weak-point & adversarial shapes (honest stress tests) ---
        QueryCase {
            name: "weak_hop3_fanout",
            category: "weak_point",
            description: "3-hop knows fan-out distinct count (wide frontier & segment scatter)",
            cypher: "MATCH (p:Person {key: $key})-[:knows]->()-[:knows]->()-[:knows]->(f:Person) RETURN count(DISTINCT f)",
            params: params_one("key", str_param(person.clone())),
            is_write: false,
        },
        QueryCase {
            name: "weak_varlen_1_2",
            category: "weak_point",
            description: "Variable-length 1..2 hop knows distinct count",
            cypher: "MATCH (p:Person {key: $key})-[:knows*1..2]->(f:Person) RETURN count(DISTINCT f)",
            params: params_one("key", str_param(person)),
            is_write: false,
        },
        QueryCase {
            name: "weak_hub_orderby",
            category: "weak_point",
            description: "ORDER BY over a super-node hub's neighbors (sparse property block fetch / refusal limit)",
            cypher: "MATCH (t:Tag {key: $key})<-[:hasTag]-(m) RETURN m.key, m.creationDate ORDER BY m.creationDate DESC LIMIT 10",
            params: params_one("key", str_param(hot_tag)),
            is_write: false,
        },
        QueryCase {
            name: "weak_rare_unindexed_comment",
            category: "weak_point",
            description: "Rare unindexed predicate over Comment (tests S3 scan wall / timeout ceiling)",
            cypher: "MATCH (c:Comment) WHERE c.length > 1800 RETURN c.key, c.length LIMIT 10",
            params: BTreeMap::new(),
            is_write: false,
        },
        QueryCase {
            name: "weak_contains_scan",
            category: "weak_point",
            description: "Unindexed substring CONTAINS scan over Comment.content (priced full-column scan)",
            cypher: "MATCH (c:Comment) WHERE c.content CONTAINS 'About' RETURN c.key LIMIT 10",
            params: BTreeMap::new(),
            is_write: false,
        },
        QueryCase {
            name: "weak_global_hub_ranking",
            category: "weak_point",
            description: "Whole-graph hub aggregation (Tag <-[:hasTag]- m, top 10 by degree)",
            cypher: "MATCH (t:Tag)<-[:hasTag]-(m) RETURN t.name, count(m) ORDER BY count(m) DESC LIMIT 10",
            params: BTreeMap::new(),
            is_write: false,
        },
    ]
}
