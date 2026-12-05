use std::collections::BTreeMap;

use clap::ValueEnum;
use leylinedb::{QueryParameters, ResultValue};
use serde::{Deserialize, Serialize};

use crate::meta::RunMetadata;

/// The number of shapes in the query matrix. The README states the same number.
pub const MATRIX_SHAPE_COUNT: usize = 24;

/// A key no import creates, for the negative lookup shape.
pub const MISSING_PERSON_KEY: &str = "Person:nonexistent-bench-key";

/// The sorted index the two index-dependent shapes need: `Person(creationDate)`.
pub const BENCH_INDEX_ID: &str = "bench-person-creation-date";
pub const BENCH_INDEX_LABEL: &str = "Person";
pub const BENCH_INDEX_PROPERTY: &str = "creationDate";

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct TagDegree {
    pub key: String,
    pub degree: i64,
}

/// How `sample` chose its keys, so a later reader can judge the working set.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct SamplingProvenance {
    /// `csv-reservoir` (uniform over the source files) or `key-prefix-strata`.
    pub method: String,
    pub seed: u64,
    /// Key-prefix strata that returned at least one Person key.
    pub person_strata_hit: usize,
    /// `global-degree-job`, `global-degree-interactive` or `stratified-degree-probe`.
    pub hot_tag_method: String,
    /// Whether the hot tags are the true top of every tag, or the top of a sample.
    pub hot_tags_exact: bool,
    pub hot_tag_degrees: Vec<TagDegree>,
    /// Candidate tags whose degree query failed during a degree probe. They are
    /// left out of the ranking, and a count that is refused is likely a large
    /// one: with failures here, the hot tags may not be the hottest sampled.
    #[serde(default)]
    pub hot_tag_probe_failures: usize,
    /// Sampled Person keys that were looked up in the graph, and how many were absent.
    pub person_keys_checked: usize,
    pub person_keys_missing: usize,
    /// Two-hop pair queries that failed. `common_neighbors` reads the pairs
    /// that were found; only with no pair at all does it fall back to two
    /// sampled persons, who are usually not two hops apart.
    #[serde(default)]
    pub person_pair_queries_failed: usize,
}

/// Sampled keys from an imported SNB graph, saved by `sample` and consumed by `matrix` & `ladder`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SampledKeys {
    pub graph_id: String,
    pub scale: String,
    pub person_keys: Vec<String>,
    pub tag_keys: Vec<String>,
    /// Tags ranked by incoming `hasTag` degree, hottest first.
    pub hot_tag_keys: Vec<String>,
    pub forum_keys: Vec<String>,
    pub sample_birthday: String,
    /// Two Persons two `knows` hops apart, for the common-neighbours shape.
    #[serde(default)]
    pub person_pairs: Vec<[String; 2]>,
    #[serde(default)]
    pub sampling: Option<SamplingProvenance>,
    #[serde(default)]
    pub run: Option<RunMetadata>,
}

/// Which key each trial of a shape uses.
#[derive(Clone, Copy, Debug, ValueEnum, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum KeyMode {
    /// A different sampled key on every trial: the latency of a working set.
    Rotate,
    /// The same key on every trial: the latency of one fully cached key.
    Hot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeySource {
    /// The statement takes no sampled key.
    Unkeyed,
    Person,
    /// `$key` and `$other`: two Persons, two hops apart when `sample` found such a pair.
    PersonPair,
    HotTag,
    Forum,
    /// A key that is not in the graph.
    MissingPerson,
}

#[derive(Clone, Debug)]
pub struct QueryCase {
    pub name: &'static str,
    pub category: &'static str,
    pub description: &'static str,
    pub cypher: &'static str,
    pub key_source: KeySource,
    /// Parameters that do not change from trial to trial.
    pub fixed_params: QueryParameters,
    pub is_write: bool,
    /// Runs only when the `Person(creationDate)` sorted index is ready.
    pub requires_index: bool,
    /// Runs with `keyset` pagination and fetches a second page.
    pub keyset: bool,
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

fn pick(pool: &[String], trial: usize, mode: KeyMode, fallback: &str) -> String {
    if pool.is_empty() {
        return fallback.to_string();
    }
    match mode {
        KeyMode::Hot => pool[0].clone(),
        KeyMode::Rotate => pool[trial % pool.len()].clone(),
    }
}

impl QueryCase {
    /// The parameters of one trial and the sampled key it reads.
    pub fn params_for(
        &self,
        keys: &SampledKeys,
        trial: usize,
        mode: KeyMode,
    ) -> (QueryParameters, Option<String>) {
        let mut params = self.fixed_params.clone();
        let key = match self.key_source {
            KeySource::Unkeyed => None,
            KeySource::Person => Some(pick(&keys.person_keys, trial, mode, "Person:933")),
            KeySource::Forum => Some(pick(&keys.forum_keys, trial, mode, "Forum:0")),
            KeySource::HotTag => {
                let pool = if keys.hot_tag_keys.is_empty() {
                    &keys.tag_keys
                } else {
                    &keys.hot_tag_keys
                };
                Some(pick(pool, trial, mode, "Tag:0"))
            }
            KeySource::MissingPerson => Some(MISSING_PERSON_KEY.to_string()),
            KeySource::PersonPair => {
                let (a, b) = if keys.person_pairs.is_empty() {
                    // No sampled pair: two persons half the pool apart. In hot
                    // mode both ends stay the same on every trial.
                    let first = match mode {
                        KeyMode::Hot => 0,
                        KeyMode::Rotate => trial,
                    };
                    let a = pick(&keys.person_keys, first, KeyMode::Rotate, "Person:933");
                    // With fewer than two keys there is no second sampled person.
                    let b = if keys.person_keys.len() < 2 {
                        "Person:1129".to_string()
                    } else {
                        let other = first + keys.person_keys.len() / 2;
                        pick(&keys.person_keys, other, KeyMode::Rotate, "Person:1129")
                    };
                    (a, b)
                } else {
                    let index = match mode {
                        KeyMode::Hot => 0,
                        KeyMode::Rotate => trial % keys.person_pairs.len(),
                    };
                    let pair = &keys.person_pairs[index];
                    (pair[0].clone(), pair[1].clone())
                };
                params.insert("other".to_string(), str_param(b));
                Some(a)
            }
        };
        if let Some(key) = &key {
            params.insert("key".to_string(), str_param(key.clone()));
        }
        (params, key)
    }
}

fn case(
    name: &'static str,
    category: &'static str,
    description: &'static str,
    cypher: &'static str,
    key_source: KeySource,
) -> QueryCase {
    QueryCase {
        name,
        category,
        description,
        cypher,
        key_source,
        fixed_params: BTreeMap::new(),
        is_write: false,
        requires_index: false,
        keyset: false,
    }
}

/// The LDBC SNB query matrix.
///
/// `Person_knows_Person` stores each friendship once (`Person1Id < Person2Id`),
/// so every `knows` step is written undirected, `-[:knows]-`. A directed step
/// would see only the friends with a larger id.
pub fn build_matrix_cases(keys: &SampledKeys) -> Vec<QueryCase> {
    let birthday = if keys.sample_birthday.is_empty() {
        "1985-01-01".to_string()
    } else {
        keys.sample_birthday.clone()
    };
    use KeySource::{Forum, HotTag, MissingPerson, Person, PersonPair, Unkeyed};

    vec![
        // --- Core OLTP and hub shapes ---
        case(
            "point_lookup",
            "core",
            "Point lookup by key (index path, smallest read)",
            "MATCH (p:Person {key: $key}) RETURN p",
            Person,
        ),
        case(
            "point_lookup_miss",
            "core",
            "Negative lookup: a key that is not in the graph (0 rows)",
            "MATCH (p:Person {key: $key}) RETURN p",
            MissingPerson,
        ),
        case(
            "hop1_knows",
            "core",
            "1-hop knows neighbourhood, undirected (LIMIT 50)",
            "MATCH (p:Person {key: $key})-[:knows]-(f:Person) RETURN f.firstName, f.lastName LIMIT 50",
            Person,
        ),
        case(
            "hop2_knows_count",
            "core",
            "2-hop friends-of-friends distinct count, undirected",
            "MATCH (p:Person {key: $key})-[:knows]-()-[:knows]-(f:Person) RETURN count(DISTINCT f)",
            Person,
        ),
        case(
            "hub_tag_page",
            "core",
            "Super-node hub paginated read (LIMIT 100)",
            "MATCH (t:Tag {key: $key})<-[:hasTag]-(m) RETURN m.creationDate LIMIT 100",
            HotTag,
        ),
        case(
            "hub_tag_count",
            "core",
            "Super-node hub degree count",
            "MATCH (t:Tag {key: $key})<-[:hasTag]-(m) RETURN count(m)",
            HotTag,
        ),
        case(
            "forum_members_page",
            "core",
            "Forum members 1-hop page (LIMIT 100)",
            "MATCH (f:Forum {key: $key})-[:hasMember]->(p:Person) RETURN p.firstName LIMIT 100",
            Forum,
        ),
        QueryCase {
            fixed_params: params_one("birthday", str_param(birthday)),
            ..case(
                "filtered_scan",
                "core",
                "Unindexed predicate bounded scan over Person (LIMIT 10)",
                "MATCH (p:Person) WHERE p.birthday > $birthday RETURN p.firstName, p.birthday LIMIT 10",
                Unkeyed,
            )
        },
        case(
            "sorted_page",
            "core",
            "ORDER BY + LIMIT 100 over an unindexed Person property",
            "MATCH (p:Person) RETURN p.firstName, p.lastName ORDER BY p.lastName LIMIT 100",
            Unkeyed,
        ),
        case(
            "label_count",
            "core",
            "Label count (metadata fast path)",
            "MATCH (c:Comment) RETURN count(c)",
            Unkeyed,
        ),
        QueryCase {
            is_write: true,
            ..case(
                "write_sync",
                "core",
                "Synchronous node create + read-your-writes verification",
                "CREATE (b:BenchProbe {key: $key, run: $run})",
                Unkeyed,
            )
        },
        // --- Multi-hop traversals over several edge types ---
        case(
            "ic_friend_recent_posts",
            "traversal",
            "LDBC IC2 style: newest posts by friends (knows, hasCreator; sort + LIMIT 20)",
            "MATCH (p:Person {key: $key})-[:knows]-(f:Person)<-[:hasCreator]-(m:Post) \
             RETURN f.firstName, f.lastName, m.key, m.creationDate ORDER BY m.creationDate DESC LIMIT 20",
            Person,
        ),
        case(
            "ic_replies_to_person",
            "traversal",
            "LDBC IC8 style: newest replies to a person's posts and their authors (hasCreator, replyOf)",
            "MATCH (p:Person {key: $key})<-[:hasCreator]-(m:Post)<-[:replyOf]-(c:Comment)-[:hasCreator]->(r:Person) \
             RETURN r.key, c.creationDate ORDER BY c.creationDate DESC LIMIT 20",
            Person,
        ),
        case(
            "ic_friend_countries",
            "traversal",
            "Friends grouped by country (knows, isLocatedIn, isPartOf)",
            "MATCH (p:Person {key: $key})-[:knows]-(f:Person)-[:isLocatedIn]->(city:Place)-[:isPartOf]->(country:Place) \
             RETURN country.name, count(f) ORDER BY count(f) DESC LIMIT 10",
            Person,
        ),
        case(
            "triangle_knows",
            "traversal",
            "Cyclic pattern: triangles through one person (each counted twice, once per direction)",
            "MATCH (p:Person {key: $key})-[:knows]-(a:Person)-[:knows]-(b:Person)-[:knows]-(p) RETURN count(*)",
            Person,
        ),
        case(
            "common_neighbors",
            "traversal",
            "Common knows neighbours of two persons (two anchored ends)",
            "MATCH (a:Person {key: $key})-[:knows]-(m:Person)-[:knows]-(b:Person {key: $other}) RETURN count(m)",
            PersonPair,
        ),
        // --- Index-dependent shapes (need the Person(creationDate) sorted index) ---
        QueryCase {
            requires_index: true,
            ..case(
                "sorted_page_indexed",
                "index",
                "ORDER BY + LIMIT 100 over an indexed Person property; compare with sorted_page",
                "MATCH (p:Person) RETURN p.key, p.creationDate ORDER BY p.creationDate LIMIT 100",
                Unkeyed,
            )
        },
        QueryCase {
            requires_index: true,
            keyset: true,
            ..case(
                "keyset_page",
                "index",
                "Keyset pagination over an indexed order: first page of 100, then the next page by cursor",
                "MATCH (p:Person) RETURN p.key, p.creationDate ORDER BY p.creationDate",
                Unkeyed,
            )
        },
        // --- Weak-point and adversarial shapes (honest stress tests) ---
        case(
            "weak_hop3_fanout",
            "weak_point",
            "3-hop knows fan-out distinct count, undirected (wide frontier)",
            "MATCH (p:Person {key: $key})-[:knows]-()-[:knows]-()-[:knows]-(f:Person) RETURN count(DISTINCT f)",
            Person,
        ),
        case(
            "weak_varlen_1_2",
            "weak_point",
            "Variable-length 1..2 hop knows distinct count, undirected",
            "MATCH (p:Person {key: $key})-[:knows*1..2]-(f:Person) RETURN count(DISTINCT f)",
            Person,
        ),
        case(
            "weak_hub_orderby",
            "weak_point",
            "ORDER BY over a super-node hub's neighbours (sparse property fetch / refusal limit)",
            "MATCH (t:Tag {key: $key})<-[:hasTag]-(m) RETURN m.key, m.creationDate ORDER BY m.creationDate DESC LIMIT 10",
            HotTag,
        ),
        case(
            "weak_rare_unindexed_comment",
            "weak_point",
            "Rare unindexed predicate over Comment (scan wall / timeout ceiling)",
            "MATCH (c:Comment) WHERE c.length > 1800 RETURN c.key, c.length LIMIT 10",
            Unkeyed,
        ),
        case(
            "weak_contains_scan",
            "weak_point",
            "Unindexed substring CONTAINS scan over Comment.content (priced full-column scan)",
            "MATCH (c:Comment) WHERE c.content CONTAINS 'About' RETURN c.key LIMIT 10",
            Unkeyed,
        ),
        case(
            "weak_global_hub_ranking",
            "weak_point",
            "Whole-graph hub aggregation (Tag <-[:hasTag]- m, top 10 by degree)",
            "MATCH (t:Tag)<-[:hasTag]-(m) RETURN t.name, count(m) ORDER BY count(m) DESC LIMIT 10",
            Unkeyed,
        ),
    ]
}

/// Every Cypher statement the read ladder sends. Kept here so one test covers
/// the direction of every `knows` step in the suite.
pub const LADDER_POINT: &str = "MATCH (p:Person {key: $key}) RETURN p.firstName, p.lastName";
pub const LADDER_HOP1: &str =
    "MATCH (p:Person {key: $key})-[:knows]-(f:Person) RETURN f.firstName LIMIT 50";
pub const LADDER_HUB: &str = "MATCH (t:Tag {key: $key})<-[:hasTag]-(m) RETURN count(m)";

#[cfg(test)]
pub fn test_keys() -> SampledKeys {
    SampledKeys {
        graph_id: "graph-1".to_string(),
        scale: "sf1".to_string(),
        person_keys: (0..40).map(|i| format!("Person:{i}")).collect(),
        tag_keys: (0..5).map(|i| format!("Tag:{i}")).collect(),
        hot_tag_keys: vec!["Tag:3".to_string(), "Tag:1".to_string()],
        forum_keys: vec!["Forum:7".to_string()],
        sample_birthday: "1984-06-01".to_string(),
        person_pairs: Vec::new(),
        sampling: None,
        run: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn key_of(params: &QueryParameters, name: &str) -> String {
        match params.get(name) {
            Some(Some(ResultValue::String(s))) => s.clone(),
            other => panic!("no string parameter {name}: {other:?}"),
        }
    }

    #[test]
    fn matrix_has_the_documented_number_of_distinct_shapes() {
        let cases = build_matrix_cases(&test_keys());
        assert_eq!(cases.len(), MATRIX_SHAPE_COUNT);
        let names: BTreeSet<&str> = cases.iter().map(|c| c.name).collect();
        assert_eq!(names.len(), MATRIX_SHAPE_COUNT);
        let readme = include_str!("../README.md");
        assert!(
            readme.contains(&format!("{MATRIX_SHAPE_COUNT} query shapes")),
            "README must state the shape count"
        );
        for case in &cases {
            assert!(
                readme.contains(&format!("`{}`", case.name)),
                "README lacks {}",
                case.name
            );
        }
    }

    #[test]
    fn every_knows_step_is_undirected() {
        let cases = build_matrix_cases(&test_keys());
        let mut statements: Vec<&str> = cases.iter().map(|c| c.cypher).collect();
        statements.extend([LADDER_POINT, LADDER_HOP1, LADDER_HUB]);
        let mut knows_steps = 0;
        for cypher in statements {
            let compact: String = cypher.split_whitespace().collect();
            for (pos, _) in compact.match_indices("[:knows") {
                knows_steps += 1;
                let close = pos + compact[pos..].find(']').unwrap();
                assert_eq!(&compact[pos - 1..pos], "-", "{cypher}");
                assert_ne!(&compact[pos - 2..pos], "<-", "{cypher}");
                assert!(compact[close + 1..].starts_with("-("), "{cypher}");
            }
        }
        assert_eq!(knows_steps, 15, "every knows step in the suite was checked");
    }

    #[test]
    fn required_shapes_are_present() {
        let cases = build_matrix_cases(&test_keys());
        let by_name = |name: &str| cases.iter().find(|c| c.name == name).unwrap();
        assert_eq!(
            by_name("point_lookup_miss").key_source,
            KeySource::MissingPerson
        );
        assert!(
            by_name("triangle_knows")
                .cypher
                .ends_with("-(p) RETURN count(*)")
        );
        assert!(by_name("common_neighbors").cypher.contains("$other"));
        assert!(by_name("keyset_page").keyset && by_name("keyset_page").requires_index);
        assert!(by_name("sorted_page_indexed").requires_index);
        assert!(!by_name("sorted_page").requires_index);
        // The heterogeneous traversals use edge types that a merged-fk import does not load.
        for edge in ["hasCreator", "replyOf", "isLocatedIn", "isPartOf"] {
            assert!(
                cases
                    .iter()
                    .any(|c| c.category == "traversal" && c.cypher.contains(edge)),
                "no traversal over {edge}"
            );
        }
        assert_eq!(cases.iter().filter(|c| c.is_write).count(), 1);
    }

    #[test]
    fn without_sampled_pairs_hot_mode_still_repeats_one_pair() {
        let mut keys = test_keys();
        assert!(keys.person_pairs.is_empty());
        let cases = build_matrix_cases(&keys);
        let pair = cases.iter().find(|c| c.name == "common_neighbors").unwrap();
        let ends = |keys: &SampledKeys, trial: usize, mode: KeyMode| {
            let (params, key) = pair.params_for(keys, trial, mode);
            assert_eq!(key.as_deref(), Some(key_of(&params, "key").as_str()));
            (key_of(&params, "key"), key_of(&params, "other"))
        };
        // Hot: the same two persons on every trial.
        let hot = ends(&keys, 0, KeyMode::Hot);
        assert_eq!(hot, ("Person:0".to_string(), "Person:20".to_string()));
        assert_eq!(ends(&keys, 1, KeyMode::Hot), hot);
        assert_eq!(ends(&keys, 7, KeyMode::Hot), hot);
        // Rotate: both ends move, and stay apart.
        assert_eq!(
            ends(&keys, 1, KeyMode::Rotate),
            ("Person:1".to_string(), "Person:21".to_string())
        );
        assert_eq!(
            ends(&keys, 39, KeyMode::Rotate),
            ("Person:39".to_string(), "Person:19".to_string())
        );
        // One sampled person is never paired with themselves.
        keys.person_keys.truncate(1);
        for mode in [KeyMode::Hot, KeyMode::Rotate] {
            let (key, other) = ends(&keys, 3, mode);
            assert_eq!(key, "Person:0");
            assert_ne!(other, key);
        }
    }

    #[test]
    fn hub_shapes_fall_back_to_sampled_tags_when_no_hot_tag_is_known() {
        let mut keys = test_keys();
        let cases = build_matrix_cases(&keys);
        let hub = cases.iter().find(|c| c.name == "hub_tag_count").unwrap();
        let key_at = |keys: &SampledKeys, trial: usize, mode: KeyMode| {
            let (params, key) = hub.params_for(keys, trial, mode);
            assert_eq!(key.as_deref(), Some(key_of(&params, "key").as_str()));
            key_of(&params, "key")
        };
        // The ranked hot tags are used while there are any.
        assert_eq!(key_at(&keys, 0, KeyMode::Rotate), "Tag:3");
        assert_eq!(key_at(&keys, 1, KeyMode::Rotate), "Tag:1");

        // An older keys file, or a ranking that found nothing: the sampled tags.
        keys.hot_tag_keys = Vec::new();
        let rotated: Vec<String> = (0..6).map(|t| key_at(&keys, t, KeyMode::Rotate)).collect();
        assert_eq!(
            rotated,
            ["Tag:0", "Tag:1", "Tag:2", "Tag:3", "Tag:4", "Tag:0"]
        );
        assert_eq!(key_at(&keys, 0, KeyMode::Hot), "Tag:0");
        assert_eq!(key_at(&keys, 4, KeyMode::Hot), "Tag:0");

        // No tag at all: one fixed key, in either mode.
        keys.tag_keys = Vec::new();
        assert_eq!(key_at(&keys, 3, KeyMode::Rotate), "Tag:0");
        assert_eq!(key_at(&keys, 3, KeyMode::Hot), "Tag:0");
    }

    #[test]
    fn rotate_uses_a_different_key_each_trial_and_hot_repeats_one() {
        let keys = test_keys();
        let cases = build_matrix_cases(&keys);
        let point = cases.iter().find(|c| c.name == "point_lookup").unwrap();

        let rotated: Vec<String> = (0..25)
            .map(|t| point.params_for(&keys, t, KeyMode::Rotate).1.unwrap())
            .collect();
        assert_eq!(rotated.iter().collect::<BTreeSet<_>>().len(), 25);

        let hot: BTreeSet<String> = (0..25)
            .map(|t| point.params_for(&keys, t, KeyMode::Hot).1.unwrap())
            .collect();
        assert_eq!(hot.len(), 1);
        assert!(hot.contains("Person:0"));

        // Hot tags rotate over the ranked hot list, never the cold tags.
        let hub = cases.iter().find(|c| c.name == "hub_tag_count").unwrap();
        let tags: BTreeSet<String> = (0..6)
            .map(|t| hub.params_for(&keys, t, KeyMode::Rotate).1.unwrap())
            .collect();
        assert_eq!(
            tags,
            BTreeSet::from(["Tag:1".to_string(), "Tag:3".to_string()])
        );
    }

    #[test]
    fn miss_and_pair_shapes_bind_their_keys() {
        let mut keys = test_keys();
        let cases = build_matrix_cases(&keys);
        let miss = cases
            .iter()
            .find(|c| c.name == "point_lookup_miss")
            .unwrap();
        let (params, key) = miss.params_for(&keys, 3, KeyMode::Rotate);
        assert_eq!(key.as_deref(), Some(MISSING_PERSON_KEY));
        assert_eq!(key_of(&params, "key"), MISSING_PERSON_KEY);

        let pair = cases.iter().find(|c| c.name == "common_neighbors").unwrap();
        let (params, _) = pair.params_for(&keys, 1, KeyMode::Rotate);
        assert_ne!(key_of(&params, "key"), key_of(&params, "other"));

        keys.person_pairs = vec![
            ["Person:5".to_string(), "Person:9".to_string()],
            ["Person:6".to_string(), "Person:2".to_string()],
        ];
        let (params, key) = pair.params_for(&keys, 1, KeyMode::Rotate);
        assert_eq!(key.as_deref(), Some("Person:6"));
        assert_eq!(key_of(&params, "other"), "Person:2");
        let (params, _) = pair.params_for(&keys, 1, KeyMode::Hot);
        assert_eq!(key_of(&params, "key"), "Person:5");

        let scan = cases.iter().find(|c| c.name == "filtered_scan").unwrap();
        let (params, key) = scan.params_for(&keys, 0, KeyMode::Rotate);
        assert_eq!(key, None);
        assert_eq!(key_of(&params, "birthday"), "1984-06-01");
    }

    #[test]
    fn older_key_files_still_load() {
        let json = r#"{"graph_id":"g","scale":"sf1","person_keys":["Person:1"],"tag_keys":[],
            "hot_tag_keys":[],"forum_keys":[],"sample_birthday":"1985-01-01"}"#;
        let keys: SampledKeys = serde_json::from_str(json).unwrap();
        assert!(keys.person_pairs.is_empty());
        assert!(keys.sampling.is_none());
    }
}
