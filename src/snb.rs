use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use leylinedb::ImportMapping;

pub const RAW_RELATIVE_PATH: &str = "graphs/csv/raw/composite-merged-fk";

pub const NODE_TYPES: &[&str] = &[
    "Person",
    "Forum",
    "Post",
    "Comment",
    "Organisation",
    "Place",
    "Tag",
    "TagClass",
];

pub const EDGE_TYPES: &[&str] = &[
    "Person_knows_Person",
    "Person_hasInterest_Tag",
    "Person_likes_Post",
    "Person_likes_Comment",
    "Person_studyAt_University",
    "Person_workAt_Company",
    "Forum_hasMember_Person",
    "Forum_hasTag_Tag",
    "Post_hasTag_Tag",
    "Comment_hasTag_Tag",
];

const FOREIGN_PREFIXES: &[&str] = &[
    "Location",
    "Creator",
    "Container",
    "Parent",
    "Moderator",
    "PartOf",
    "TypeTag",
    "SubclassOf",
];

#[derive(Clone, Debug)]
pub struct LocalDatasetFile {
    pub kind: String,
    pub upload_name: String,
    pub path: PathBuf,
    pub size_bytes: u64,
}

pub fn is_node_type(kind: &str) -> bool {
    NODE_TYPES.contains(&kind)
}

pub fn edge_relationship_name(kind: &str) -> Result<&str> {
    let parts: Vec<&str> = kind.split('_').collect();
    if parts.len() != 3 {
        bail!("expected edge directory name '<Src>_<rel>_<Dst>', got '{kind}'");
    }
    Ok(parts[1])
}

fn resolve_id_space(entity: &str) -> &str {
    match entity {
        "University" | "Company" => "Organisation",
        other => other,
    }
}

/// Convert an LDBC SNB raw CSV header line (pipe-delimited) into Leyline's Neo4j-style bulk header.
pub fn mapped_header(kind: &str, columns: &[String]) -> Result<String> {
    if is_node_type(kind) {
        let mapped: Vec<String> = columns
            .iter()
            .map(|c| {
                if c == "id" {
                    format!("id:ID({kind})")
                } else {
                    c.clone()
                }
            })
            .collect();
        return Ok(mapped.join("|"));
    }

    let parts: Vec<&str> = kind.split('_').collect();
    if parts.len() != 3 {
        bail!("expected edge type '<Src>_<rel>_<Dst>', got '{kind}'");
    }
    let src_space = resolve_id_space(parts[0]);
    let dst_space = resolve_id_space(parts[2]);

    let endpoints: Vec<&String> = columns
        .iter()
        .filter(|c| {
            c.ends_with("Id") && !FOREIGN_PREFIXES.iter().any(|prefix| c.starts_with(prefix))
        })
        .collect();

    if endpoints.len() != 2 {
        bail!(
            "expected exactly 2 endpoint columns for edge type '{kind}', found {endpoints:?} in {columns:?}"
        );
    }

    let start_col = endpoints[0].as_str();
    let end_col = endpoints[1].as_str();

    let mapped: Vec<String> = columns
        .iter()
        .map(|c| {
            if c == start_col {
                format!(":START_ID({src_space})")
            } else if c == end_col {
                format!(":END_ID({dst_space})")
            } else {
                c.clone()
            }
        })
        .collect();

    Ok(mapped.join("|"))
}

pub fn default_types() -> BTreeSet<String> {
    NODE_TYPES
        .iter()
        .chain(EDGE_TYPES.iter())
        .map(|s| (*s).to_string())
        .collect()
}

/// Discover all LDBC SNB raw CSV files under `<root>/graphs/csv/raw/composite-merged-fk/{static,dynamic}`.
pub fn discover_local_files(
    dataset_root: &Path,
    allowed_types: &BTreeSet<String>,
) -> Result<Vec<LocalDatasetFile>> {
    let raw_dir = if dataset_root.join(RAW_RELATIVE_PATH).is_dir() {
        dataset_root.join(RAW_RELATIVE_PATH)
    } else {
        dataset_root.to_path_buf()
    };

    let mut files = Vec::new();
    for section in ["static", "dynamic"] {
        let section_dir = raw_dir.join(section);
        if !section_dir.is_dir() {
            continue;
        }
        for type_entry in std::fs::read_dir(&section_dir)
            .with_context(|| format!("failed to read {}", section_dir.display()))?
        {
            let type_entry = type_entry?;
            if !type_entry.file_type()?.is_dir() {
                continue;
            }
            let kind = type_entry.file_name().to_string_lossy().to_string();
            if !allowed_types.contains(&kind) {
                continue;
            }
            for file_entry in std::fs::read_dir(type_entry.path())? {
                let file_entry = file_entry?;
                if !file_entry.file_type()?.is_file() {
                    continue;
                }
                let fname = file_entry.file_name().to_string_lossy().to_string();
                if !fname.ends_with(".csv") {
                    continue;
                }
                let size_bytes = file_entry.metadata()?.len();
                if size_bytes == 0 {
                    continue;
                }
                files.push(LocalDatasetFile {
                    upload_name: format!("{kind}__{fname}"),
                    kind: kind.clone(),
                    path: file_entry.path(),
                    size_bytes,
                });
            }
        }
    }

    files.sort_by(|a, b| a.upload_name.cmp(&b.upload_name));
    if files.is_empty() {
        bail!(
            "no SNB CSV files found under {} (expected {}/{{static,dynamic}}/<Type>/*.csv)",
            dataset_root.display(),
            RAW_RELATIVE_PATH
        );
    }
    Ok(files)
}

pub fn read_local_headers(files: &[LocalDatasetFile]) -> Result<BTreeMap<String, Vec<String>>> {
    let mut headers = BTreeMap::new();
    for f in files {
        if headers.contains_key(&f.kind) {
            continue;
        }
        let file =
            File::open(&f.path).with_context(|| format!("failed to open {}", f.path.display()))?;
        let mut reader = BufReader::new(file);
        let mut first_line = String::new();
        reader.read_line(&mut first_line)?;
        let cols: Vec<String> = first_line
            .trim_end_matches(['\r', '\n'])
            .split('|')
            .map(str::to_string)
            .collect();
        headers.insert(f.kind.clone(), cols);
    }
    Ok(headers)
}

/// Default LDBC SNB v0.5+ raw composite-merged-fk headers (used for S3-source imports when files are remote).
pub fn standard_snb_headers(types: &BTreeSet<String>) -> BTreeMap<String, Vec<String>> {
    let all: &[(&str, &[&str])] = &[
        (
            "Person",
            &[
                "creationDate",
                "deletionDate",
                "explicitlyDeleted",
                "id",
                "firstName",
                "lastName",
                "gender",
                "birthday",
                "locationIP",
                "browserUsed",
                "LocationCityId",
                "language",
                "email",
            ],
        ),
        (
            "Forum",
            &[
                "creationDate",
                "deletionDate",
                "explicitlyDeleted",
                "id",
                "title",
                "ModeratorPersonId",
            ],
        ),
        (
            "Post",
            &[
                "creationDate",
                "deletionDate",
                "explicitlyDeleted",
                "id",
                "imageFile",
                "locationIP",
                "browserUsed",
                "language",
                "content",
                "length",
                "CreatorPersonId",
                "ContainerForumId",
                "LocationCountryId",
            ],
        ),
        (
            "Comment",
            &[
                "creationDate",
                "deletionDate",
                "explicitlyDeleted",
                "id",
                "locationIP",
                "browserUsed",
                "content",
                "length",
                "CreatorPersonId",
                "LocationCountryId",
                "ParentPostId",
                "ParentCommentId",
            ],
        ),
        (
            "Organisation",
            &["id", "type", "name", "url", "LocationPlaceId"],
        ),
        ("Place", &["id", "name", "url", "type", "PartOfPlaceId"]),
        ("Tag", &["id", "name", "url", "TypeTagClassId"]),
        ("TagClass", &["id", "name", "url", "SubclassOfTagClassId"]),
        (
            "Person_knows_Person",
            &[
                "creationDate",
                "deletionDate",
                "explicitlyDeleted",
                "Person1Id",
                "Person2Id",
            ],
        ),
        (
            "Person_hasInterest_Tag",
            &["creationDate", "deletionDate", "PersonId", "TagId"],
        ),
        (
            "Person_likes_Post",
            &[
                "creationDate",
                "deletionDate",
                "explicitlyDeleted",
                "PersonId",
                "PostId",
            ],
        ),
        (
            "Person_likes_Comment",
            &[
                "creationDate",
                "deletionDate",
                "explicitlyDeleted",
                "PersonId",
                "CommentId",
            ],
        ),
        (
            "Person_studyAt_University",
            &[
                "creationDate",
                "deletionDate",
                "PersonId",
                "UniversityId",
                "classYear",
            ],
        ),
        (
            "Person_workAt_Company",
            &[
                "creationDate",
                "deletionDate",
                "PersonId",
                "CompanyId",
                "workFrom",
            ],
        ),
        (
            "Forum_hasMember_Person",
            &[
                "creationDate",
                "deletionDate",
                "explicitlyDeleted",
                "ForumId",
                "PersonId",
            ],
        ),
        (
            "Forum_hasTag_Tag",
            &["creationDate", "deletionDate", "ForumId", "TagId"],
        ),
        (
            "Post_hasTag_Tag",
            &["creationDate", "deletionDate", "PostId", "TagId"],
        ),
        (
            "Comment_hasTag_Tag",
            &["creationDate", "deletionDate", "CommentId", "TagId"],
        ),
    ];

    all.iter()
        .filter(|(k, _)| types.contains(*k))
        .map(|(k, cols)| {
            (
                (*k).to_string(),
                cols.iter().map(|c| (*c).to_string()).collect(),
            )
        })
        .collect()
}

pub fn build_import_mappings(
    headers: &BTreeMap<String, Vec<String>>,
    in_place_s3: bool,
) -> Result<Vec<ImportMapping>> {
    let mut out = Vec::with_capacity(headers.len());
    for (kind, cols) in headers {
        let pattern = if in_place_s3 {
            format!("*/{kind}/*.csv")
        } else {
            format!("{kind}__*")
        };
        let header = mapped_header(kind, cols)?;

        let mut builder = ImportMapping::builder().pattern(pattern).header(header);

        if is_node_type(kind) {
            builder = builder.labels(vec![kind.clone()]);
        } else {
            let rel = edge_relationship_name(kind)?;
            builder = builder.edge_type(rel.to_string());
        }

        out.push(builder.build()?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_person_node_header() {
        let cols: Vec<String> = vec!["creationDate", "id", "firstName", "LocationCityId"]
            .into_iter()
            .map(String::from)
            .collect();
        let h = mapped_header("Person", &cols).unwrap();
        assert_eq!(h, "creationDate|id:ID(Person)|firstName|LocationCityId");
    }

    #[test]
    fn maps_subtype_edge_header() {
        let cols: Vec<String> = vec!["PersonId", "UniversityId", "classYear"]
            .into_iter()
            .map(String::from)
            .collect();
        let h = mapped_header("Person_studyAt_University", &cols).unwrap();
        assert_eq!(h, ":START_ID(Person)|:END_ID(Organisation)|classYear");
    }

    #[test]
    fn maps_knows_edge_header() {
        let cols: Vec<String> = vec!["creationDate", "Person1Id", "Person2Id"]
            .into_iter()
            .map(String::from)
            .collect();
        let h = mapped_header("Person_knows_Person", &cols).unwrap();
        assert_eq!(h, "creationDate|:START_ID(Person)|:END_ID(Person)");
    }

    #[test]
    fn builds_upload_and_s3_mappings() {
        let types: BTreeSet<String> = ["Person", "Person_knows_Person"]
            .into_iter()
            .map(String::from)
            .collect();
        let headers = standard_snb_headers(&types);
        let upload = build_import_mappings(&headers, false).unwrap();
        assert_eq!(upload.len(), 2);
        let s3 = build_import_mappings(&headers, true).unwrap();
        assert!(s3.iter().any(|m| m.pattern == "*/Person/*.csv"));
        assert!(
            s3.iter()
                .any(|m| m.pattern == "*/Person_knows_Person/*.csv")
        );
    }
}
