//! The LDBC SNB dataset as this suite imports it: 8 node types and all 23 edge types.
//!
//! LDBC's Spark datagen writes the same graph in two foreign-key layouts:
//!
//! - `composite-projected-fk` writes every edge type as its own CSV directory.
//! - `composite-merged-fk` writes only the 10 many-to-many edge types as
//!   directories and keeps the other 13 as foreign-key columns on node files
//!   (`Post.CreatorPersonId`, `Comment.ParentPostId`, ...).
//!
//! An import maps one file to one node label or one edge type, so a merged
//! file imported as it is loses those 13 edge types and leaves most nodes
//! without a relationship. [`prepare_dataset`] rewrites a merged or raw-mode
//! dataset into clean projected CSVs first; [`mapped_header`] refuses a file
//! that still carries a foreign-key or deletion column.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use flate2::read::MultiGzDecoder;
use leylinedb::ImportMapping;
use rand::Rng;
use serde::{Deserialize, Serialize};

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

/// The end of LDBC datagen's default simulation window (2010-01-01 + 3 years).
pub const DEFAULT_SNAPSHOT_AT: &str = "2013-01-01";

const DELETION_COLUMNS: &[&str] = &["deletionDate", "explicitlyDeleted"];
const PREPARED_MANIFEST: &str = "prepared.json";
const IN_PROGRESS_MARKER: &str = ".prepare-in-progress";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Section {
    Static,
    Dynamic,
}

impl Section {
    pub fn dir(self) -> &'static str {
        match self {
            Section::Static => "static",
            Section::Dynamic => "dynamic",
        }
    }
}

/// Where a `composite-merged-fk` dataset keeps an edge type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergedSource {
    /// Its own edge directory, as in the projected layout.
    EdgeDir,
    /// A foreign-key column on a node file. `node_is_source` is false when the
    /// row's own `id` is the edge's target (`Forum -[containerOf]-> Post` is
    /// stored on the Post).
    ForeignKey {
        node: &'static str,
        column: &'static str,
        node_is_source: bool,
    },
}

/// One of the 23 LDBC SNB edge types.
#[derive(Clone, Copy, Debug)]
pub struct EdgeSpec {
    /// The datagen directory name, `<Source>_<relationship>_<Target>`.
    pub dir: &'static str,
    pub section: Section,
    /// The relationship type stored in the graph.
    pub rel: &'static str,
    /// Node ID spaces. `City` and `Country` are `Place`; `University` and
    /// `Company` are `Organisation`.
    pub src_space: &'static str,
    pub dst_space: &'static str,
    pub src_col: &'static str,
    pub dst_col: &'static str,
    /// Relationship property columns beyond `creationDate`.
    pub props: &'static [&'static str],
    pub merged: MergedSource,
}

const fn fk(node: &'static str, column: &'static str, node_is_source: bool) -> MergedSource {
    MergedSource::ForeignKey {
        node,
        column,
        node_is_source,
    }
}

#[allow(clippy::too_many_arguments)]
const fn edge(
    dir: &'static str,
    section: Section,
    rel: &'static str,
    src_space: &'static str,
    dst_space: &'static str,
    src_col: &'static str,
    dst_col: &'static str,
    props: &'static [&'static str],
    merged: MergedSource,
) -> EdgeSpec {
    EdgeSpec {
        dir,
        section,
        rel,
        src_space,
        dst_space,
        src_col,
        dst_col,
        props,
        merged,
    }
}

use MergedSource::EdgeDir;
use Section::{Dynamic, Static};

/// All 23 edge types of the LDBC SNB schema, with the columns datagen writes.
#[rustfmt::skip]
pub const EDGE_SPECS: &[EdgeSpec] = &[
    edge("Organisation_isLocatedIn_Place", Static, "isLocatedIn", "Organisation", "Place", "OrganisationId", "PlaceId", &[], fk("Organisation", "LocationPlaceId", true)),
    edge("Place_isPartOf_Place", Static, "isPartOf", "Place", "Place", "Place1Id", "Place2Id", &[], fk("Place", "PartOfPlaceId", true)),
    edge("Tag_hasType_TagClass", Static, "hasType", "Tag", "TagClass", "TagId", "TagClassId", &[], fk("Tag", "TypeTagClassId", true)),
    edge("TagClass_isSubclassOf_TagClass", Static, "isSubclassOf", "TagClass", "TagClass", "TagClass1Id", "TagClass2Id", &[], fk("TagClass", "SubclassOfTagClassId", true)),
    edge("Comment_hasCreator_Person", Dynamic, "hasCreator", "Comment", "Person", "CommentId", "PersonId", &[], fk("Comment", "CreatorPersonId", true)),
    edge("Comment_hasTag_Tag", Dynamic, "hasTag", "Comment", "Tag", "CommentId", "TagId", &[], EdgeDir),
    edge("Comment_isLocatedIn_Country", Dynamic, "isLocatedIn", "Comment", "Place", "CommentId", "CountryId", &[], fk("Comment", "LocationCountryId", true)),
    edge("Comment_replyOf_Comment", Dynamic, "replyOf", "Comment", "Comment", "Comment1Id", "Comment2Id", &[], fk("Comment", "ParentCommentId", true)),
    edge("Comment_replyOf_Post", Dynamic, "replyOf", "Comment", "Post", "CommentId", "PostId", &[], fk("Comment", "ParentPostId", true)),
    edge("Forum_containerOf_Post", Dynamic, "containerOf", "Forum", "Post", "ForumId", "PostId", &[], fk("Post", "ContainerForumId", false)),
    edge("Forum_hasMember_Person", Dynamic, "hasMember", "Forum", "Person", "ForumId", "PersonId", &[], EdgeDir),
    edge("Forum_hasModerator_Person", Dynamic, "hasModerator", "Forum", "Person", "ForumId", "PersonId", &[], fk("Forum", "ModeratorPersonId", true)),
    edge("Forum_hasTag_Tag", Dynamic, "hasTag", "Forum", "Tag", "ForumId", "TagId", &[], EdgeDir),
    edge("Person_hasInterest_Tag", Dynamic, "hasInterest", "Person", "Tag", "PersonId", "TagId", &[], EdgeDir),
    edge("Person_isLocatedIn_City", Dynamic, "isLocatedIn", "Person", "Place", "PersonId", "CityId", &[], fk("Person", "LocationCityId", true)),
    edge("Person_knows_Person", Dynamic, "knows", "Person", "Person", "Person1Id", "Person2Id", &[], EdgeDir),
    edge("Person_likes_Comment", Dynamic, "likes", "Person", "Comment", "PersonId", "CommentId", &[], EdgeDir),
    edge("Person_likes_Post", Dynamic, "likes", "Person", "Post", "PersonId", "PostId", &[], EdgeDir),
    edge("Person_studyAt_University", Dynamic, "studyAt", "Person", "Organisation", "PersonId", "UniversityId", &["classYear"], EdgeDir),
    edge("Person_workAt_Company", Dynamic, "workAt", "Person", "Organisation", "PersonId", "CompanyId", &["workFrom"], EdgeDir),
    edge("Post_hasCreator_Person", Dynamic, "hasCreator", "Post", "Person", "PostId", "PersonId", &[], fk("Post", "CreatorPersonId", true)),
    edge("Post_hasTag_Tag", Dynamic, "hasTag", "Post", "Tag", "PostId", "TagId", &[], EdgeDir),
    edge("Post_isLocatedIn_Country", Dynamic, "isLocatedIn", "Post", "Place", "PostId", "CountryId", &[], fk("Post", "LocationCountryId", true)),
];

pub fn is_node_type(kind: &str) -> bool {
    NODE_TYPES.contains(&kind)
}

pub fn edge_spec(kind: &str) -> Option<&'static EdgeSpec> {
    EDGE_SPECS.iter().find(|e| e.dir == kind)
}

fn node_section(kind: &str) -> Section {
    match kind {
        "Organisation" | "Place" | "Tag" | "TagClass" => Static,
        _ => Dynamic,
    }
}

/// The node property columns of a clean projected file, in datagen's order.
fn node_columns(kind: &str) -> &'static [&'static str] {
    match kind {
        "Person" => &[
            "creationDate",
            "id",
            "firstName",
            "lastName",
            "gender",
            "birthday",
            "locationIP",
            "browserUsed",
            "language",
            "email",
        ],
        "Forum" => &["creationDate", "id", "title"],
        "Post" => &[
            "creationDate",
            "id",
            "imageFile",
            "locationIP",
            "browserUsed",
            "language",
            "content",
            "length",
        ],
        "Comment" => &[
            "creationDate",
            "id",
            "locationIP",
            "browserUsed",
            "content",
            "length",
        ],
        "Organisation" => &["id", "type", "name", "url"],
        "Place" => &["id", "name", "url", "type"],
        "Tag" | "TagClass" => &["id", "name", "url"],
        _ => &[],
    }
}

/// Foreign-key columns a merged-fk node file of `kind` carries.
fn foreign_keys_of(kind: &str) -> impl Iterator<Item = (&'static EdgeSpec, &'static str, bool)> {
    EDGE_SPECS.iter().filter_map(move |spec| match spec.merged {
        MergedSource::ForeignKey {
            node,
            column,
            node_is_source,
        } if node == kind => Some((spec, column, node_is_source)),
        _ => None,
    })
}

fn is_foreign_key_column(kind: &str, column: &str) -> bool {
    foreign_keys_of(kind).any(|(_, fk_col, _)| fk_col == column)
}

/// Convert a clean LDBC SNB CSV header (pipe-delimited) into Leyline's
/// Neo4j-style bulk header. A node's `id` becomes its key in the type's ID
/// space; an edge's two endpoint columns become `:START_ID` and `:END_ID`.
pub fn mapped_header(kind: &str, columns: &[String]) -> Result<String> {
    if let Some(col) = columns
        .iter()
        .find(|c| DELETION_COLUMNS.contains(&c.as_str()))
    {
        bail!(
            "'{kind}' has a '{col}' column: this is a raw-mode file that still holds deleted rows. \
             Run `leyline-benchmarks prepare` (or `import --local-dir`, which prepares it) first"
        );
    }

    if is_node_type(kind) {
        if let Some(col) = columns.iter().find(|c| is_foreign_key_column(kind, c)) {
            bail!(
                "'{kind}' has the foreign-key column '{col}': this is a composite-merged-fk file. \
                 Imported as it is, that edge type would be lost. Run `leyline-benchmarks prepare` first"
            );
        }
        if !columns.iter().any(|c| c == "id") {
            bail!(
                "node type '{kind}' has no 'id' column; its columns are {}",
                columns.join(", ")
            );
        }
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

    let spec = edge_spec(kind).with_context(|| {
        format!("'{kind}' is not one of the 8 node or 23 edge types of LDBC SNB")
    })?;
    for needed in [spec.src_col, spec.dst_col] {
        if !columns.iter().any(|c| c == needed) {
            bail!(
                "edge type '{kind}' has no '{needed}' column; its columns are {}",
                columns.join(", ")
            );
        }
    }
    let mapped: Vec<String> = columns
        .iter()
        .map(|c| {
            if c == spec.src_col {
                format!(":START_ID({})", spec.src_space)
            } else if c == spec.dst_col {
                format!(":END_ID({})", spec.dst_space)
            } else {
                c.clone()
            }
        })
        .collect();
    Ok(mapped.join("|"))
}

/// Every node and edge type: 8 + 23.
pub fn default_types() -> BTreeSet<String> {
    NODE_TYPES
        .iter()
        .copied()
        .chain(EDGE_SPECS.iter().map(|e| e.dir))
        .map(str::to_string)
        .collect()
}

/// The header of a clean projected file of `kind`, as datagen's
/// `--mode bi --explode-edges` and [`prepare_dataset`] both write it.
pub fn standard_header(kind: &str) -> Option<Vec<String>> {
    if is_node_type(kind) {
        return Some(node_columns(kind).iter().map(|c| c.to_string()).collect());
    }
    let spec = edge_spec(kind)?;
    let mut cols = Vec::new();
    if spec.section == Dynamic {
        cols.push("creationDate".to_string());
    }
    cols.push(spec.src_col.to_string());
    cols.push(spec.dst_col.to_string());
    cols.extend(spec.props.iter().map(|p| p.to_string()));
    Some(cols)
}

/// Standard clean headers for S3-source imports, where the files are remote.
pub fn standard_snb_headers(types: &BTreeSet<String>) -> Result<BTreeMap<String, Vec<String>>> {
    types
        .iter()
        .map(|kind| {
            standard_header(kind)
                .map(|cols| (kind.clone(), cols))
                .with_context(|| format!("unknown SNB type '{kind}'"))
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
            let spec = edge_spec(kind).context("edge type vanished")?;
            builder = builder.edge_type(spec.rel.to_string());
        }

        out.push(builder.build()?);
    }
    Ok(out)
}

/// Which of the requested types a set of headers does not cover.
pub fn missing_types(
    headers: &BTreeMap<String, Vec<String>>,
    wanted: &BTreeSet<String>,
) -> Vec<String> {
    wanted
        .iter()
        .filter(|kind| !headers.contains_key(*kind))
        .cloned()
        .collect()
}

// ---------------------------------------------------------------------------
// Local datasets
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum FkLayout {
    CompositeProjectedFk,
    CompositeMergedFk,
}

impl std::fmt::Display for FkLayout {
    /// The layout's datagen name, as in its output path.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            FkLayout::CompositeProjectedFk => "composite-projected-fk",
            FkLayout::CompositeMergedFk => "composite-merged-fk",
        })
    }
}

/// What rows a dataset directory holds.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum SnapshotKind {
    /// Datagen `--mode bi`, `initial_snapshot/`: every row created before the
    /// bulk-load threshold. No deletion columns.
    BiInitialSnapshot,
    /// Datagen `--mode raw`: every row of the whole simulation, deleted ones
    /// included, with `deletionDate` columns.
    Raw,
    /// Written by `prepare`: clean projected files of the rows alive at one instant.
    Prepared,
}

impl std::fmt::Display for SnapshotKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            SnapshotKind::BiInitialSnapshot => "bi initial_snapshot",
            SnapshotKind::Raw => "raw mode",
            SnapshotKind::Prepared => "prepared",
        })
    }
}

#[derive(Clone, Debug)]
pub struct LocalDataset {
    /// The directory that holds `static/` and `dynamic/`.
    pub base: PathBuf,
    pub layout: FkLayout,
    pub snapshot: SnapshotKind,
}

impl LocalDataset {
    /// Whether the files must be rewritten before an import can map them.
    pub fn needs_prepare(&self) -> bool {
        self.layout == FkLayout::CompositeMergedFk || self.snapshot == SnapshotKind::Raw
    }
}

#[derive(Clone, Debug)]
pub struct LocalDatasetFile {
    pub kind: String,
    pub upload_name: String,
    pub path: PathBuf,
    pub size_bytes: u64,
}

fn has_sections(dir: &Path) -> bool {
    dir.join("static").is_dir() || dir.join("dynamic").is_dir()
}

fn is_gzip_path(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.ends_with(".gz"))
}

fn open_csv_reader(path: &Path, capacity: usize) -> Result<BufReader<Box<dyn Read>>> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let reader: Box<dyn Read> = if is_gzip_path(path) {
        Box::new(MultiGzDecoder::new(file))
    } else {
        Box::new(file)
    };
    Ok(BufReader::with_capacity(capacity, reader))
}

fn csv_files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    if !dir.is_dir() {
        return Ok(files);
    }
    for entry in
        std::fs::read_dir(dir).with_context(|| format!("failed to read {}", dir.display()))?
    {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if entry.file_type()?.is_file()
            && (name.ends_with(".csv") || name.ends_with(".csv.gz"))
            && !name.starts_with('.')
        {
            files.push(entry.path());
        }
    }
    files.sort();
    Ok(files)
}

fn read_header(path: &Path) -> Result<Vec<String>> {
    let mut first_line = String::new();
    open_csv_reader(path, 64 * 1024)?.read_line(&mut first_line)?;
    Ok(first_line
        .trim_end_matches(['\r', '\n'])
        .split('|')
        .map(str::to_string)
        .collect())
}

fn first_header(base: &Path, section: Section, kind: &str) -> Result<Option<Vec<String>>> {
    match csv_files(&base.join(section.dir()).join(kind))?.first() {
        Some(path) => Ok(Some(read_header(path)?)),
        None => Ok(None),
    }
}

/// What `prepare` recorded about the directory it wrote: `None` when `base`
/// has no manifest and so is not a `prepare` output. A manifest that cannot be
/// read is an error, because a guess would misstate which rows the files hold.
pub fn read_prepare_manifest(base: &Path) -> Result<Option<PrepareSummary>> {
    let manifest = base.join(PREPARED_MANIFEST);
    if !manifest.is_file() {
        return Ok(None);
    }
    let text = std::fs::read_to_string(&manifest)
        .with_context(|| format!("failed to read {}", manifest.display()))?;
    let summary = serde_json::from_str(&text).with_context(|| {
        format!(
            "{} is not a manifest `prepare` wrote; run `prepare` again",
            manifest.display()
        )
    })?;
    Ok(Some(summary))
}

/// Decide layout and snapshot kind of a directory that holds `static/` and `dynamic/`.
fn classify(base: &Path) -> Result<LocalDataset> {
    if base.join(IN_PROGRESS_MARKER).exists() {
        bail!(
            "{} holds the unfinished output of an interrupted `prepare`; run `prepare` again",
            base.display()
        );
    }
    let projected_only = EDGE_SPECS
        .iter()
        .filter(|e| e.merged != EdgeDir)
        .any(|e| base.join(e.section.dir()).join(e.dir).is_dir());
    let layout = if projected_only {
        FkLayout::CompositeProjectedFk
    } else {
        FkLayout::CompositeMergedFk
    };

    let mut raw = false;
    for kind in ["Person", "Forum", "Post", "Comment", "Person_knows_Person"] {
        if let Some(header) = first_header(base, Dynamic, kind)? {
            raw = header.iter().any(|c| c == "deletionDate");
            break;
        }
    }
    let snapshot = if raw {
        SnapshotKind::Raw
    } else if base.join(PREPARED_MANIFEST).is_file() {
        SnapshotKind::Prepared
    } else {
        SnapshotKind::BiInitialSnapshot
    };
    Ok(LocalDataset {
        base: base.to_path_buf(),
        layout,
        snapshot,
    })
}

/// Find the SNB CSVs under a datagen output directory.
///
/// A projected layout is preferred over a merged one, and a `bi` initial
/// snapshot over `raw`, when a directory holds several. `root` may also be the
/// directory that holds `static/` and `dynamic/` itself, such as the output of
/// `prepare`.
pub fn resolve_local_dataset(root: &Path) -> Result<LocalDataset> {
    if has_sections(root) {
        return classify(root);
    }
    let candidates = [
        "graphs/csv/bi/composite-projected-fk/initial_snapshot",
        "graphs/csv/raw/composite-projected-fk",
        "graphs/csv/bi/composite-merged-fk/initial_snapshot",
        "graphs/csv/raw/composite-merged-fk",
        "initial_snapshot",
    ];
    for rel in candidates {
        let dir = root.join(rel);
        if has_sections(&dir) {
            return classify(&dir);
        }
    }
    bail!(
        "no SNB CSV dataset under {} (expected graphs/csv/{{bi,raw}}/composite-{{projected,merged}}-fk/ \
         or a directory with static/ and dynamic/)",
        root.display()
    )
}

/// List the CSV files of the requested types under a dataset's `static/` and `dynamic/`.
pub fn discover_local_files(
    base: &Path,
    allowed_types: &BTreeSet<String>,
) -> Result<Vec<LocalDatasetFile>> {
    let mut files = Vec::new();
    for section in ["static", "dynamic"] {
        let section_dir = base.join(section);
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
            for path in csv_files(&type_entry.path())? {
                let size_bytes = std::fs::metadata(&path)?.len();
                if size_bytes == 0 {
                    continue;
                }
                let fname = path
                    .file_name()
                    .map(|n| n.to_string_lossy().to_string())
                    .unwrap_or_default();
                files.push(LocalDatasetFile {
                    upload_name: format!("{kind}__{fname}"),
                    kind: kind.clone(),
                    path,
                    size_bytes,
                });
            }
        }
    }

    files.sort_by(|a, b| a.upload_name.cmp(&b.upload_name));
    if files.is_empty() {
        bail!(
            "no SNB CSV files found under {} (expected {{static,dynamic}}/<Type>/*.csv)",
            base.display()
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
        headers.insert(f.kind.clone(), read_header(&f.path)?);
    }
    Ok(headers)
}

// ---------------------------------------------------------------------------
// Snapshot filter
// ---------------------------------------------------------------------------

/// The instant a raw-mode dataset is cut at. A row is kept when it was created
/// before the instant and not deleted before it, the rule datagen itself uses
/// for a snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotCutoff {
    millis: i64,
    /// `YYYY-MM-DDTHH:MM:SS.mmm+00:00`, the format datagen writes.
    canonical: String,
}

impl SnapshotCutoff {
    /// Accepts a date (`2013-01-01`, midnight UTC) or an RFC 3339 instant.
    pub fn parse(text: &str) -> Result<Self> {
        let instant: DateTime<Utc> = if let Ok(date) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
            date.and_hms_opt(0, 0, 0).context("invalid date")?.and_utc()
        } else {
            DateTime::parse_from_rfc3339(text)
                .with_context(|| {
                    format!("'{text}' is neither a date (YYYY-MM-DD) nor an RFC 3339 instant")
                })?
                .with_timezone(&Utc)
        };
        Ok(Self {
            millis: instant.timestamp_millis(),
            canonical: instant
                .to_rfc3339_opts(SecondsFormat::Millis, false)
                .replace('Z', "+00:00"),
        })
    }

    pub fn as_str(&self) -> &str {
        &self.canonical
    }

    /// Order a datagen timestamp cell against the cutoff.
    fn cmp_cell(&self, cell: &[u8]) -> Result<std::cmp::Ordering> {
        // Datagen's default format is fixed width in UTC, so it orders as text.
        if cell.len() == self.canonical.len() && cell.ends_with(b"+00:00") {
            return Ok(cell.cmp(self.canonical.as_bytes()));
        }
        let text = std::str::from_utf8(cell).context("timestamp is not UTF-8")?;
        // `--epoch-millis` writes integers.
        let millis = if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
            text.parse::<i64>()?
        } else {
            DateTime::parse_from_rfc3339(text)
                .with_context(|| format!("unreadable timestamp '{text}'"))?
                .timestamp_millis()
        };
        Ok(millis.cmp(&self.millis))
    }

    /// Whether a row with these dates is in the snapshot.
    pub fn is_alive(&self, creation: Option<&[u8]>, deletion: Option<&[u8]>) -> Result<bool> {
        use std::cmp::Ordering::Less;
        if let Some(creation) = creation
            && self.cmp_cell(creation)? != Less
        {
            return Ok(false);
        }
        if let Some(deletion) = deletion
            && self.cmp_cell(deletion)? == Less
        {
            return Ok(false);
        }
        Ok(true)
    }
}

// ---------------------------------------------------------------------------
// prepare: merged-fk and raw-mode datasets become clean projected CSVs
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TypeCounts {
    pub rows_read: u64,
    pub rows_written: u64,
    /// Rows outside the snapshot: created at or after it, or deleted before it.
    pub rows_not_in_snapshot: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PrepareSummary {
    pub cli_version: String,
    pub source_layout: FkLayout,
    pub source_snapshot: SnapshotKind,
    /// The instant raw rows were cut at; absent when the source had no deletion columns.
    pub snapshot_at: Option<String>,
    /// A digest of the source's file names and sizes, so that output made from
    /// one dataset is never reused for another. It holds no path.
    #[serde(default)]
    pub source_fingerprint: String,
    pub node_types: usize,
    pub edge_types: usize,
    /// Edge types written from foreign-key columns of node files.
    pub edge_types_projected_from_foreign_keys: Vec<String>,
    pub counts: BTreeMap<String, TypeCounts>,
}

/// A digest of the names and sizes of every CSV under a dataset's `static/`
/// and `dynamic/`, relative to its base.
pub fn source_fingerprint(base: &Path) -> Result<String> {
    let mut entries: Vec<(String, u64)> = Vec::new();
    for section in [Section::Static, Section::Dynamic] {
        let section_dir = base.join(section.dir());
        if !section_dir.is_dir() {
            continue;
        }
        for type_entry in std::fs::read_dir(&section_dir)? {
            let type_dir = type_entry?.path();
            if !type_dir.is_dir() {
                continue;
            }
            for file in csv_files(&type_dir)? {
                let relative = file
                    .strip_prefix(base)
                    .unwrap_or(&file)
                    .to_string_lossy()
                    .to_string();
                entries.push((relative, std::fs::metadata(&file)?.len()));
            }
        }
    }
    entries.sort();
    // FNV-1a over the sorted list.
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    let mut feed = |bytes: &[u8]| {
        for byte in bytes {
            hash = (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    for (name, size) in &entries {
        feed(name.as_bytes());
        feed(&[0]);
        feed(&size.to_le_bytes());
    }
    Ok(format!("{hash:016x}-{}", entries.len()))
}

/// Byte ranges of the pipe-separated fields of `row`.
fn split_ranges(row: &[u8], out: &mut Vec<(usize, usize)>) {
    out.clear();
    let mut start = 0;
    for (i, byte) in row.iter().enumerate() {
        if *byte == b'|' {
            out.push((start, i));
            start = i + 1;
        }
    }
    out.push((start, row.len()));
}

fn trim_line_end(line: &[u8]) -> &[u8] {
    let mut end = line.len();
    while end > 0 && (line[end - 1] == b'\n' || line[end - 1] == b'\r') {
        end -= 1;
    }
    &line[..end]
}

fn write_row<'a>(
    out: &mut impl Write,
    cells: impl Iterator<Item = &'a [u8]>,
) -> std::io::Result<()> {
    for (i, cell) in cells.enumerate() {
        if i > 0 {
            out.write_all(b"|")?;
        }
        out.write_all(cell)?;
    }
    out.write_all(b"\n")
}

fn create_writer(path: &Path) -> Result<BufWriter<File>> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file =
        File::create(path).with_context(|| format!("failed to create {}", path.display()))?;
    Ok(BufWriter::with_capacity(1 << 20, file))
}

struct FkOutput {
    spec: &'static EdgeSpec,
    column: usize,
    node_is_source: bool,
    writer: BufWriter<File>,
    counts: TypeCounts,
}

/// Rewrite one source file of `kind` into clean projected files under `out_base`.
fn prepare_file(
    kind: &str,
    section: Section,
    src: &Path,
    out_base: &Path,
    layout: FkLayout,
    cutoff: &SnapshotCutoff,
    counts: &mut BTreeMap<String, TypeCounts>,
) -> Result<()> {
    let mut reader = open_csv_reader(src, 1 << 20)?;
    let mut line = Vec::new();
    if reader.read_until(b'\n', &mut line)? == 0 {
        return Ok(());
    }
    let header: Vec<String> = String::from_utf8(trim_line_end(&line).to_vec())
        .with_context(|| format!("{}: header is not UTF-8", src.display()))?
        .split('|')
        .map(str::to_string)
        .collect();
    let col = |name: &str| header.iter().position(|c| c == name);
    let creation = col("creationDate");
    let deletion = col("deletionDate");
    let raw_fname = src
        .file_name()
        .context("source file has no name")?
        .to_string_lossy();
    let out_fname = raw_fname.strip_suffix(".gz").unwrap_or(&raw_fname);
    let fname = std::ffi::OsStr::new(out_fname);

    // Foreign-key columns to project. A merged node file must have all of them.
    let mut fk_outputs = Vec::new();
    if is_node_type(kind) {
        for (spec, column, node_is_source) in foreign_keys_of(kind) {
            match col(column) {
                Some(idx) => {
                    let path = out_base.join(spec.section.dir()).join(spec.dir).join(fname);
                    let mut writer = create_writer(&path)?;
                    let head = standard_header(spec.dir).context("edge header")?;
                    writeln!(writer, "{}", head.join("|"))?;
                    fk_outputs.push(FkOutput {
                        spec,
                        column: idx,
                        node_is_source,
                        writer,
                        counts: TypeCounts::default(),
                    });
                }
                None if layout == FkLayout::CompositeMergedFk => bail!(
                    "{}: composite-merged-fk '{kind}' file has no '{column}' column for edge type {}",
                    src.display(),
                    spec.dir
                ),
                None => {}
            }
        }
    }
    let id_col = if is_node_type(kind) {
        Some(col("id").with_context(|| format!("{}: no 'id' column", src.display()))?)
    } else {
        None
    };

    // Columns that survive: everything but deletion and foreign-key columns.
    let keep: Vec<usize> = (0..header.len())
        .filter(|i| {
            !DELETION_COLUMNS.contains(&header[*i].as_str())
                && !fk_outputs.iter().any(|f| f.column == *i)
        })
        .collect();
    let mut writer = create_writer(&out_base.join(section.dir()).join(kind).join(fname))?;
    let kept_header: Vec<&str> = keep.iter().map(|i| header[*i].as_str()).collect();
    writeln!(writer, "{}", kept_header.join("|"))?;

    let mut own = TypeCounts::default();
    let mut ranges: Vec<(usize, usize)> = Vec::with_capacity(header.len());
    let mut line_no = 1u64;
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            break;
        }
        line_no += 1;
        let row = trim_line_end(&line);
        if row.is_empty() {
            continue;
        }
        split_ranges(row, &mut ranges);
        if ranges.len() != header.len() {
            bail!(
                "{}:{line_no}: {} fields where the header has {}. A quoted field that holds '|' or a \
                 line break is not supported; regenerate the dataset as composite-projected-fk",
                src.display(),
                ranges.len(),
                header.len()
            );
        }
        let field = |i: usize| &row[ranges[i].0..ranges[i].1];
        own.rows_read += 1;
        let alive = cutoff
            .is_alive(
                creation.filter(|_| deletion.is_some()).map(field),
                deletion.map(field),
            )
            .with_context(|| format!("{}:{line_no}", src.display()))?;
        if !alive {
            own.rows_not_in_snapshot += 1;
            continue;
        }

        write_row(&mut writer, keep.iter().map(|i| field(*i)))?;
        own.rows_written += 1;

        for fk in &mut fk_outputs {
            let target = field(fk.column);
            fk.counts.rows_read += 1;
            // An empty cell is a relationship the row does not have, such as
            // a Comment that replies to a Comment and so has no parent Post.
            if target.is_empty() {
                continue;
            }
            let id = field(id_col.context("node id column")?);
            let (src_cell, dst_cell) = if fk.node_is_source {
                (id, target)
            } else {
                (target, id)
            };
            let created =
                (fk.spec.section == Dynamic).then(|| creation.map(field).unwrap_or_default());
            write_row(
                &mut fk.writer,
                created.into_iter().chain([src_cell, dst_cell]),
            )?;
            fk.counts.rows_written += 1;
        }
    }

    writer.flush()?;
    let entry = counts.entry(kind.to_string()).or_default();
    entry.rows_read += own.rows_read;
    entry.rows_written += own.rows_written;
    entry.rows_not_in_snapshot += own.rows_not_in_snapshot;
    for mut fk in fk_outputs {
        fk.writer.flush()?;
        let entry = counts.entry(fk.spec.dir.to_string()).or_default();
        entry.rows_read += fk.counts.rows_read;
        entry.rows_written += fk.counts.rows_written;
    }
    Ok(())
}

/// Rewrite a merged-fk or raw-mode dataset as clean projected CSVs under `out`:
/// one directory for each of the 8 node and 23 edge types, no deletion columns,
/// and only the rows in the snapshot.
pub fn prepare_dataset(
    src: &LocalDataset,
    out: &Path,
    cutoff: &SnapshotCutoff,
) -> Result<PrepareSummary> {
    std::fs::create_dir_all(out)?;
    std::fs::write(out.join(IN_PROGRESS_MARKER), b"")?;

    let mut counts = BTreeMap::new();
    let mut kinds: Vec<(&str, Section)> = NODE_TYPES
        .iter()
        .map(|kind| (*kind, node_section(kind)))
        .collect();
    kinds.extend(EDGE_SPECS.iter().map(|e| (e.dir, e.section)));

    for (kind, section) in kinds {
        let files = csv_files(&src.base.join(section.dir()).join(kind))?;
        let from_fk = edge_spec(kind).is_some_and(|e| e.merged != EdgeDir);
        if files.is_empty() && !(from_fk && src.layout == FkLayout::CompositeMergedFk) {
            bail!(
                "{} has no CSV files for '{kind}': the dataset is incomplete",
                src.base.join(section.dir()).display()
            );
        }
        for file in files {
            prepare_file(kind, section, &file, out, src.layout, cutoff, &mut counts)?;
        }
        eprintln!(
            "  prepared {kind}: {} rows",
            counts.get(kind).map(|c| c.rows_written).unwrap_or(0)
        );
    }

    let missing: Vec<&str> = EDGE_SPECS
        .iter()
        .map(|e| e.dir)
        .chain(NODE_TYPES.iter().copied())
        .filter(|kind| !counts.contains_key(*kind))
        .collect();
    if !missing.is_empty() {
        bail!("prepare produced no output for {}", missing.join(", "));
    }

    let summary = PrepareSummary {
        cli_version: env!("CARGO_PKG_VERSION").to_string(),
        source_layout: src.layout,
        source_snapshot: src.snapshot,
        snapshot_at: (src.snapshot == SnapshotKind::Raw).then(|| cutoff.as_str().to_string()),
        source_fingerprint: source_fingerprint(&src.base)?,
        node_types: NODE_TYPES.len(),
        edge_types: EDGE_SPECS.len(),
        edge_types_projected_from_foreign_keys: if src.layout == FkLayout::CompositeMergedFk {
            EDGE_SPECS
                .iter()
                .filter(|e| e.merged != EdgeDir)
                .map(|e| e.dir.to_string())
                .collect()
        } else {
            Vec::new()
        },
        counts,
    };
    std::fs::write(
        out.join(PREPARED_MANIFEST),
        serde_json::to_string_pretty(&summary)?,
    )?;
    std::fs::remove_file(out.join(IN_PROGRESS_MARKER))?;
    Ok(summary)
}

/// Prepare `src` into `out`, or reuse what an earlier identical run left there.
/// Only a directory this tool wrote is ever replaced.
pub fn ensure_prepared(
    src: &LocalDataset,
    out: &Path,
    cutoff: &SnapshotCutoff,
) -> Result<PrepareSummary> {
    let manifest = out.join(PREPARED_MANIFEST);
    if manifest.is_file() && !out.join(IN_PROGRESS_MARKER).exists() {
        let existing: PrepareSummary =
            serde_json::from_str(&std::fs::read_to_string(&manifest)?)
                .with_context(|| format!("unreadable {}", manifest.display()))?;
        let wanted_at = (src.snapshot == SnapshotKind::Raw).then(|| cutoff.as_str().to_string());
        if existing.source_layout == src.layout
            && existing.source_snapshot == src.snapshot
            && existing.snapshot_at == wanted_at
            && existing.source_fingerprint == source_fingerprint(&src.base)?
        {
            eprintln!("Reusing prepared dataset in {}", out.display());
            return Ok(existing);
        }
    }
    if out.exists() {
        let ours = manifest.is_file() || out.join(IN_PROGRESS_MARKER).exists();
        let empty = std::fs::read_dir(out)?.next().is_none();
        if !ours && !empty {
            bail!(
                "{} exists and was not written by `prepare`; choose an empty directory",
                out.display()
            );
        }
        if ours {
            std::fs::remove_dir_all(out)?;
        }
    }
    eprintln!(
        "Preparing the {}, {} dataset into {} ...",
        src.layout,
        src.snapshot,
        out.display()
    );
    prepare_dataset(src, out, cutoff)
}

/// Uniform sample of up to `n` node ids of `kind` from a dataset's CSVs
/// (reservoir sampling, one pass). Raw-mode rows outside the snapshot are skipped.
pub fn reservoir_sample_ids(
    dataset: &LocalDataset,
    kind: &str,
    n: usize,
    cutoff: &SnapshotCutoff,
    rng: &mut impl Rng,
) -> Result<Vec<String>> {
    let mut sample: Vec<String> = Vec::with_capacity(n);
    let mut seen = 0u64;
    let dir = dataset.base.join(node_section(kind).dir()).join(kind);
    for path in csv_files(&dir)? {
        let header = read_header(&path)?;
        let col = |name: &str| header.iter().position(|c| c == name);
        let id = col("id").with_context(|| format!("{}: no 'id' column", path.display()))?;
        let creation = col("creationDate");
        let deletion = col("deletionDate");
        let mut reader = open_csv_reader(&path, 1 << 20)?;
        let mut line = Vec::new();
        reader.read_until(b'\n', &mut line)?;
        let mut ranges: Vec<(usize, usize)> = Vec::new();
        loop {
            line.clear();
            if reader.read_until(b'\n', &mut line)? == 0 {
                break;
            }
            let row = trim_line_end(&line);
            split_ranges(row, &mut ranges);
            if ranges.len() != header.len() {
                continue;
            }
            let field = |i: usize| &row[ranges[i].0..ranges[i].1];
            if !cutoff.is_alive(
                creation.filter(|_| deletion.is_some()).map(field),
                deletion.map(field),
            )? {
                continue;
            }
            seen += 1;
            if n == 0 {
                continue;
            }
            let value = || String::from_utf8_lossy(field(id)).to_string();
            if sample.len() < n {
                sample.push(value());
            } else {
                let slot = rng.random_range(0..seen);
                if (slot as usize) < n {
                    sample[slot as usize] = value();
                }
            }
        }
    }
    Ok(sample)
}

#[cfg(test)]
pub mod test_support {
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT: AtomicU64 = AtomicU64::new(0);

    /// A scratch directory removed when dropped.
    pub struct TempDir(pub PathBuf);

    impl TempDir {
        pub fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "leyline-bench-{tag}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        pub fn path(&self) -> &Path {
            &self.0
        }

        pub fn write(&self, rel: &str, contents: &str) {
            let path = self.0.join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, contents).unwrap();
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    pub const ALIVE: &str = "2019-12-30T00:00:00.000+00:00";
    pub const DELETED: &str = "2012-03-01T00:00:00.000+00:00";
    pub const CREATED: &str = "2010-05-01T00:00:00.000+00:00";
    pub const RAW_PROJECTED: &str = "graphs/csv/raw/composite-projected-fk";

    /// A raw-mode projected dataset: every type has one row alive at the
    /// default snapshot instant, and every dynamic type one row deleted before it.
    pub fn write_raw_projected(src: &TempDir) {
        use super::Section::Dynamic;
        use super::{EDGE_SPECS, NODE_TYPES, node_columns, node_section};
        let base = RAW_PROJECTED;
        for kind in NODE_TYPES {
            let section = node_section(kind);
            let mut cols: Vec<&str> = node_columns(kind).to_vec();
            let mut live = vec!["7"; cols.len()];
            let mut dead = vec!["8"; cols.len()];
            if section == Dynamic {
                cols.splice(1..1, ["deletionDate", "explicitlyDeleted"]);
                live = vec![CREATED, ALIVE, "false"];
                live.extend(vec!["7"; cols.len() - 3]);
                dead = vec![CREATED, DELETED, "true"];
                dead.extend(vec!["8"; cols.len() - 3]);
            }
            let mut body = format!("{}\n{}\n", cols.join("|"), live.join("|"));
            if section == Dynamic {
                body.push_str(&format!("{}\n", dead.join("|")));
            }
            src.write(
                &format!("{base}/{}/{kind}/part-0.csv", section.dir()),
                &body,
            );
        }
        for spec in EDGE_SPECS {
            let body = if spec.section == Dynamic {
                format!(
                    "creationDate|deletionDate|{}|{}\n{CREATED}|{ALIVE}|7|7\n{CREATED}|{DELETED}|8|8\n",
                    spec.src_col, spec.dst_col
                )
            } else {
                format!("{}|{}\n7|7\n", spec.src_col, spec.dst_col)
            };
            src.write(
                &format!("{base}/{}/{}/part-0.csv", spec.section.dir(), spec.dir),
                &body,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{
        ALIVE, CREATED, DELETED, RAW_PROJECTED, TempDir, write_raw_projected,
    };
    use super::*;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    const RAW_MERGED: &str = "graphs/csv/raw/composite-merged-fk";

    fn strings(cols: &[&str]) -> Vec<String> {
        cols.iter().map(|c| c.to_string()).collect()
    }

    fn cutoff() -> SnapshotCutoff {
        SnapshotCutoff::parse(DEFAULT_SNAPSHOT_AT).unwrap()
    }

    /// The edge headers datagen 0.5.1 writes with `--mode bi --explode-edges`.
    #[rustfmt::skip]
    const PROJECTED_BI_EDGE_HEADERS: &[(&str, &str, &str)] = &[
        ("Organisation_isLocatedIn_Place", "OrganisationId|PlaceId", ":START_ID(Organisation)|:END_ID(Place)"),
        ("Place_isPartOf_Place", "Place1Id|Place2Id", ":START_ID(Place)|:END_ID(Place)"),
        ("Tag_hasType_TagClass", "TagId|TagClassId", ":START_ID(Tag)|:END_ID(TagClass)"),
        ("TagClass_isSubclassOf_TagClass", "TagClass1Id|TagClass2Id", ":START_ID(TagClass)|:END_ID(TagClass)"),
        ("Comment_hasCreator_Person", "creationDate|CommentId|PersonId", "creationDate|:START_ID(Comment)|:END_ID(Person)"),
        ("Comment_hasTag_Tag", "creationDate|CommentId|TagId", "creationDate|:START_ID(Comment)|:END_ID(Tag)"),
        ("Comment_isLocatedIn_Country", "creationDate|CommentId|CountryId", "creationDate|:START_ID(Comment)|:END_ID(Place)"),
        ("Comment_replyOf_Comment", "creationDate|Comment1Id|Comment2Id", "creationDate|:START_ID(Comment)|:END_ID(Comment)"),
        ("Comment_replyOf_Post", "creationDate|CommentId|PostId", "creationDate|:START_ID(Comment)|:END_ID(Post)"),
        ("Forum_containerOf_Post", "creationDate|ForumId|PostId", "creationDate|:START_ID(Forum)|:END_ID(Post)"),
        ("Forum_hasMember_Person", "creationDate|ForumId|PersonId", "creationDate|:START_ID(Forum)|:END_ID(Person)"),
        ("Forum_hasModerator_Person", "creationDate|ForumId|PersonId", "creationDate|:START_ID(Forum)|:END_ID(Person)"),
        ("Forum_hasTag_Tag", "creationDate|ForumId|TagId", "creationDate|:START_ID(Forum)|:END_ID(Tag)"),
        ("Person_hasInterest_Tag", "creationDate|PersonId|TagId", "creationDate|:START_ID(Person)|:END_ID(Tag)"),
        ("Person_isLocatedIn_City", "creationDate|PersonId|CityId", "creationDate|:START_ID(Person)|:END_ID(Place)"),
        ("Person_knows_Person", "creationDate|Person1Id|Person2Id", "creationDate|:START_ID(Person)|:END_ID(Person)"),
        ("Person_likes_Comment", "creationDate|PersonId|CommentId", "creationDate|:START_ID(Person)|:END_ID(Comment)"),
        ("Person_likes_Post", "creationDate|PersonId|PostId", "creationDate|:START_ID(Person)|:END_ID(Post)"),
        ("Person_studyAt_University", "creationDate|PersonId|UniversityId|classYear", "creationDate|:START_ID(Person)|:END_ID(Organisation)|classYear"),
        ("Person_workAt_Company", "creationDate|PersonId|CompanyId|workFrom", "creationDate|:START_ID(Person)|:END_ID(Organisation)|workFrom"),
        ("Post_hasCreator_Person", "creationDate|PostId|PersonId", "creationDate|:START_ID(Post)|:END_ID(Person)"),
        ("Post_hasTag_Tag", "creationDate|PostId|TagId", "creationDate|:START_ID(Post)|:END_ID(Tag)"),
        ("Post_isLocatedIn_Country", "creationDate|PostId|CountryId", "creationDate|:START_ID(Post)|:END_ID(Place)"),
    ];

    #[test]
    fn schema_has_23_edge_types_and_8_node_types() {
        assert_eq!(EDGE_SPECS.len(), 23);
        assert_eq!(NODE_TYPES.len(), 8);
        let dirs: BTreeSet<&str> = EDGE_SPECS.iter().map(|e| e.dir).collect();
        assert_eq!(dirs.len(), 23, "edge directory names are distinct");
        assert_eq!(default_types().len(), 31);
        let from_fk = EDGE_SPECS.iter().filter(|e| e.merged != EdgeDir).count();
        assert_eq!(from_fk, 13, "merged-fk keeps 13 edge types as columns");
        for spec in EDGE_SPECS {
            let parts: Vec<&str> = spec.dir.split('_').collect();
            assert_eq!(parts.len(), 3, "{}", spec.dir);
            assert_eq!(parts[1], spec.rel, "{}", spec.dir);
            assert!(is_node_type(spec.src_space), "{}", spec.dir);
            assert!(is_node_type(spec.dst_space), "{}", spec.dir);
        }
    }

    #[test]
    fn maps_all_23_projected_edge_headers() {
        assert_eq!(PROJECTED_BI_EDGE_HEADERS.len(), 23);
        for (kind, header, expected) in PROJECTED_BI_EDGE_HEADERS {
            let cols: Vec<String> = header.split('|').map(String::from).collect();
            assert_eq!(&mapped_header(kind, &cols).unwrap(), expected, "{kind}");
            // The standard header used for S3 sources is what datagen writes.
            assert_eq!(standard_header(kind).unwrap(), cols, "{kind}");
        }
    }

    #[test]
    fn projected_mappings_cover_every_type_with_its_relationship() {
        let headers = standard_snb_headers(&default_types()).unwrap();
        assert_eq!(headers.len(), 31);
        for in_place_s3 in [false, true] {
            let mappings = build_import_mappings(&headers, in_place_s3).unwrap();
            assert_eq!(mappings.len(), 31);
            let edges: Vec<&ImportMapping> = mappings
                .iter()
                .filter(|m| m.edge_type().is_some())
                .collect();
            assert_eq!(edges.len(), 23);
            assert_eq!(mappings.iter().filter(|m| m.labels().is_some()).count(), 8);
            for spec in EDGE_SPECS {
                let pattern = if in_place_s3 {
                    format!("*/{}/*.csv", spec.dir)
                } else {
                    format!("{}__*", spec.dir)
                };
                let mapping = edges
                    .iter()
                    .find(|m| m.pattern == pattern)
                    .unwrap_or_else(|| panic!("no mapping for {}", spec.dir));
                assert_eq!(mapping.edge_type().map(String::as_str), Some(spec.rel));
            }
        }
    }

    #[test]
    fn maps_node_headers() {
        let h = mapped_header("Person", &strings(node_columns("Person"))).unwrap();
        assert_eq!(
            h,
            "creationDate|id:ID(Person)|firstName|lastName|gender|birthday|locationIP|browserUsed|language|email"
        );
        assert_eq!(
            mapped_header("Place", &strings(&["id", "name", "url", "type"])).unwrap(),
            "id:ID(Place)|name|url|type"
        );
    }

    #[test]
    fn refuses_unprepared_merged_and_raw_files() {
        let merged = strings(&["creationDate", "id", "firstName", "LocationCityId"]);
        let err = mapped_header("Person", &merged).unwrap_err().to_string();
        assert!(err.contains("LocationCityId"), "{err}");
        assert!(err.contains("prepare"), "{err}");

        let raw = strings(&[
            "creationDate",
            "deletionDate",
            "explicitlyDeleted",
            "Person1Id",
            "Person2Id",
        ]);
        let err = mapped_header("Person_knows_Person", &raw)
            .unwrap_err()
            .to_string();
        assert!(err.contains("deletionDate"), "{err}");

        assert!(mapped_header("Person_owns_Car", &strings(&["PersonId", "CarId"])).is_err());
        assert!(
            mapped_header(
                "Person_knows_Person",
                &strings(&["creationDate", "Person1Id"])
            )
            .is_err()
        );
    }

    #[test]
    fn missing_types_are_named() {
        let mut wanted = default_types();
        let headers = standard_snb_headers(&wanted).unwrap();
        assert!(missing_types(&headers, &wanted).is_empty());
        wanted.insert("Post_hasCreator_Person".to_string());
        let mut partial = headers.clone();
        partial.remove("Post_hasCreator_Person");
        assert_eq!(
            missing_types(&partial, &wanted),
            vec!["Post_hasCreator_Person".to_string()]
        );
    }

    #[test]
    fn snapshot_cutoff_keeps_rows_alive_at_the_instant() {
        let at = cutoff();
        assert_eq!(at.as_str(), "2013-01-01T00:00:00.000+00:00");
        let cell = |s: &'static str| Some(s.as_bytes());
        // Never deleted: datagen stamps the simulation end or a later date.
        assert!(at.is_alive(cell(CREATED), cell(ALIVE)).unwrap());
        assert!(
            at.is_alive(cell(CREATED), cell("2013-01-01T00:00:00.000+00:00"))
                .unwrap()
        );
        // Deleted during the simulation, whether or not `explicitlyDeleted` says so.
        assert!(!at.is_alive(cell(CREATED), cell(DELETED)).unwrap());
        assert!(
            !at.is_alive(cell(CREATED), cell("2012-12-31T23:59:59.999+00:00"))
                .unwrap()
        );
        // No dates at all (static entities, bi files).
        assert!(at.is_alive(None, None).unwrap());

        // An earlier instant leaves out what was created after it.
        let earlier = SnapshotCutoff::parse("2011-01-01T00:00:00Z").unwrap();
        assert!(
            !earlier
                .is_alive(cell("2012-01-01T00:00:00.000+00:00"), cell(ALIVE))
                .unwrap()
        );
        assert!(earlier.is_alive(cell(CREATED), cell(DELETED)).unwrap());

        // `--epoch-millis` and other offsets order the same way.
        assert!(
            !at.is_alive(Some(b"1272672000000"), Some(b"1330560000000"))
                .unwrap()
        );
        assert!(
            at.is_alive(Some(b"1272672000000"), Some(b"1577664000000"))
                .unwrap()
        );
        assert!(
            at.is_alive(cell(CREATED), cell("2012-12-31T23:00:00.000-02:00"))
                .unwrap()
        );
        assert!(at.is_alive(cell(CREATED), Some(b"not a date")).is_err());
        assert!(SnapshotCutoff::parse("yesterday").is_err());
    }

    /// A raw composite-merged-fk dataset: 13 edge types live in node columns.
    fn write_raw_merged(dir: &TempDir) {
        let d = |rel: &str, body: &str| dir.write(&format!("{RAW_MERGED}/{rel}/part-0.csv"), body);
        d(
            "static/Place",
            "id|name|url|type|PartOfPlaceId\n1|Europe|u|Continent|\n2|France|u|Country|1\n3|Paris|u|City|2\n",
        );
        d(
            "static/Organisation",
            "id|type|name|url|LocationPlaceId\n10|University|Sorbonne|u|3\n11|Company|Acme|u|2\n",
        );
        d(
            "static/TagClass",
            "id|name|url|SubclassOfTagClassId\n20|Thing|u|\n21|Person|u|20\n",
        );
        d("static/Tag", "id|name|url|TypeTagClassId\n30|Mozart|u|21\n");
        d(
            "dynamic/Person",
            &format!(
                "creationDate|deletionDate|explicitlyDeleted|id|firstName|lastName|gender|birthday|locationIP|browserUsed|LocationCityId|language|email\n\
             {CREATED}|{ALIVE}|false|100|Ada|L|female|1985-01-01|1.1.1.1|Firefox|3|en|a@x\n\
             {CREATED}|{ALIVE}|false|101|Bob|M|male|1986-01-01|1.1.1.2|Chrome|3|en|b@x\n\
             {CREATED}|{DELETED}|true|102|Gone|G|male|1987-01-01|1.1.1.3|Chrome|3|en|g@x\n"
            ),
        );
        d(
            "dynamic/Forum",
            &format!(
                "creationDate|deletionDate|explicitlyDeleted|id|title|ModeratorPersonId\n{CREATED}|{ALIVE}|false|200|Wall of Ada|100\n"
            ),
        );
        d(
            "dynamic/Post",
            &format!(
                "creationDate|deletionDate|explicitlyDeleted|id|imageFile|locationIP|browserUsed|language|content|length|CreatorPersonId|ContainerForumId|LocationCountryId\n\
             {CREATED}|{ALIVE}|false|300||1.1.1.1|Firefox|en|hello|5|100|200|2\n\
             {CREATED}|{DELETED}|false|301||1.1.1.1|Firefox|en|gone|4|102|200|2\n"
            ),
        );
        d(
            "dynamic/Comment",
            &format!(
                "creationDate|deletionDate|explicitlyDeleted|id|locationIP|browserUsed|content|length|CreatorPersonId|LocationCountryId|ParentPostId|ParentCommentId\n\
             {CREATED}|2013-01-01T00:00:00.000+00:00|false|400|1.1.1.2|Chrome|re|2|101|2|300|\n\
             {CREATED}|2013-01-01T00:00:00.000+00:00|false|401|1.1.1.1|Firefox|re re|5|100|2||400\n"
            ),
        );
        d(
            "dynamic/Person_knows_Person",
            &format!(
                "creationDate|deletionDate|explicitlyDeleted|Person1Id|Person2Id\n{CREATED}|{ALIVE}|false|100|101\n{CREATED}|{DELETED}|false|100|102\n"
            ),
        );
        d(
            "dynamic/Person_hasInterest_Tag",
            &format!("creationDate|deletionDate|PersonId|TagId\n{CREATED}|{ALIVE}|100|30\n"),
        );
        d(
            "dynamic/Person_likes_Post",
            &format!(
                "creationDate|deletionDate|explicitlyDeleted|PersonId|PostId\n{CREATED}|{ALIVE}|false|101|300\n"
            ),
        );
        d(
            "dynamic/Person_likes_Comment",
            &format!(
                "creationDate|deletionDate|explicitlyDeleted|PersonId|CommentId\n{CREATED}|{ALIVE}|false|100|400\n"
            ),
        );
        d(
            "dynamic/Person_studyAt_University",
            &format!(
                "creationDate|deletionDate|PersonId|UniversityId|classYear\n{CREATED}|{ALIVE}|100|10|2006\n"
            ),
        );
        d(
            "dynamic/Person_workAt_Company",
            &format!(
                "creationDate|deletionDate|PersonId|CompanyId|workFrom\n{CREATED}|{ALIVE}|101|11|2009\n"
            ),
        );
        d(
            "dynamic/Forum_hasMember_Person",
            &format!(
                "creationDate|deletionDate|explicitlyDeleted|ForumId|PersonId\n{CREATED}|{ALIVE}|false|200|101\n"
            ),
        );
        d(
            "dynamic/Forum_hasTag_Tag",
            &format!("creationDate|deletionDate|ForumId|TagId\n{CREATED}|{ALIVE}|200|30\n"),
        );
        d(
            "dynamic/Post_hasTag_Tag",
            &format!("creationDate|deletionDate|PostId|TagId\n{CREATED}|{ALIVE}|300|30\n"),
        );
        d(
            "dynamic/Comment_hasTag_Tag",
            &format!("creationDate|deletionDate|CommentId|TagId\n{CREATED}|{ALIVE}|400|30\n"),
        );
    }

    fn read(path: &Path) -> String {
        std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
    }

    #[test]
    fn merged_fk_dataset_projects_all_23_edge_types() {
        let src = TempDir::new("merged-src");
        let out = TempDir::new("merged-out");
        write_raw_merged(&src);

        let dataset = resolve_local_dataset(src.path()).unwrap();
        assert_eq!(dataset.layout, FkLayout::CompositeMergedFk);
        assert_eq!(dataset.snapshot, SnapshotKind::Raw);
        assert!(dataset.needs_prepare());

        let summary = prepare_dataset(&dataset, out.path(), &cutoff()).unwrap();
        assert_eq!(summary.edge_types, 23);
        assert_eq!(summary.edge_types_projected_from_foreign_keys.len(), 13);
        assert_eq!(
            summary.snapshot_at.as_deref(),
            Some("2013-01-01T00:00:00.000+00:00")
        );

        // The prepared directory is a clean projected dataset with every type.
        let prepared = resolve_local_dataset(out.path()).unwrap();
        assert_eq!(prepared.layout, FkLayout::CompositeProjectedFk);
        assert_eq!(prepared.snapshot, SnapshotKind::Prepared);
        assert!(!prepared.needs_prepare());
        let files = discover_local_files(&prepared.base, &default_types()).unwrap();
        let headers = read_local_headers(&files).unwrap();
        assert!(missing_types(&headers, &default_types()).is_empty());
        assert_eq!(headers.len(), 31);
        for (kind, header, _) in PROJECTED_BI_EDGE_HEADERS {
            assert_eq!(headers[*kind].join("|"), *header, "{kind}");
        }
        let mappings = build_import_mappings(&headers, false).unwrap();
        assert_eq!(
            mappings.iter().filter(|m| m.edge_type().is_some()).count(),
            23
        );

        let at = |rel: &str| read(&out.path().join(rel).join("part-0.csv"));
        // Node files lose their foreign-key and deletion columns; deleted rows go.
        assert_eq!(
            at("dynamic/Person"),
            format!(
                "creationDate|id|firstName|lastName|gender|birthday|locationIP|browserUsed|language|email\n\
                 {CREATED}|100|Ada|L|female|1985-01-01|1.1.1.1|Firefox|en|a@x\n\
                 {CREATED}|101|Bob|M|male|1986-01-01|1.1.1.2|Chrome|en|b@x\n"
            )
        );
        assert_eq!(
            at("static/Place"),
            "id|name|url|type\n1|Europe|u|Continent\n2|France|u|Country\n3|Paris|u|City\n"
        );
        // Foreign keys become edges; an empty cell is no edge.
        assert_eq!(
            at("static/Place_isPartOf_Place"),
            "Place1Id|Place2Id\n2|1\n3|2\n"
        );
        assert_eq!(
            at("static/Organisation_isLocatedIn_Place"),
            "OrganisationId|PlaceId\n10|3\n11|2\n"
        );
        assert_eq!(
            at("static/Tag_hasType_TagClass"),
            "TagId|TagClassId\n30|21\n"
        );
        assert_eq!(
            at("static/TagClass_isSubclassOf_TagClass"),
            "TagClass1Id|TagClass2Id\n21|20\n"
        );
        assert_eq!(
            at("dynamic/Person_isLocatedIn_City"),
            format!("creationDate|PersonId|CityId\n{CREATED}|100|3\n{CREATED}|101|3\n")
        );
        assert_eq!(
            at("dynamic/Forum_hasModerator_Person"),
            format!("creationDate|ForumId|PersonId\n{CREATED}|200|100\n")
        );
        assert_eq!(
            at("dynamic/Post_hasCreator_Person"),
            format!("creationDate|PostId|PersonId\n{CREATED}|300|100\n")
        );
        // The Post row holds the Forum's id: the edge runs Forum -> Post.
        assert_eq!(
            at("dynamic/Forum_containerOf_Post"),
            format!("creationDate|ForumId|PostId\n{CREATED}|200|300\n")
        );
        assert_eq!(
            at("dynamic/Post_isLocatedIn_Country"),
            format!("creationDate|PostId|CountryId\n{CREATED}|300|2\n")
        );
        assert_eq!(
            at("dynamic/Comment_hasCreator_Person"),
            format!("creationDate|CommentId|PersonId\n{CREATED}|400|101\n{CREATED}|401|100\n")
        );
        assert_eq!(
            at("dynamic/Comment_replyOf_Post"),
            format!("creationDate|CommentId|PostId\n{CREATED}|400|300\n")
        );
        assert_eq!(
            at("dynamic/Comment_replyOf_Comment"),
            format!("creationDate|Comment1Id|Comment2Id\n{CREATED}|401|400\n")
        );
        // Explicit edge files keep their properties and lose deleted rows.
        assert_eq!(
            at("dynamic/Person_knows_Person"),
            format!("creationDate|Person1Id|Person2Id\n{CREATED}|100|101\n")
        );
        assert_eq!(
            at("dynamic/Person_studyAt_University"),
            format!("creationDate|PersonId|UniversityId|classYear\n{CREATED}|100|10|2006\n")
        );

        assert_eq!(
            summary.counts["Person"],
            TypeCounts {
                rows_read: 3,
                rows_written: 2,
                rows_not_in_snapshot: 1
            }
        );
        assert_eq!(summary.counts["Comment_replyOf_Post"].rows_written, 1);
        assert_eq!(
            summary.counts["Person_knows_Person"].rows_not_in_snapshot,
            1
        );
    }

    /// A clean `--mode bi --explode-edges` dataset: every edge type is a directory.
    fn write_bi_projected(dir: &TempDir) {
        let base = "graphs/csv/bi/composite-projected-fk/initial_snapshot";
        for kind in NODE_TYPES {
            let section = node_section(kind).dir();
            let header = node_columns(kind).join("|");
            let row = vec!["1"; node_columns(kind).len()].join("|");
            dir.write(
                &format!("{base}/{section}/{kind}/part-0.csv"),
                &format!("{header}\n{row}\n"),
            );
        }
        for (kind, header, _) in PROJECTED_BI_EDGE_HEADERS {
            let section = edge_spec(kind).unwrap().section.dir();
            let row = vec!["1"; header.split('|').count()].join("|");
            dir.write(
                &format!("{base}/{section}/{kind}/part-0.csv"),
                &format!("{header}\n{row}\n"),
            );
        }
        // Later inserts and deletes are not part of the bulk load.
        dir.write(
            "graphs/csv/bi/composite-projected-fk/inserts/dynamic/Person/batch_id=2012-11-29/part-0.csv",
            "creationDate|id\nx|2\n",
        );
        dir.write(&format!("{base}/dynamic/Person/_SUCCESS"), "");
        dir.write(&format!("{base}/dynamic/Person/.part-0.csv.crc"), "crc");
    }

    #[test]
    fn projected_fk_dataset_imports_all_23_edge_types_as_they_are() {
        let src = TempDir::new("projected-src");
        write_bi_projected(&src);
        let dataset = resolve_local_dataset(src.path()).unwrap();
        assert_eq!(dataset.layout, FkLayout::CompositeProjectedFk);
        assert_eq!(dataset.snapshot, SnapshotKind::BiInitialSnapshot);
        assert!(!dataset.needs_prepare());
        assert!(dataset.base.ends_with("initial_snapshot"));

        let files = discover_local_files(&dataset.base, &default_types()).unwrap();
        assert_eq!(
            files.len(),
            31,
            "one part per type; inserts, markers and checksums skipped"
        );
        let headers = read_local_headers(&files).unwrap();
        assert!(missing_types(&headers, &default_types()).is_empty());
        let mappings = build_import_mappings(&headers, false).unwrap();
        let rels: BTreeSet<String> = mappings
            .iter()
            .filter_map(|m| m.edge_type().cloned())
            .collect();
        assert_eq!(
            mappings.iter().filter(|m| m.edge_type().is_some()).count(),
            23
        );
        assert_eq!(rels.len(), 15, "23 edge types use 15 relationship names");
    }

    #[test]
    fn raw_projected_dataset_is_filtered_without_projection() {
        let src = TempDir::new("raw-projected-src");
        let out = TempDir::new("raw-projected-out");
        let base = RAW_PROJECTED;
        write_raw_projected(&src);

        let dataset = resolve_local_dataset(src.path()).unwrap();
        assert_eq!(dataset.layout, FkLayout::CompositeProjectedFk);
        assert_eq!(dataset.snapshot, SnapshotKind::Raw);
        let summary = ensure_prepared(&dataset, out.path(), &cutoff()).unwrap();
        assert!(summary.edge_types_projected_from_foreign_keys.is_empty());
        assert_eq!(summary.counts.len(), 31);
        assert_eq!(
            read(&out.path().join("dynamic/Post_hasCreator_Person/part-0.csv")),
            format!("creationDate|PostId|PersonId\n{CREATED}|7|7\n")
        );
        assert_eq!(
            summary.counts["Post_hasCreator_Person"].rows_not_in_snapshot,
            1
        );
        assert_eq!(summary.counts["Forum"].rows_written, 1);

        // A second run with the same inputs reuses the directory.
        std::fs::write(out.path().join("dynamic/Forum/marker"), "kept").unwrap();
        let again = ensure_prepared(&dataset, out.path(), &cutoff()).unwrap();
        assert_eq!(again, summary);
        assert!(out.path().join("dynamic/Forum/marker").exists());

        // A source that changed is prepared again, never served from the old output.
        let first = read(&src.path().join(format!("{base}/dynamic/Forum/part-0.csv")));
        let header_and_live_row: Vec<&str> = first.lines().take(2).collect();
        src.write(
            &format!("{base}/dynamic/Forum/part-1.csv"),
            &format!("{}\n", header_and_live_row.join("\n")),
        );
        let changed = resolve_local_dataset(src.path()).unwrap();
        let redone = ensure_prepared(&changed, out.path(), &cutoff()).unwrap();
        assert_ne!(redone.source_fingerprint, summary.source_fingerprint);
        assert_eq!(redone.counts["Forum"].rows_written, 2);
        assert!(!out.path().join("dynamic/Forum/marker").exists());
    }

    #[test]
    fn prepare_refuses_rows_it_cannot_split_and_foreign_directories() {
        let src = TempDir::new("bad-src");
        let out = TempDir::new("bad-out");
        write_raw_merged(&src);
        src.write(
            &format!("{RAW_MERGED}/static/Tag/part-1.csv"),
            "id|name|url|TypeTagClassId\n31|\"a|b\"|u|21\n",
        );
        let dataset = resolve_local_dataset(src.path()).unwrap();
        let err = prepare_dataset(&dataset, out.path(), &cutoff()).unwrap_err();
        assert!(
            format!("{err:#}").contains("5 fields where the header has 4"),
            "{err:#}"
        );

        let foreign = TempDir::new("foreign");
        foreign.write("notes.txt", "mine");
        let err = ensure_prepared(&dataset, foreign.path(), &cutoff()).unwrap_err();
        assert!(err.to_string().contains("was not written by `prepare`"));
        assert_eq!(read(&foreign.path().join("notes.txt")), "mine");
    }

    #[test]
    fn a_merged_node_file_without_its_foreign_key_column_is_refused() {
        let src = TempDir::new("no-fk-src");
        let out = TempDir::new("no-fk-out");
        write_raw_merged(&src);
        // Without the column there would be no hasType edge, and no error either.
        src.write(
            &format!("{RAW_MERGED}/static/Tag/part-0.csv"),
            "id|name|url\n30|Mozart|u\n",
        );
        let dataset = resolve_local_dataset(src.path()).unwrap();
        assert_eq!(dataset.layout, FkLayout::CompositeMergedFk);
        let err = prepare_dataset(&dataset, out.path(), &cutoff()).unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("no 'TypeTagClassId' column"), "{message}");
        assert!(message.contains("Tag_hasType_TagClass"), "{message}");
    }

    #[test]
    fn another_snapshot_instant_is_prepared_again() {
        let src = TempDir::new("recut-src");
        let out = TempDir::new("recut-out");
        write_raw_projected(&src);
        let dataset = resolve_local_dataset(src.path()).unwrap();

        // At 2013-01-01 the row deleted in March 2012 is gone.
        let late = ensure_prepared(&dataset, out.path(), &cutoff()).unwrap();
        assert_eq!(
            late.snapshot_at.as_deref(),
            Some("2013-01-01T00:00:00.000+00:00")
        );
        assert_eq!(late.counts["Forum"].rows_written, 1);

        // At 2011-01-01 it was still alive: the same source, a different graph.
        let earlier = SnapshotCutoff::parse("2011-01-01").unwrap();
        let early = ensure_prepared(&dataset, out.path(), &earlier).unwrap();
        assert_eq!(
            early.snapshot_at.as_deref(),
            Some("2011-01-01T00:00:00.000+00:00")
        );
        assert_eq!(early.source_fingerprint, late.source_fingerprint);
        assert_eq!(early.counts["Forum"].rows_written, 2);
        assert_eq!(early.counts["Forum"].rows_not_in_snapshot, 0);
        assert_eq!(
            read(&out.path().join("dynamic/Forum_hasTag_Tag/part-0.csv"))
                .lines()
                .count(),
            3
        );
        // The manifest on disk is the new one.
        assert_eq!(read_prepare_manifest(out.path()).unwrap(), Some(early));
    }

    #[test]
    fn an_interrupted_prepare_is_done_again_not_served() {
        let src = TempDir::new("interrupted-src");
        let out = TempDir::new("interrupted-out");
        write_raw_projected(&src);
        let dataset = resolve_local_dataset(src.path()).unwrap();
        let fresh = ensure_prepared(&dataset, out.path(), &cutoff()).unwrap();
        let forum = out.path().join("dynamic/Forum/part-0.csv");
        let complete = read(&forum);

        // Stopped after the manifest was written, before the marker was removed:
        // the directory looks complete, and is not.
        std::fs::write(out.path().join(IN_PROGRESS_MARKER), "").unwrap();
        std::fs::write(&forum, "half a ro").unwrap();
        std::fs::write(out.path().join("dynamic/Forum/stray.csv"), "x").unwrap();
        let redone = ensure_prepared(&dataset, out.path(), &cutoff()).unwrap();
        assert_eq!(redone, fresh);
        assert_eq!(read(&forum), complete);
        assert!(!out.path().join(IN_PROGRESS_MARKER).exists());
        assert!(!out.path().join("dynamic/Forum/stray.csv").exists());

        // Stopped before the manifest was written: still its own directory to redo.
        std::fs::write(out.path().join(IN_PROGRESS_MARKER), "").unwrap();
        std::fs::remove_file(out.path().join(PREPARED_MANIFEST)).unwrap();
        std::fs::write(&forum, "half a ro").unwrap();
        let redone = ensure_prepared(&dataset, out.path(), &cutoff()).unwrap();
        assert_eq!(redone, fresh);
        assert_eq!(read(&forum), complete);
        assert!(!out.path().join(IN_PROGRESS_MARKER).exists());
        assert_eq!(read_prepare_manifest(out.path()).unwrap(), Some(fresh));
    }

    #[test]
    fn layouts_and_snapshots_print_under_their_datagen_names() {
        assert_eq!(
            FkLayout::CompositeMergedFk.to_string(),
            "composite-merged-fk"
        );
        assert_eq!(
            FkLayout::CompositeProjectedFk.to_string(),
            "composite-projected-fk"
        );
        assert_eq!(SnapshotKind::Raw.to_string(), "raw mode");
        assert_eq!(
            SnapshotKind::BiInitialSnapshot.to_string(),
            "bi initial_snapshot"
        );
    }

    #[test]
    fn incomplete_dataset_is_refused() {
        let src = TempDir::new("incomplete-src");
        let out = TempDir::new("incomplete-out");
        write_raw_merged(&src);
        std::fs::remove_dir_all(
            src.path()
                .join(RAW_MERGED)
                .join("dynamic/Person_knows_Person"),
        )
        .unwrap();
        let dataset = resolve_local_dataset(src.path()).unwrap();
        let err = prepare_dataset(&dataset, out.path(), &cutoff()).unwrap_err();
        assert!(err.to_string().contains("Person_knows_Person"), "{err}");
        assert!(resolve_local_dataset(out.path().join("nowhere").as_path()).is_err());
    }

    #[test]
    fn reservoir_sample_is_uniform_over_alive_rows() {
        let src = TempDir::new("reservoir");
        let mut body = String::from("creationDate|deletionDate|explicitlyDeleted|id|firstName\n");
        for id in 0..1000 {
            let deletion = if id % 10 == 0 { DELETED } else { ALIVE };
            body.push_str(&format!("{CREATED}|{deletion}|false|{id}|n\n"));
        }
        src.write("dynamic/Person/part-0.csv", &body);
        let dataset = resolve_local_dataset(src.path()).unwrap();
        let mut rng = StdRng::seed_from_u64(7);
        let ids = reservoir_sample_ids(&dataset, "Person", 200, &cutoff(), &mut rng).unwrap();
        assert_eq!(ids.len(), 200);
        let nums: Vec<u32> = ids.iter().map(|s| s.parse().unwrap()).collect();
        assert!(
            nums.iter().all(|n| n % 10 != 0),
            "deleted rows are never sampled"
        );
        assert_eq!(nums.iter().collect::<BTreeSet<_>>().len(), 200);
        // Spread over the whole keyspace, not the first block.
        assert!(nums.iter().filter(|n| **n >= 500).count() > 60);
        assert!(nums.iter().filter(|n| **n < 500).count() > 60);

        let mut same = StdRng::seed_from_u64(7);
        assert_eq!(
            reservoir_sample_ids(&dataset, "Person", 200, &cutoff(), &mut same).unwrap(),
            ids
        );
        let mut all = StdRng::seed_from_u64(1);
        assert_eq!(
            reservoir_sample_ids(&dataset, "Person", 5000, &cutoff(), &mut all)
                .unwrap()
                .len(),
            900
        );
    }

    #[test]
    fn gzipped_csv_files_discover_read_headers_sample_and_prepare() {
        use flate2::Compression;
        use flate2::write::GzEncoder;

        let write_gz = |root: &TempDir, rel: &str, body: &str| {
            let path = root.path().join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
            enc.write_all(body.as_bytes()).unwrap();
            std::fs::write(path, enc.finish().unwrap()).unwrap();
        };

        let src = TempDir::new("gz-projected-src");
        let base = "graphs/csv/bi/composite-projected-fk/initial_snapshot";
        for kind in NODE_TYPES {
            let section = node_section(kind);
            let cols = node_columns(kind);
            let row = vec!["42"; cols.len()].join("|");
            write_gz(
                &src,
                &format!("{base}/{}/{kind}/part-0.csv.gz", section.dir()),
                &format!("{}\n{row}\n", cols.join("|")),
            );
        }
        for spec in EDGE_SPECS {
            let cols = standard_header(spec.dir).unwrap();
            let row = vec!["42"; cols.len()].join("|");
            write_gz(
                &src,
                &format!("{base}/{}/{}/part-0.csv.gz", spec.section.dir(), spec.dir),
                &format!("{}\n{row}\n", cols.join("|")),
            );
        }

        let dataset = resolve_local_dataset(src.path()).unwrap();
        assert_eq!(dataset.layout, FkLayout::CompositeProjectedFk);
        assert_eq!(dataset.snapshot, SnapshotKind::BiInitialSnapshot);
        assert!(!dataset.needs_prepare());

        let files = discover_local_files(&dataset.base, &default_types()).unwrap();
        assert_eq!(files.len(), 31);
        assert!(files.iter().all(|f| f.upload_name.ends_with(".csv.gz")));

        let headers = read_local_headers(&files).unwrap();
        assert!(missing_types(&headers, &default_types()).is_empty());

        let mut rng = StdRng::seed_from_u64(7);
        let ids = reservoir_sample_ids(&dataset, "Person", 10, &cutoff(), &mut rng).unwrap();
        assert_eq!(ids, vec!["42"]);

        let raw_src = TempDir::new("gz-raw-src");
        let raw_out = TempDir::new("gz-raw-out");
        let raw_base = RAW_PROJECTED;
        for kind in NODE_TYPES {
            let section = node_section(kind);
            let mut cols: Vec<&str> = node_columns(kind).to_vec();
            let mut live = vec!["7"; cols.len()];
            if section == Dynamic {
                cols.insert(1, "deletionDate");
                cols.insert(2, "explicitlyDeleted");
                live[0] = CREATED;
                live.insert(1, ALIVE);
                live.insert(2, "false");
            }
            write_gz(
                &raw_src,
                &format!("{raw_base}/{}/{kind}/part-0.csv.gz", section.dir()),
                &format!("{}\n{}\n", cols.join("|"), live.join("|")),
            );
        }
        for spec in EDGE_SPECS {
            let mut cols = standard_header(spec.dir).unwrap();
            let mut live = vec!["7"; cols.len()];
            if spec.section == Dynamic {
                cols.insert(1, "deletionDate".to_string());
                cols.insert(2, "explicitlyDeleted".to_string());
                live[0] = CREATED;
                live.insert(1, ALIVE);
                live.insert(2, "false");
            }
            write_gz(
                &raw_src,
                &format!(
                    "{raw_base}/{}/{}/part-0.csv.gz",
                    spec.section.dir(),
                    spec.dir
                ),
                &format!("{}\n{}\n", cols.join("|"), live.join("|")),
            );
        }
        let raw_dataset = resolve_local_dataset(raw_src.path()).unwrap();
        assert_eq!(raw_dataset.snapshot, SnapshotKind::Raw);
        let summary = ensure_prepared(&raw_dataset, raw_out.path(), &cutoff()).unwrap();
        assert_eq!(summary.counts["Person"].rows_written, 1);
        assert!(raw_out.path().join("dynamic/Person/part-0.csv").is_file());
        assert!(!raw_out.path().join("dynamic/Person/part-0.csv.gz").exists());
    }
}
