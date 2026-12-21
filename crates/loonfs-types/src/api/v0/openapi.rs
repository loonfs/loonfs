//! Named schemas for the tagged HTTP payloads.
//!
//! Utoipa derives fields from the wire types. These declarations choose the tag,
//! the few types whose fields belong to every variant, and the catch-all variant
//! or string value a client decodes but the document leaves out. A union
//! declared without a catch-all is a request or durable type that rejects
//! unknown fields, so each of its variants has `additionalProperties: false`.
//! A union with a catch-all is a response, whose variants accept unknown
//! fields. Assembly is local to each declared type, and it never searches a
//! document for unions or guesses tags.

use super::*;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use utoipa::openapi::{schema::Schema, RefOr};
use utoipa::ToSchema;

/// Installs the named HTTP unions and the flattened `ErrorDetails` object in an OpenAPI
/// component collection.
///
/// Panics if a declaration disagrees with the derived wire schema. This runs
/// when building the static specification, not when serving an HTTP request.
pub fn register(schemas: &mut BTreeMap<String, RefOr<Schema>>) {
    let mut named = NamedSchemas::default();
    named.tagged::<CreateUploadBody>("mode", None);
    named.tagged::<SnapshotRecordOwner>("kind", Some("unknown"));
    named.tagged::<FoldDue>("due", Some("unknown"));
    named.tagged::<RetentionAdvanceDue>("due", Some("unknown"));
    named.tagged::<CommitPrecondition>("kind", None);
    named.tagged::<FilesystemEvent>("kind", Some("unknown"));
    named.tagged::<DiffEntry>("kind", Some("unknown"));
    named.tagged::<FilesystemOperation>("kind", None);
    named.tagged::<ObjectTransfer>("kind", Some("unknown"));
    named.tagged::<RunMaintenanceJobRequest>("kind", None);
    named.tagged::<RunMaintenanceJobResponse>("kind", Some("unknown"));
    named.tagged::<RetentionTarget>("kind", None);
    named.tagged::<MergeConflict>("kind", None);
    named.tagged::<InstallJobOutcome>("kind", Some("unknown"));
    named.tagged::<InstallRefusal>("kind", Some("unknown"));
    named.tagged::<MetadataMaintenanceOutcome>("kind", Some("unknown"));
    named.tagged::<RunPoolMaintenanceJobRequest>("kind", None);
    named.tagged::<RunPoolMaintenanceJobResponse>("kind", Some("unknown"));
    named.tagged::<CompleteUploadBody>("mode", None);
    named.composite::<PathEntry, PathEntryKind>("inode_kind", Some("unknown"));
    named.composite::<UploadSession, UploadSessionStatus>("status", Some("unknown"));
    named.composite::<GrepIndex, GrepIndexStatus>("status", Some("unknown"));
    named.composite::<StoreProbeCheck, StoreProbeCheckOutcome>("outcome", Some("unknown"));
    named.composite::<NextMergeRange, NextMergeRangeOutcome>("outcome", Some("unknown"));
    named.composite::<CloseWriterSessionResponse, CloseWriterSessionOutcome>(
        "outcome",
        Some("unknown"),
    );
    named.plain::<ErrorCause>("unknown");
    named.plain::<MergeBound>("unknown");
    named.plain::<GcSkippedWork>("unknown");
    named.plain::<MetadataSkippedWork>("unknown");
    named.plain::<UploadMode>("unknown");
    named.object::<ErrorDetails>();
    named.object::<DueMaintenanceResponse>();
    named.object::<MergeConflictVersion>();

    // These are implementation fields flattened into the named payloads. The
    // document's reference-integrity test catches accidental independent reuse.
    for name in named.flattened.into_iter().chain(named.roots) {
        schemas.remove(&name);
    }
    for (name, schema) in named.schemas {
        let schema = serde_json::from_value(schema)
            .expect("an assembled HTTP schema should decode as an OpenAPI schema");
        assert!(
            schemas
                .get(&name)
                .is_none_or(|existing| existing == &schema),
            "conflicting HTTP schema: {name}"
        );
        schemas.insert(name, schema);
    }
}

#[derive(Default)]
struct NamedSchemas {
    schemas: BTreeMap<String, Value>,
    flattened: BTreeSet<String>,
    roots: BTreeSet<String>,
}

impl NamedSchemas {
    fn tagged<T: ToSchema>(&mut self, tag: &str, catch_all: Option<&str>) {
        let source = Source::of::<T>();
        let mut union = source.schema.clone();
        match catch_all {
            Some(catch_all) => strip_catch_all(&mut union, tag, catch_all, &T::name()),
            // A union without a catch-all is a request or durable type, which rejects unknown
            // fields (`deny_unknown_fields` on the enum), so every variant is closed.
            None => {
                for variant in union["oneOf"]
                    .as_array_mut()
                    .expect("a tagged union schema should have a `oneOf` array")
                {
                    variant["additionalProperties"] = json!(false);
                }
            }
        }
        self.union(&T::name(), tag, union, &source, None);
    }

    /// Merges the field groups that an object flattens into its own properties.
    fn object<T: ToSchema>(&mut self) {
        let source = Source::of::<T>();
        let schema = self.flatten(source.schema.clone(), &source);
        let name = T::name().into_owned();
        self.roots.insert(name.clone());
        assert!(
            self.schemas.insert(name, schema).is_none(),
            "duplicate object name"
        );
    }

    /// Leaves the catch-all value out of a string enum's derived values.
    fn plain<T: ToSchema>(&mut self, catch_all: &str) {
        let name = T::name().into_owned();
        let mut schema = Source::of::<T>().schema;
        let values = schema["enum"]
            .as_array_mut()
            .expect("a derived string enum schema should have an `enum` array");
        let derived = values.len();
        values.retain(|value| value != catch_all);
        assert_eq!(
            values.len() + 1,
            derived,
            "{name}: declared catch-all `{catch_all}` must be one value"
        );
        self.roots.insert(name.clone());
        assert!(
            self.schemas.insert(name, schema).is_none(),
            "duplicate enum name"
        );
    }

    fn composite<T: ToSchema, Kind: ToSchema>(&mut self, tag: &str, catch_all: Option<&str>) {
        let source = Source::of::<T>();
        let mut envelope = source.schema.clone();
        let members = envelope["allOf"]
            .as_array_mut()
            .expect("a derived composite schema should have an `allOf` array");
        let kind_ref = reference(&Kind::name());
        let index = members
            .iter()
            .position(|s| s["$ref"] == kind_ref)
            .expect("a composite schema should reference its declared flattened union");
        members.remove(index);
        let fields = self.flatten(envelope, &source);
        let mut union = serde_json::to_value(Kind::schema())
            .expect("a derived union schema should serialize to JSON");
        if let Some(catch_all) = catch_all {
            strip_catch_all(&mut union, tag, catch_all, &Kind::name());
        }
        for variant in union["oneOf"]
            .as_array_mut()
            .expect("a derived kind union should have a `oneOf` array")
        {
            if variant.get("title").is_none() {
                let value = variant["properties"][tag]["enum"][0]
                    .as_str()
                    .expect("each kind variant should have a string tag value");
                variant["title"] = json!(format!("{}{}", Kind::name(), pascal_case(value)));
            }
        }
        // The public payload owns the description and all variant fields.
        union["description"] = source.schema["description"].clone();
        self.union(&T::name(), tag, union, &source, Some(&fields));
        self.flattened.insert(Kind::name().into_owned());
    }

    fn union(
        &mut self,
        name: &str,
        tag: &str,
        mut union: Value,
        source: &Source,
        fields: Option<&Value>,
    ) {
        let variants = union
            .as_object_mut()
            .expect("a derived union schema should be a JSON object")
            .remove("oneOf")
            .expect("a derived union schema should have `oneOf` variants");
        let mut references = Vec::new();
        let mut mapping = Map::new();
        for variant in variants
            .as_array()
            .expect("a union's `oneOf` value should be an array")
        {
            let mut variant = self.flatten(variant.clone(), source);
            let values = variant["properties"][tag]["enum"]
                .as_array()
                .expect("each union variant should have a fixed tag in an `enum` array");
            assert_eq!(values.len(), 1, "{name}: tag must have one value");
            let value = values[0]
                .as_str()
                .expect("a union variant's tag value should be a string")
                .to_owned();
            assert!(
                variant["required"]
                    .as_array()
                    .expect("each union variant should have a `required` array")
                    .contains(&json!(tag)),
                "{name}: tag must be required"
            );
            let title = variant
                .as_object_mut()
                .expect("each union variant should be a JSON object")
                .remove("title");
            let variant_name = title
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_else(|| format!("{name}{}", pascal_case(&value)));
            if let Some(fields) = fields {
                merge_fields(&mut variant, fields);
            }
            let description = match name {
                "PathEntry" => Some("Whether the entry is a file or a directory."),
                "UploadSession" => {
                    Some("Whether the upload session is open, completed, or aborted.")
                }
                "StoreProbeCheck" => Some(
                    "Whether the store passed the check, failed it, or doesn't support the \
                     capability.",
                ),
                "NextMergeRange" => {
                    Some("Whether the fork can merge again, and where its next merge starts.")
                }
                _ => None,
            };
            if let Some(description) = description {
                variant["properties"][tag]["description"] = json!(description);
            }
            let reference = reference(&variant_name);
            assert!(
                mapping.insert(value, json!(reference)).is_none(),
                "{name}: duplicate tag"
            );
            references.push(json!({"$ref": reference}));
            assert!(
                self.schemas.insert(variant_name, variant).is_none(),
                "duplicate variant name"
            );
        }
        self.roots.insert(name.to_owned());
        union["oneOf"] = json!(references);
        union["discriminator"] = json!({"propertyName": tag, "mapping": mapping});
        assert!(
            self.schemas.insert(name.to_owned(), union).is_none(),
            "duplicate union name"
        );
    }

    fn flatten(&mut self, mut schema: Value, source: &Source) -> Value {
        let Some(members) = schema
            .as_object_mut()
            .expect("a schema to flatten should be a JSON object")
            .remove("allOf")
        else {
            return schema;
        };
        schema["type"] = json!("object");
        for member in members
            .as_array()
            .expect("a schema's `allOf` value should be an array")
        {
            let member = if let Some(name) = member["$ref"]
                .as_str()
                .and_then(|r| r.strip_prefix("#/components/schemas/"))
            {
                self.flattened.insert(name.to_owned());
                source
                    .dependencies
                    .get(name)
                    .expect("a referenced component should be among the derived dependencies")
            } else {
                member
            };
            assert!(
                member.get("allOf").is_none() && member.get("oneOf").is_none(),
                "flattened member must be an object"
            );
            // Utoipa doesn't write `additionalProperties: false` on an `allOf`, so a member
            // that rejects unknown fields keeps the merged object closed. Union variants are
            // closed by their declaration (see `tagged`), so this matters for an object that
            // flattens a closed group, such as `MergeConflictVersion`.
            if member["additionalProperties"] == json!(false) {
                schema["additionalProperties"] = json!(false);
            }
            merge_fields(&mut schema, member);
        }
        schema
    }
}

struct Source {
    schema: Value,
    dependencies: BTreeMap<String, Value>,
}

impl Source {
    fn of<T: ToSchema>() -> Self {
        let mut dependencies = Vec::new();
        T::schemas(&mut dependencies);
        Self {
            schema: serde_json::to_value(T::schema())
                .expect("a derived schema should serialize to JSON"),
            dependencies: dependencies
                .into_iter()
                .map(|(name, schema)| {
                    (
                        name,
                        serde_json::to_value(schema)
                            .expect("a derived dependency schema should serialize to JSON"),
                    )
                })
                .collect(),
        }
    }
}

fn strip_catch_all(union: &mut Value, tag: &str, catch_all: &str, name: &str) {
    let variants = union["oneOf"]
        .as_array_mut()
        .expect("a tagged union schema should have a `oneOf` array");
    let derived = variants.len();
    variants.retain(|variant| variant["properties"][tag]["enum"][0] != catch_all);
    assert_eq!(
        variants.len() + 1,
        derived,
        "{name}: declared catch-all `{catch_all}` must be one variant"
    );
}

fn merge_fields(target: &mut Value, source: &Value) {
    let target = target
        .as_object_mut()
        .expect("a schema that receives fields should be a JSON object");
    let properties = target
        .entry("properties")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .expect("a schema's `properties` value should be an object");
    if let Some(fields) = source["properties"].as_object() {
        for (name, field) in fields {
            assert!(
                properties.insert(name.clone(), field.clone()).is_none(),
                "duplicate flattened property: {name}"
            );
        }
    }
    let required = target
        .entry("required")
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .expect("a schema's `required` value should be an array");
    if let Some(fields) = source["required"].as_array() {
        for field in fields {
            if !required.contains(field) {
                required.push(field.clone());
            }
        }
    }
}

fn reference(name: &str) -> String {
    format!("#/components/schemas/{name}")
}

fn pascal_case(value: &str) -> String {
    value
        .split('_')
        .map(|part| {
            let mut chars = part.chars();
            chars
                .next()
                .map(|c| c.to_ascii_uppercase().to_string() + chars.as_str())
                .unwrap_or_default()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use utoipa::PartialSchema;

    #[test]
    fn omission_is_defined_by_the_field_without_document_rewrites() {
        let response =
            serde_json::to_value(ListPathEntriesResponse::schema()).expect("derived schema");
        assert_eq!(response["properties"]["next_cursor"]["type"], "string");
        assert!(!response["required"]
            .as_array()
            .expect("derived schema")
            .contains(&json!("next_cursor")));
        let request = serde_json::to_value(CreateCommitRequest::schema()).expect("derived schema");
        assert_eq!(request["properties"]["message"]["type"], "string");
        assert!(!request["required"]
            .as_array()
            .expect("derived schema")
            .contains(&json!("message")));
    }

    #[test]
    #[should_panic(expected = "fixed tag")]
    fn a_wrong_declared_tag_fails_generation() {
        NamedSchemas::default().tagged::<PathEntryKind>("kind", None);
    }
}
