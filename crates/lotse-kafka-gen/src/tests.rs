use std::collections::BTreeMap;

use crate::emit::{self, Cond, Plan, cond, snake};
use crate::schema::{Range, parse_message, strip_comments};

#[test]
fn comments_go_and_strings_stay() {
    let text = "// licence\n{ \"about\": \"see http://x // not a comment\", // gone\n \"a\": \"\\\"//\" }";
    let stripped = strip_comments(text);
    assert!(!stripped.contains("licence") && !stripped.contains("gone"));
    assert!(stripped.contains("http://x // not a comment") && stripped.contains("\\\"//\""));
    serde_json::from_str::<serde_json::Value>(&stripped).unwrap();
}

#[test]
fn version_ranges_parse() {
    assert_eq!(Range::parse("3+").unwrap(), Range { lo: 3, hi: i16::MAX });
    assert_eq!(Range::parse("8-10").unwrap(), Range { lo: 8, hi: 10 });
    assert_eq!(Range::parse("4").unwrap(), Range { lo: 4, hi: 4 });
    assert!(Range::parse("none").unwrap().is_empty());
    assert!(Range::parse("x").is_err());
}

#[test]
fn names_become_snake_case() {
    assert_eq!(snake("ApiVersionsRequest"), "api_versions_request");
    assert_eq!(snake("TopicID"), "topic_id");
    assert_eq!(snake("IncludeClusterAuthorizedOperations"), "include_cluster_authorized_operations");
    assert_eq!(snake("Enable2Pc"), "enable2_pc");
}

#[test]
fn conditions_cover_exactly_the_versions() {
    let within = Range { lo: 3, hi: 13 };
    assert_eq!(cond(within, |_| true), Cond::Always);
    assert_eq!(cond(within, |_| false), Cond::Never);
    assert_eq!(cond(within, |v| v >= 9), Cond::When("v >= 9".into()));
    assert_eq!(cond(within, |v| v <= 5), Cond::When("v <= 5".into()));
    assert_eq!(cond(within, |v| (8..=10).contains(&v)), Cond::When("(8..=10).contains(&v)".into()));
    assert_eq!(cond(within, |v| v == 4 || v >= 11), Cond::When("matches!(v, 4 | 11..=13)".into()));
}

const SAMPLE: &str = r#"
// A test message.
{
  "apiKey": 99, "type": "request", "listeners": ["broker"], "name": "SampleRequest",
  "validVersions": "0-3", "flexibleVersions": "2+", "latestVersionUnstable": true,
  "fields": [
    { "name": "Kept", "type": "int32", "versions": "1+", "about": "Not ignorable." },
    { "name": "Dropped", "type": "int32", "versions": "1+", "ignorable": true, "about": "Ignorable." },
    { "name": "Tagged", "type": "string", "versions": "2+", "taggedVersions": "2+", "tag": 0,
      "nullableVersions": "2+", "default": "null", "about": "A tagged field." },
    { "name": "Items", "type": "[]Item", "versions": "0+", "about": "Items.", "fields": [
      { "name": "Id", "type": "uuid", "versions": "0+", "about": "An id." }
    ]}
  ]
}"#;

const SAMPLE_RESPONSE: &str = r#"{ "apiKey": 99, "type": "response", "name": "SampleResponse",
  "validVersions": "0-3", "flexibleVersions": "2+", "fields": [] }"#;

fn sample_module() -> String {
    let request = parse_message(SAMPLE).unwrap().unwrap();
    let response = parse_message(SAMPLE_RESPONSE).unwrap().unwrap();
    let messages = BTreeMap::from([(request.name.clone(), request), (response.name.clone(), response)]);
    let plans: Vec<Plan> = crate::select(&messages).unwrap();
    assert_eq!(plans.len(), 2);
    // The latest version is unstable, so the range ends one before it.
    assert_eq!(plans[0].within, Range { lo: 0, hi: 2 });
    emit::module(&plans[0]).unwrap()
}

#[test]
fn a_field_that_is_not_ignorable_asserts_where_the_version_lacks_it() {
    let code = sample_module();
    assert!(code.contains("w::check_ignorable(v >= 1 || self.kept == 0, \"SampleRequest.Kept\", v);"), "{code}");
    assert!(!code.contains("\"SampleRequest.Dropped\""), "{code}");
}

#[test]
fn tagged_fields_and_nested_structs_are_emitted() {
    let code = sample_module();
    assert!(code.contains("pub struct Item {"), "{code}");
    assert!(code.contains("pub tagged: Option<String>,"), "{code}");
    assert!(code.contains("t.push((0, &self.tagged))"), "{code}");
    assert!(code.contains("pub const VERSIONS: (i16, i16) = (0, 2);"), "{code}");
    assert!(code.contains("crate::kafka_structs!(SampleRequest, Item);"), "{code}");
}

#[test]
fn requests_only_for_the_controller_are_left_out() {
    let text = SAMPLE.replace("[\"broker\"]", "[\"controller\"]");
    let request = parse_message(&text).unwrap().unwrap();
    let messages = BTreeMap::from([(request.name.clone(), request)]);
    assert!(crate::select(&messages).unwrap().is_empty());
}
