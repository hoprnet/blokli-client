//! Asserts that every tool's backing GraphQL root field still exists in the checked-in schema, and that every root
//! field is either exposed by a tool or explicitly listed as unexposed.

use std::collections::BTreeSet;

use blokli_mcp::{BlokliMcp, McpConfig};

const SCHEMA: &str = include_str!("../../client/target-api-schema.graphql");

/// Static map from tool name to the root fields it relies on.
const TOOL_FIELDS: &[(&str, &[(&str, &str)])] = &[
    (
        "blokli_status",
        &[
            ("QueryRoot", "chainInfo"),
            ("QueryRoot", "health"),
            ("QueryRoot", "version"),
            ("QueryRoot", "compatibility"),
        ],
    ),
    ("lookup_accounts", &[("QueryRoot", "accounts")]),
    (
        "get_balances",
        &[
            ("QueryRoot", "nativeBalance"),
            ("QueryRoot", "hoprBalance"),
            ("QueryRoot", "safeHoprAllowance"),
            ("QueryRoot", "transactionCount"),
        ],
    ),
    (
        "query_channels",
        &[("QueryRoot", "channels"), ("QueryRoot", "channelStats")],
    ),
    ("lookup_safes", &[("QueryRoot", "safeBy")]),
    ("get_safes_balance", &[("QueryRoot", "safesBalance")]),
    ("get_transaction_status", &[("QueryRoot", "transaction")]),
    ("get_redeemed_stats", &[("QueryRoot", "ticketRedemptionStats")]),
    (
        "snapshot_subscriptions",
        &[
            ("SubscriptionRoot", "channelUpdated"),
            ("SubscriptionRoot", "accountUpdated"),
            ("SubscriptionRoot", "health"),
            ("SubscriptionRoot", "ticketParametersUpdated"),
            ("SubscriptionRoot", "safeDeployed"),
        ],
    ),
    (
        "submit_transaction",
        &[
            ("MutationRoot", "sendTransactionAsync"),
            ("SubscriptionRoot", "transactionUpdated"),
            ("QueryRoot", "transaction"),
        ],
    ),
];

/// Root fields that no tool uses, with the reason they stay unexposed.
///
/// Keeping this list explicit makes a new or renamed root field fail CI until someone decides whether a tool should
/// expose it. Curvy fields are out of scope for this server.
const UNEXPOSED_SCHEMA_FIELDS: &[(&str, &str)] = &[
    ("QueryRoot", "curvyPendingNotes"),
    ("QueryRoot", "curvyCommittedNotes"),
    ("QueryRoot", "curvyCommittedNullifiers"),
    ("QueryRoot", "curvySyncCheckpoint"),
    ("QueryRoot", "curvySyncNotes"),
    ("QueryRoot", "curvySyncNullifiers"),
    ("QueryRoot", "curvyShardRoots"),
    ("QueryRoot", "curvyAggregatorState"),
    ("QueryRoot", "curvyNoteStatus"),
    ("QueryRoot", "curvyValidNotesRoot"),
    ("QueryRoot", "curvyNullifierSpent"),
    ("QueryRoot", "curvyVaultFees"),
    ("QueryRoot", "curvyAggregatorFees"),
    ("QueryRoot", "curvyVaultTokenCount"),
    ("QueryRoot", "curvyVaultToken"),
    ("QueryRoot", "curvyEntryPortalAddress"),
    ("QueryRoot", "curvyExitPortalAddress"),
    ("QueryRoot", "curvyPortalRegistered"),
    ("QueryRoot", "accountCount"),
    ("QueryRoot", "channelCount"),
    ("QueryRoot", "safe"),
    ("QueryRoot", "safeByChainKey"),
    ("QueryRoot", "safeByRegisteredNode"),
    ("QueryRoot", "safes"),
    ("QueryRoot", "calculateModuleAddress"),
    ("QueryRoot", "serviceCount"),
    ("QueryRoot", "serviceRegistryConfig"),
    ("QueryRoot", "serviceTypes"),
    ("QueryRoot", "services"),
    ("SubscriptionRoot", "safeHoprApproval"),
    ("SubscriptionRoot", "curvyPendingNote"),
    ("SubscriptionRoot", "curvyCommittedNote"),
    ("SubscriptionRoot", "curvyCommittedNullifier"),
    ("SubscriptionRoot", "openedChannelGraphUpdated"),
    ("SubscriptionRoot", "keyBindingFeeUpdated"),
    ("SubscriptionRoot", "serviceRegistryConfigUpdated"),
    ("SubscriptionRoot", "serviceTypeUpdated"),
    ("SubscriptionRoot", "serviceUpdated"),
    ("SubscriptionRoot", "ticketRedeemed"),
    ("MutationRoot", "sendTransaction"),
    ("MutationRoot", "sendTransactionSync"),
];

#[test]
fn every_tool_backing_field_still_exists_in_the_schema() {
    let roots = root_fields();

    for (tool, fields) in TOOL_FIELDS {
        for (root, field) in *fields {
            let root_fields = roots
                .iter()
                .find(|(name, _)| name == root)
                .map(|(_, fields)| fields)
                .expect("the schema should contain the root type");
            assert!(
                root_fields.contains(*field),
                "tool {tool} relies on {root}.{field}, which is missing from client/target-api-schema.graphql"
            );
        }
    }
}

#[test]
fn every_root_field_is_exposed_or_explicitly_unexposed() {
    let roots = root_fields();
    let exposed: BTreeSet<(&str, &str)> = TOOL_FIELDS
        .iter()
        .flat_map(|(_, fields)| fields.iter().copied())
        .collect();
    let unexposed: BTreeSet<(&str, &str)> = UNEXPOSED_SCHEMA_FIELDS.iter().copied().collect();

    for (root, fields) in &roots {
        for field in fields {
            let key = (*root, field.as_str());
            assert!(
                exposed.contains(&key) || unexposed.contains(&key),
                "{root}.{field} is neither exposed by a tool nor listed in UNEXPOSED_SCHEMA_FIELDS"
            );
        }
    }

    for (root, field) in UNEXPOSED_SCHEMA_FIELDS {
        let root_fields = roots
            .iter()
            .find(|(name, _)| name == root)
            .map(|(_, fields)| fields)
            .expect("the schema should contain the root type");
        assert!(
            root_fields.contains(*field),
            "{root}.{field} is listed as unexposed but is missing from client/target-api-schema.graphql"
        );
        assert!(
            !exposed.contains(&(*root, *field)),
            "{root}.{field} is listed as unexposed but a tool exposes it"
        );
    }
}

#[test]
fn the_static_map_covers_exactly_the_registered_tools() {
    let url = "http://127.0.0.1:1".parse().expect("valid URL");
    let config =
        McpConfig::new(url, 50, 50, 10, vec!["submit_transaction".to_owned()]).expect("valid server configuration");
    let server = BlokliMcp::new(config).expect("server should build");

    let registered: BTreeSet<String> = server.tool_names().into_iter().collect();
    let mapped: BTreeSet<String> = TOOL_FIELDS.iter().map(|(tool, _)| (*tool).to_owned()).collect();

    assert_eq!(mapped, registered);
}

#[test]
fn the_parser_ignores_arguments_and_descriptions() {
    let schema = r#"
type QueryRoot {
    """A block description with a fake field: notAField"""
    first(
        argument: String
        nested: Input = { value: 1 }
    ): Result
    "A single-line description"
    second: String
}
"#;

    assert_eq!(
        root_fields_of(schema, "QueryRoot"),
        BTreeSet::from(["first".to_owned(), "second".to_owned()])
    );
}

/// Parses the root types in the checked-in schema.
fn root_fields() -> Vec<(&'static str, BTreeSet<String>)> {
    vec![
        ("QueryRoot", root_fields_of(SCHEMA, "QueryRoot")),
        ("SubscriptionRoot", root_fields_of(SCHEMA, "SubscriptionRoot")),
        ("MutationRoot", root_fields_of(SCHEMA, "MutationRoot")),
    ]
}

/// Parses the depth-zero field names of one root object type.
fn root_fields_of(schema: &str, root: &str) -> BTreeSet<String> {
    let marker = format!("type {root} {{");
    let Some(start) = schema.find(&marker) else {
        return BTreeSet::new();
    };
    let body = &schema[start + marker.len()..];
    let cleaned = strip_descriptions_and_comments(body);
    let mut fields = BTreeSet::new();
    let mut parenthesis_depth = 0_usize;

    for line in cleaned.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        if parenthesis_depth == 0 {
            if trimmed.starts_with('}') {
                break;
            }

            let name: String = trimmed
                .chars()
                .take_while(|character| character.is_ascii_alphanumeric() || *character == '_')
                .collect();
            let rest = trimmed[name.len()..].trim_start();
            if !name.is_empty() && rest.starts_with(['(', ':']) {
                fields.insert(name);
            }
        }

        parenthesis_depth = parenthesis_depth
            .saturating_add(line.matches('(').count())
            .saturating_sub(line.matches(')').count());
    }

    fields
}

/// Removes block strings, single-line strings, and comments, preserving newlines.
fn strip_descriptions_and_comments(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut index = 0;

    while index < input.len() {
        let character = input[index..]
            .chars()
            .next()
            .expect("index should be on a character boundary");

        if input[index..].starts_with("\"\"\"") {
            index += 3;
            while index < input.len() {
                if input[index..].starts_with("\"\"\"") {
                    index += 3;
                    break;
                }
                let character = input[index..]
                    .chars()
                    .next()
                    .expect("index should be on a character boundary");
                if character == '\n' {
                    output.push('\n');
                }
                index += character.len_utf8();
            }
        } else if character == '"' {
            index += 1;
            let mut escaped = false;
            while index < input.len() {
                let character = input[index..]
                    .chars()
                    .next()
                    .expect("index should be on a character boundary");
                index += character.len_utf8();
                if escaped {
                    escaped = false;
                } else if character == '\\' {
                    escaped = true;
                } else if character == '"' {
                    break;
                } else if character == '\n' {
                    output.push('\n');
                }
            }
        } else if character == '#' {
            while index < input.len() {
                let character = input[index..]
                    .chars()
                    .next()
                    .expect("index should be on a character boundary");
                index += character.len_utf8();
                if character == '\n' {
                    output.push('\n');
                    break;
                }
            }
        } else {
            output.push(character);
            index += character.len_utf8();
        }
    }

    output
}
