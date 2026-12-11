//! Asserts that every registered tool has an actionable description and a JSON schema.

use blokli_mcp::{BlokliMcp, McpConfig};
use rmcp::ServerHandler;

fn server() -> BlokliMcp {
    let url = "http://127.0.0.1:1".parse().expect("valid URL");
    let config =
        McpConfig::new(url, 50, 50, 10, vec!["submit_transaction".to_owned()]).expect("valid server configuration");
    BlokliMcp::new(config).expect("server should build")
}

#[test]
fn every_tool_has_a_description_and_json_schemas() {
    let server = server();

    for name in server.tool_names() {
        let tool = server
            .get_tool(&name)
            .unwrap_or_else(|| panic!("tool {name} should be registered"));

        let description = tool
            .description
            .as_deref()
            .unwrap_or_else(|| panic!("tool {name} should have a description"));
        assert!(
            description.len() > 100,
            "tool {name} needs a description an agent can act on"
        );

        assert_eq!(
            tool.input_schema.get("type").and_then(|value| value.as_str()),
            Some("object"),
            "tool {name} needs an object input schema"
        );
        assert!(
            tool.output_schema.is_some(),
            "tool {name} should return structured output with a schema"
        );

        let schema = serde_json::to_string(&tool.input_schema).unwrap_or_default();
        println!("{name}\n  {description}\n  input: {schema}");
    }
}
