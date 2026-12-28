/// The GraphQL root fields each tool depends on.
///
/// The schema drift test checks these names against `client/target-api-schema.graphql`, so a tool that starts using a
/// renamed or removed field fails before it reaches an agent.
#[derive(Clone, Copy, Debug)]
pub struct ToolSchema {
    /// MCP tool name.
    pub tool: &'static str,
    /// Root fields in `RootType.field` form.
    pub fields: &'static [&'static str],
}

/// GraphQL root fields used by every tool.
pub const TOOL_GRAPHQL_FIELDS: &[ToolSchema] = &[
    ToolSchema {
        tool: "get_indexer_status",
        fields: &[
            "QueryRoot.chainInfo",
            "QueryRoot.version",
            "QueryRoot.health",
            "QueryRoot.compatibility",
        ],
    },
    ToolSchema {
        tool: "get_account",
        fields: &["QueryRoot.accounts"],
    },
    ToolSchema {
        tool: "get_balances",
        fields: &[
            "QueryRoot.nativeBalance",
            "QueryRoot.hoprBalance",
            "QueryRoot.safeHoprAllowance",
            "QueryRoot.transactionCount",
        ],
    },
    ToolSchema {
        tool: "get_safe",
        fields: &["QueryRoot.safeBy", "QueryRoot.hoprBalance"],
    },
    ToolSchema {
        tool: "list_channels",
        fields: &["QueryRoot.accounts", "QueryRoot.channels"],
    },
    ToolSchema {
        tool: "get_channel_stats",
        fields: &["QueryRoot.accounts", "QueryRoot.channelStats"],
    },
    ToolSchema {
        tool: "get_transaction",
        fields: &["QueryRoot.transaction"],
    },
    ToolSchema {
        tool: "get_redeemed_stats",
        fields: &["QueryRoot.ticketRedemptionStats"],
    },
    ToolSchema {
        tool: "list_services",
        fields: &["QueryRoot.services"],
    },
    ToolSchema {
        tool: "subscription_snapshot",
        fields: &[
            "SubscriptionRoot.channelUpdated",
            "SubscriptionRoot.accountUpdated",
            "SubscriptionRoot.health",
            "SubscriptionRoot.ticketParametersUpdated",
            "SubscriptionRoot.safeDeployed",
        ],
    },
    ToolSchema {
        tool: "submit_transaction",
        fields: &[
            "MutationRoot.sendTransactionAsync",
            "SubscriptionRoot.transactionUpdated",
        ],
    },
];
