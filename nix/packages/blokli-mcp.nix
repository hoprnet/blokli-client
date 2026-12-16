# blokli-mcp.nix - Blokli MCP server binary package definitions
#
# Defines all variants of the blokli-mcp binary for different platforms and
# profiles. blokli-mcp is a consumer of blokli-client and exposes Blokli data
# to Model Context Protocol clients over stdio.

{
  lib,
  builders,
  sources,
  rev,
  nixLib,
}:

let
  # Common build arguments for blokli-mcp variants
  mkBlokliMcpBuildArgs =
    { src, depsSrc }:
    {
      inherit src depsSrc rev;
      cargoToml = ./../../mcp/Cargo.toml;
    };

  localArgs = mkBlokliMcpBuildArgs {
    src = sources.main;
    depsSrc = sources.deps;
  };

  mkBlokliMcpPlatformPackages =
    platform:
    let
      name = "blokli-mcp-${platform}";
    in
    {
      "${name}" = builders.${platform}.callPackage nixLib.mkRustPackage localArgs;
    }
    // lib.optionalAttrs (lib.hasSuffix "-linux" platform) {
      "${name}-dev" = builders.${platform}.callPackage nixLib.mkRustPackage (
        localArgs // { CARGO_PROFILE = "dev"; }
      );
    };

  blokliMcpPlatformPackages = builtins.foldl' (a: b: a // b) { } (
    map mkBlokliMcpPlatformPackages [
      "x86_64-linux"
      "aarch64-linux"
      "x86_64-darwin"
      "aarch64-darwin"
    ]
  );
in
{
  blokli-mcp = builders.local.callPackage nixLib.mkRustPackage localArgs;

  blokli-mcp-clippy = builders.local.callPackage nixLib.mkRustPackage (
    localArgs
    // {
      runClippy = true;
    }
  );
}
// blokliMcpPlatformPackages
