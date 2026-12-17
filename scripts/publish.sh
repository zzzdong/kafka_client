#!/usr/bin/env bash
#
# Publish all crates in this workspace to crates.io in dependency order.
#
# Usage:
#   ./scripts/publish.sh              # dry-run (check only)
#   ./scripts/publish.sh --execute    # actually publish
#
set -euo pipefail
IFS=$'\n\t'

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

# ------------------------------------------------------------------
# Ordered list of crates to publish (directories relative to root).
# kafka-client-protocol-codegen is excluded (publish = false).
# ------------------------------------------------------------------
CRATES=(
    "kafka-client-protocol-derive"
    "kafka-client-protocol-core"
    "kafka-client-protocol"
    "krb5-gss"
)

MAIN_CRATE="."  # kafka_client (root package)

# ------------------------------------------------------------------
# Determine mode: dry-run or actual publish
# ------------------------------------------------------------------
MODE="${1:---dry-run}"
if [ "$MODE" = "--execute" ]; then
    DRY_RUN=""
    echo ">>> Publishing crates for real <<<"
else
    DRY_RUN="--dry-run"
    echo ">>> Dry-run mode (pass --execute to actually publish) <<<"
fi
echo ""

# ------------------------------------------------------------------
# 2. Publish sub-crates first (dependency order)
# ------------------------------------------------------------------
for crate in "${CRATES[@]}"; do
    echo "==> Publishing $crate (sub-crate) ..."
    (
        cd "$ROOT/$crate"
        cargo publish $DRY_RUN
    )
    echo "    done"
    echo ""
done

# ------------------------------------------------------------------
# 3. Publish main crate last
# ------------------------------------------------------------------
echo "==> Publishing main crate (kafka_client) ..."
cargo publish $DRY_RUN
echo "    done"
echo ""

# ------------------------------------------------------------------
# 4. Summary
# ------------------------------------------------------------------
if [ -n "$DRY_RUN" ]; then
    echo "================================================================="
    echo "  Dry-run completed successfully!"
    echo "  To actually publish, re-run with:"
    echo "      ./scripts/publish.sh --execute"
    echo "================================================================="
else
    echo "================================================================="
    echo "  All crates published successfully!"
    echo "  Versions published:"
    for crate in "${CRATES[@]}"; do
        version="$(sed -n 's/^version = "\(.*\)"$/\1/p' "$ROOT/$crate/Cargo.toml" | head -1)"
        echo "    - $crate  ($version)"
    done
    main_version="$(sed -n 's/^version = "\(.*\)"$/\1/p' "$ROOT/Cargo.toml" | head -1)"
    echo "    - kafka_client  ($main_version)"
    echo "================================================================="
fi
