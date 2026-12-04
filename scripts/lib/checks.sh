#!/bin/bash
# Shared checks sourced by local scripts and CI workflows.

# Fail when a function exceeds the mccabe complexity limit (10, matching pylama).
# Honors inline `# noqa:C901` / `# noqa: C901` markers on the `def` line.
check_complexity() {
    local max_complexity=10
    local failed=0
    local file output line lineno func_line

    for file in "$@"; do
        output=$(python -m mccabe --min $((max_complexity + 1)) "$file")
        if [ -n "$output" ]; then
            while IFS= read -r line; do
                [ -z "$line" ] && continue
                lineno=$(echo "$line" | cut -d: -f1)
                func_line=$(sed -n "${lineno}p" "$file" 2>/dev/null || true)
                if echo "$func_line" | grep -qE "#[[:space:]]*noqa(:[[:space:]]*C901)?"; then
                    continue
                fi
                echo "$file:$line (exceeds complexity $max_complexity)"
                failed=1
            done <<< "$output"
        fi
    done

    return $failed
}
