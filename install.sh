#!/usr/bin/env bash
set -euo pipefail

repository_owner='sumuyunxi'

find_python() {
    local candidate executable
    for candidate in python3 /opt/homebrew/bin/python3 /usr/local/bin/python3 /usr/bin/python3; do
        executable="$(command -v "$candidate")" || continue
        if "$executable" -c '
import sqlite3
import sys

with sqlite3.connect(":memory:") as db:
    has_json = db.execute("SELECT json_valid(?)", ("{}",)).fetchone() == (1,)
sys.exit(sys.version_info < (3, 9) or not has_json)
' 2>/dev/null; then
            printf '%s\n' "$executable"
            return
        fi
    done
    return 1
}

install_notifier() (
    destination="$1"
    source_file="$2"
    python="$3"
    mkdir -p -- "$(dirname -- "$destination")"
    temporary="$(mktemp "${destination}.XXXXXX")"
    trap 'rm -f -- "$temporary"' EXIT
    if [[ -n "$source_file" ]]; then
        cp -- "$source_file" "$temporary"
    else
        curl -fsSL --proto '=https' --proto-redir '=https' \
            "https://raw.githubusercontent.com/$repository_owner/t3-code-notifier/main/notifier.py" \
            -o "$temporary"
    fi
    [[ -s "$temporary" ]] || { printf '%s\n' 'The notifier file is empty.' >&2; return 1; }
    "$python" -c 'import pathlib, sys; path = pathlib.Path(sys.argv[1]); compile(path.read_bytes(), str(path), "exec")' "$temporary"
    mv -f -- "$temporary" "$destination"
)

main() {
    if [[ "$(uname -s)" != Darwin ]]; then
        printf '%s\n' 'T3 Code Notifier installs a LaunchAgent on macOS.' >&2
        return 1
    fi
    local python
    if ! python="$(find_python)"; then
        printf '%s\n' 'Install Python 3.9 or newer with SQLite JSON support and try again.' >&2
        return 1
    fi

    local script_path="${BASH_SOURCE[0]:-}" source_file=''
    if [[ -n "$script_path" ]]; then
        local script_dir
        script_dir="$(cd -- "$(dirname -- "$script_path")" && pwd -P)"
        if [[ -f "$script_dir/notifier.py" ]]; then
            source_file="$script_dir/notifier.py"
        fi
    fi
    if [[ -z "$source_file" && ! "$repository_owner" =~ ^[a-zA-Z0-9][a-zA-Z0-9-]*$ ]]; then
        printf '%s\n' 'The download URL needs the repository owner. Run install.sh from a clone.' >&2
        return 1
    fi

    umask 077
    local destination="$HOME/Library/Application Support/T3 Notifier/notifier.py"
    install_notifier "$destination" "$source_file" "$python"
    if ( : </dev/tty ) 2>/dev/null; then
        exec "$python" "$destination" --setup </dev/tty
    fi
    printf 'Run setup from a terminal with\n  "%s" "%s" --setup\n' "$python" "$destination"
}

main "$@"
