#!/usr/bin/env bash
set -euo pipefail

printf 'Authorization: Bearer %s\n' "$ACTIONS_ID_TOKEN_REQUEST_TOKEN" |
    curl --proto '=https' --tlsv1.2 -fsS --header @- \
        "${ACTIONS_ID_TOKEN_REQUEST_URL}&audience=$1" |
    jq -erj '.value | strings | select(length > 0)'
