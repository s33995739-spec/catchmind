#!/bin/bash
cd "$(dirname "$0")"
if ! command -v node >/dev/null; then echo "Node.js가 필요해요: https://nodejs.org"; open https://nodejs.org 2>/dev/null; read -p "엔터를 누르면 닫혀요"; exit 1; fi
node server.js
