#!/bin/bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TOOLS="$ROOT/.tools"
LLAMA_TAG=b12701
LLAMA_SHA=4f5db459789f2b4925259f72840ca1f58c05e53823e777ecfcc1701221de4749
HF_REPO=t-tech/T-Decision-1-2B-GGUF
HF_REV=3f0d7bbb2836f22b559af575e4f055f430afb2e2

fetch() {
  local url="$1" target="$2" sha="$3"
  if [[ -f "$target" && "$(shasum -a 256 "$target" | cut -d' ' -f1)" == "$sha" ]]; then
    echo "уже скачан: ${target#"$ROOT"/}"
    return
  fi
  mkdir -p "$(dirname "$target")"
  curl -fL --retry 3 -o "$target.part" "$url"
  echo "$sha  $target.part" | shasum -a 256 -c - > /dev/null
  mv "$target.part" "$target"
  echo "скачан, sha256 совпал: ${target#"$ROOT"/}"
}

cd "$ROOT"
PYTHON="${PYTHON:-python3}"
if [[ ! -x .venv/bin/python ]]; then
  "$PYTHON" -m venv .venv
fi
if .venv/bin/python -m pip --version > /dev/null 2>&1; then
  .venv/bin/python -m pip install -q -r requirements.txt
elif command -v uv > /dev/null 2>&1; then
  uv pip install -q --python .venv/bin/python -r requirements.txt
else
  .venv/bin/python -m ensurepip -q
  .venv/bin/python -m pip install -q -r requirements.txt
fi
echo "окружение python готово: .venv"

if [[ "${1:-}" != "model" ]]; then
  exit 0
fi

if [[ "$(uname -s)-$(uname -m)" != "Darwin-arm64" ]]; then
  echo "модельная часть рассчитана на macOS с Apple Silicon, для другой системы возьмите сборку llama.cpp $LLAMA_TAG под неё" >&2
  exit 1
fi

if [[ ! -x "$TOOLS/llama/llama-$LLAMA_TAG/llama-server" ]]; then
  archive="$TOOLS/llama/llama-$LLAMA_TAG-bin-macos-arm64.tar.gz"
  fetch "https://github.com/ggml-org/llama.cpp/releases/download/$LLAMA_TAG/llama-$LLAMA_TAG-bin-macos-arm64.tar.gz" "$archive" "$LLAMA_SHA"
  tar -xzf "$archive" -C "$TOOLS/llama"
  rm "$archive"
fi
"$TOOLS/llama/llama-$LLAMA_TAG/llama-server" --version 2>&1 | tail -2

while read -r file sha; do
  fetch "https://huggingface.co/$HF_REPO/resolve/$HF_REV/$file" "$TOOLS/model/$file" "$sha"
done << 'FILES'
T-Decision-1-2B-Q4_K_M.gguf 9aa0668a77fc5fb3e047eac7276022806b6ccc060324a1575ec1ac370741ffe4
tokenizer/chat_template.jinja 273d8e0e683b885071fb17e08d71e5f2a5ddfb5309756181681de4f5a1822d80
tokenizer/config.json a6625337a1555500bbd2f3d7028885b2529c76f3660d68e3102cdff3b0e5fe3d
tokenizer/new256-profile.json c0f788fb9327aada779565ea19b9c96e4ddad2446c928aa0983bcad8f725dc1b
tokenizer/tokenizer.json 5f9e4d4901a92b997e463c1f46055088b6cca5ca61a6522d1b9f64c4bb81cb42
tokenizer/tokenizer_config.json 49e2b6e395f959f077f1e992b338919c0d4a9732fc6e613995e06557f843500c
src/tdecision_adapter.py 012114fc738decb68edfb3ec072d3a7691c74ec41108c75e5306982dfa65328e
FILES
