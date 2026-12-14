#!/usr/bin/env bash
# Gera o hash (MD5 ou SHA-256) de uma senha de teste, no mesmo formato
# hexadecimal que o sistema espera.
#
# Uso: ./scripts/gerar-hash.sh <senha> [algoritmo]
#   algoritmo: md5 (padrão) ou sha256
#
# Exemplos:
#   ./scripts/gerar-hash.sh zq7k2
#   ./scripts/gerar-hash.sh zq7k2 sha256

set -euo pipefail

if [ $# -lt 1 ]; then
    echo "Uso: $0 <senha> [algoritmo: md5|sha256]" >&2
    exit 1
fi

SENHA="$1"
ALGORITMO="${2:-md5}"

case "$ALGORITMO" in
    md5)
        HASH=$(printf '%s' "$SENHA" | md5sum | awk '{print $1}')
        ;;
    sha256)
        HASH=$(printf '%s' "$SENHA" | sha256sum | awk '{print $1}')
        ;;
    *)
        echo "Algoritmo desconhecido: $ALGORITMO (use md5 ou sha256)" >&2
        exit 1
        ;;
esac

echo "Senha:     $SENHA"
echo "Algoritmo: $ALGORITMO"
echo "Hash:      $HASH"
