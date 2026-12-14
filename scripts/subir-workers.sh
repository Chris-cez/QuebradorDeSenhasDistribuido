#!/usr/bin/env bash
# Sobe N workers de uma vez, cada um em background, com um WORKER_ID próprio.
# Os logs de cada worker vão para logs/worker-<n>.log.
#
# Uso: ./scripts/subir-workers.sh [quantidade] [threads por worker]
#
# Exemplo (3 workers, 4 threads cada):
#   ./scripts/subir-workers.sh 3 4
#
# Para parar todos: pkill -f worker.jar  (ou Ctrl+C em cada terminal, se tiver
# subido manualmente para a demonstração de queda de worker).

set -euo pipefail

QUANTIDADE="${1:-3}"
THREADS="${2:-$(nproc 2>/dev/null || echo 2)}"
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
JAR="$RAIZ/worker/target/worker.jar"

if [ ! -f "$JAR" ]; then
    echo "Não encontrei $JAR — rode 'mvn clean package' na raiz do projeto primeiro." >&2
    exit 1
fi

mkdir -p "$RAIZ/logs"

echo "Subindo $QUANTIDADE worker(s), $THREADS thread(s) cada..."
for i in $(seq 1 "$QUANTIDADE"); do
    WORKER_ID="w$i" WORKER_THREADS="$THREADS" \
        java -jar "$JAR" > "$RAIZ/logs/worker-$i.log" 2>&1 &
    echo "  worker w$i iniciado (pid $!), log em logs/worker-$i.log"
done

echo "Pronto. Acompanhe com: tail -f logs/worker-*.log"
