#!/bin/sh
# Roda rodadas automáticas do banco replicado localmente, sem abrir vários
# terminais.
#
# Uso:  ./run_local.sh [réplicas] [operações] [rodadas]
#       (padrão: 3 réplicas, 20 operações por agência, 1 rodada)
#
# Sobe o Group Manager e as réplicas em segundo plano, executa as rodadas no
# coordenador e encerra tudo. A saída de cada processo e os arquivos
# replica<ID>_round<R>.json ficam em OUT_DIR (padrão: um diretório
# temporário, mostrado no fim).
#
# As variáveis de ambiente valem para todas as réplicas. Exemplos:
#   UDP_DELAY_MS=40 UDP_JITTER_MS=60 ./run_local.sh 3 30   # latência variável
#   UDP_LOSS_RATE=0.2 ./run_local.sh                       # 20% de perda
#   WORKLOAD_SEED=7 ./run_local.sh 3 30 3                  # mesma carga 3x
set -eu
ROOT=$(cd "$(dirname "$0")" && pwd)
N_PEERS=${1:-3}
N_OPS=${2:-20}
ROUNDS=${3:-1}
OUT_DIR=${OUT_DIR:-$(mktemp -d)}
mkdir -p "$OUT_DIR"

if [ -x "$ROOT/.venv/bin/python" ]; then PY="$ROOT/.venv/bin/python"; else PY=python3; fi

PIDS=""
cleanup() { [ -n "$PIDS" ] && kill $PIDS 2>/dev/null || true; }
trap cleanup EXIT INT TERM

cd "$OUT_DIR"   # as réplicas gravam replica<ID>_round<R>.json aqui
"$PY" -u "$ROOT/GroupMngr.py" > groupmngr.out 2>&1 &
PIDS="$PIDS $!"
sleep 1

i=0
while [ "$i" -lt "$N_PEERS" ]; do
    PEER_UDP_PORT=$((6789 + i)) PEER_RPC_PORT=$((5700 + i)) \
        "$PY" -u "$ROOT/replica.py" > "replica$i.out" 2>&1 &
    PIDS="$PIDS $!"
    i=$((i + 1))
    # O Group Manager numera as réplicas na ordem de registro; o intervalo
    # faz a réplica i (arquivo replica<i>.out) ser a agência i.
    sleep 0.3
done
sleep 1

# Uma linha com N_OPS por rodada e, no fim, 0 para encerrar tudo.
r=0
{
    while [ "$r" -lt "$ROUNDS" ]; do echo "$N_OPS"; r=$((r + 1)); done
    echo 0
} | "$PY" -u "$ROOT/coordinator.py" 2>&1 | tee coordinator.out \
    | sed 's/^Operations per branch.*=> //' \
    | grep -v "^Branch [0-9]* \(prepared\|started\|stopping\)\|^round aborted\|^$"

# Dá alguns segundos para os processos encerrarem sozinhos (comando 0); o que
# sobrar (por exemplo, uma réplica travada) é finalizado pelo trap de saída.
for _ in 1 2 3 4 5 6 7 8 9 10; do
    alive=""
    for pid in $PIDS; do kill -0 "$pid" 2>/dev/null && alive=1; done
    [ -z "$alive" ] && break
    sleep 0.5
done
echo "Saída de cada processo em: $OUT_DIR"
