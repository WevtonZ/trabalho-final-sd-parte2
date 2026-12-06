#!/usr/bin/env bash
# Orquestrador de experimentos na AWS (duas regiões: us-east-1 e us-west-2).
# Lê as configurações de `.env` (veja `.env.example`) e é chamado pelo Makefile.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
ENV_FILE="${ENV_FILE:-$ROOT/.env}"

# --- utilitários -------------------------------------------------------------

die() {
    echo "ERRO: $*" >&2
    exit 1
}

info() {
    echo "==> $*"
}

expand_tilde() {
    case "$1" in
        "~")   printf '%s\n' "$HOME" ;;
        "~/"*) printf '%s\n' "$HOME/${1#~/}" ;;
        *)     printf '%s\n' "$1" ;;
    esac
}

load_env() {
    # Preserva sobrescritas passadas na linha de comando (ex.: AWS_ROUNDS="30 30" make aws-run)
    local cli_rounds_set="${AWS_ROUNDS+1}" cli_rounds="${AWS_ROUNDS-}"
    local cli_seed_set="${WORKLOAD_SEED+1}" cli_seed="${WORKLOAD_SEED-}"
    local cli_timeout_set="${UDP_RETRANSMIT_TIMEOUT+1}" cli_timeout="${UDP_RETRANSMIT_TIMEOUT-}"
    local cli_loss_set="${UDP_LOSS_RATE+1}" cli_loss="${UDP_LOSS_RATE-}"
    local cli_log_set="${LOG_LEVEL+1}" cli_log="${LOG_LEVEL-}"

    if [ ! -f "$ENV_FILE" ]; then
        die "Arquivo '$ENV_FILE' não encontrado. Crie com: cp .env.example .env"
    fi
    set -a
    # shellcheck disable=SC1090
    source "$ENV_FILE"
    set +a

    [ -n "$cli_rounds_set" ]  && AWS_ROUNDS="$cli_rounds"
    [ -n "$cli_seed_set" ]    && WORKLOAD_SEED="$cli_seed"
    [ -n "$cli_timeout_set" ] && UDP_RETRANSMIT_TIMEOUT="$cli_timeout"
    [ -n "$cli_loss_set" ]    && UDP_LOSS_RATE="$cli_loss"
    [ -n "$cli_log_set" ]     && LOG_LEVEL="$cli_log"

    AWS_SSH_USER="${AWS_SSH_USER:-ubuntu}"
    AWS_REMOTE_DIR="${AWS_REMOTE_DIR:-~/trabalho-final-sd-parte2}"
    AWS_SERVER_REGION="${AWS_SERVER_REGION:-us-east-1}"

    AWS_US_EAST_1_SSH_KEY="$(expand_tilde "${AWS_US_EAST_1_SSH_KEY:-}")"
    AWS_US_WEST_2_SSH_KEY="$(expand_tilde "${AWS_US_WEST_2_SSH_KEY:-}")"

    AWS_SERVER_IP="${AWS_SERVER_IP:-}"
    AWS_US_EAST_1_REPLICA_IPS="${AWS_US_EAST_1_REPLICA_IPS:-}"
    AWS_US_WEST_2_REPLICA_IPS="${AWS_US_WEST_2_REPLICA_IPS:-}"

    AWS_ROUNDS="${AWS_ROUNDS:-5 10 30 50}"
    WORKLOAD_SEED="${WORKLOAD_SEED:-}"
    UDP_RETRANSMIT_TIMEOUT="${UDP_RETRANSMIT_TIMEOUT:-0.3}"
    UDP_LOSS_RATE="${UDP_LOSS_RATE:-0.0}"
    PEER_SEND_MIN_MS="${PEER_SEND_MIN_MS:-10}"
    PEER_SEND_MAX_MS="${PEER_SEND_MAX_MS:-100}"
    RPC_CALL_TIMEOUT="${RPC_CALL_TIMEOUT:-15}"
    RPC_LOG_WAIT_TIMEOUT="${RPC_LOG_WAIT_TIMEOUT:-120}"
    BANK_ACCOUNTS="${BANK_ACCOUNTS:-10}"
    BANK_INITIAL_CENTS="${BANK_INITIAL_CENTS:-100000}"
    LOG_LEVEL="${LOG_LEVEL:-INFO}"
    RESULTS_DIR="${RESULTS_DIR:-results}"

    # Caminho remoto seguro tanto para bash remoto quanto para rsync/scp.
    # Se o usuário escrever `~/dir` sem aspas no .env, o bash local expande `~`
    # para $HOME (ex.: /Users/... no macOS); convertemos de volta para relativo
    # ao $HOME da EC2 (ex.: /home/ubuntu/...).
    case "$AWS_REMOTE_DIR" in
        "~/"*)
            REMOTE_BASH_DIR="\$HOME/${AWS_REMOTE_DIR#~/}"
            REMOTE_RSYNC_DIR="${AWS_REMOTE_DIR#~/}"
            ;;
        "$HOME/"*)
            REMOTE_BASH_DIR="\$HOME/${AWS_REMOTE_DIR#"$HOME/"}"
            REMOTE_RSYNC_DIR="${AWS_REMOTE_DIR#"$HOME/"}"
            ;;
        /*)
            REMOTE_BASH_DIR="$AWS_REMOTE_DIR"
            REMOTE_RSYNC_DIR="$AWS_REMOTE_DIR"
            ;;
        *)
            REMOTE_BASH_DIR="\$HOME/$AWS_REMOTE_DIR"
            REMOTE_RSYNC_DIR="$AWS_REMOTE_DIR"
            ;;
    esac

    if [ -z "${AWS_SERVER_SSH_KEY:-}" ]; then
        case "$AWS_SERVER_REGION" in
            us-east-1) AWS_SERVER_SSH_KEY="$AWS_US_EAST_1_SSH_KEY" ;;
            us-west-2) AWS_SERVER_SSH_KEY="$AWS_US_WEST_2_SSH_KEY" ;;
            *) die "AWS_SERVER_REGION deve ser 'us-east-1' ou 'us-west-2' (valor atual: '$AWS_SERVER_REGION')" ;;
        esac
    else
        AWS_SERVER_SSH_KEY="$(expand_tilde "$AWS_SERVER_SSH_KEY")"
    fi

    # Constrói listas indexadas (compatível com Bash 3.2 do macOS)
    REPLICA_LABELS=()
    REPLICA_REGIONS=()
    REPLICA_IPS=()
    REPLICA_KEYS=()

    local idx=0
    local ip
    for ip in $AWS_US_EAST_1_REPLICA_IPS; do
        REPLICA_LABELS+=("east-$idx")
        REPLICA_REGIONS+=("us-east-1")
        REPLICA_IPS+=("$ip")
        REPLICA_KEYS+=("$AWS_US_EAST_1_SSH_KEY")
        idx=$((idx + 1))
    done

    idx=0
    for ip in $AWS_US_WEST_2_REPLICA_IPS; do
        REPLICA_LABELS+=("west-$idx")
        REPLICA_REGIONS+=("us-west-2")
        REPLICA_IPS+=("$ip")
        REPLICA_KEYS+=("$AWS_US_WEST_2_SSH_KEY")
        idx=$((idx + 1))
    done

    ALL_LABELS=("server")
    ALL_REGIONS=("$AWS_SERVER_REGION")
    ALL_IPS=("$AWS_SERVER_IP")
    ALL_KEYS=("$AWS_SERVER_SSH_KEY")
    local i
    for ((i = 0; i < ${#REPLICA_IPS[@]}; i++)); do
        ALL_LABELS+=("${REPLICA_LABELS[$i]}")
        ALL_REGIONS+=("${REPLICA_REGIONS[$i]}")
        ALL_IPS+=("${REPLICA_IPS[$i]}")
        ALL_KEYS+=("${REPLICA_KEYS[$i]}")
    done
}

check_key_file() {
    local label="$1" key="$2"
    [ -n "$key" ] || die "Chave SSH de $label não definida no .env"
    [ -f "$key" ] || die "Chave SSH de $label não encontrada: $key"
    local perms
    perms="$(stat -f '%Lp' "$key" 2>/dev/null || stat -c '%a' "$key" 2>/dev/null || true)"
    if [ -n "$perms" ] && [ "$perms" != "400" ] && [ "$perms" != "600" ]; then
        echo "AVISO: permissões de '$key' são $perms (SSH exige 400 ou 600). Rode: chmod 400 \"$key\"" >&2
    fi
}

validate_config() {
    [ -n "$AWS_SERVER_IP" ] || die "AWS_SERVER_IP não definido no .env"
    [ "${#REPLICA_IPS[@]}" -gt 0 ] || die "Defina ao menos um IP em AWS_US_EAST_1_REPLICA_IPS ou AWS_US_WEST_2_REPLICA_IPS no .env"

    check_key_file "server ($AWS_SERVER_REGION)" "$AWS_SERVER_SSH_KEY"
    if [ -n "$AWS_US_EAST_1_REPLICA_IPS" ]; then
        check_key_file "us-east-1" "$AWS_US_EAST_1_SSH_KEY"
    fi
    if [ -n "$AWS_US_WEST_2_REPLICA_IPS" ]; then
        check_key_file "us-west-2" "$AWS_US_WEST_2_SSH_KEY"
    fi
}

ssh_run() {
    local key="$1" ip="$2"
    shift 2
    ssh -i "$key" \
        -o BatchMode=yes \
        -o StrictHostKeyChecking=accept-new \
        -o ConnectTimeout=10 \
        -o ServerAliveInterval=15 \
        "${AWS_SSH_USER}@${ip}" "$@"
}

ssh_bg() {
    local key="$1" ip="$2"
    shift 2
    ssh -n -i "$key" \
        -o BatchMode=yes \
        -o StrictHostKeyChecking=accept-new \
        -o ConnectTimeout=10 \
        -o ServerAliveInterval=15 \
        "${AWS_SSH_USER}@${ip}" "$@"
}

ssh_tty() {
    local key="$1" ip="$2"
    shift 2
    ssh -t -i "$key" \
        -o StrictHostKeyChecking=accept-new \
        -o ConnectTimeout=10 \
        -o ServerAliveInterval=15 \
        "${AWS_SSH_USER}@${ip}" "$@"
}

# --- comandos ----------------------------------------------------------------

cmd_check() {
    info "Verificando conectividade SSH nas ${#ALL_IPS[@]} instâncias..."
    local pids=()
    local i
    for ((i = 0; i < ${#ALL_IPS[@]}; i++)); do
        (
            local label="${ALL_LABELS[$i]}" region="${ALL_REGIONS[$i]}" ip="${ALL_IPS[$i]}" key="${ALL_KEYS[$i]}"
            if out="$(ssh_run "$key" "$ip" "python3 --version && [ -x \"$REMOTE_BASH_DIR/.venv/bin/python\" ] && echo 'venv=ok' || echo 'venv=pendente'" 2>&1)"; then
                printf "  [OK]   %-8s (%-9s) %-15s -> %s\n" "$label" "$region" "$ip" "$(echo "$out" | tr '\n' ' ')"
            else
                printf "  [FAIL] %-8s (%-9s) %-15s -> %s\n" "$label" "$region" "$ip" "$out" >&2
                exit 1
            fi
        ) &
        pids+=("$!")
    done

    local failed=0
    for pid in "${pids[@]}"; do
        wait "$pid" || failed=1
    done
    [ "$failed" -eq 0 ] || die "Falha de SSH em uma ou mais instâncias."

    # Mede latência (RTT) para referência do README
    local first_east="" first_west=""
    for ((i = 0; i < ${#REPLICA_IPS[@]}; i++)); do
        if [ "${REPLICA_REGIONS[$i]}" = "us-east-1" ] && [ -z "$first_east" ]; then
            first_east="${REPLICA_IPS[$i]}"
        elif [ "${REPLICA_REGIONS[$i]}" = "us-west-2" ] && [ -z "$first_west" ]; then
            first_west="${REPLICA_IPS[$i]}"
        fi
    done

    info "Medindo RTT (TCP porta 22, 5 amostras) a partir do servidor ($AWS_SERVER_REGION / $AWS_SERVER_IP):"
    local rtt_py='import socket, statistics, sys, time
host = sys.argv[1]
times = []
for _ in range(5):
    t0 = time.monotonic()
    s = socket.create_connection((host, 22), timeout=3)
    times.append((time.monotonic() - t0) * 1000)
    s.close()
print(f"  min={min(times):.2f} ms  med={statistics.median(times):.2f} ms  max={max(times):.2f} ms")'
    if [ -n "$first_east" ]; then
        echo "  server -> us-east-1 ($first_east):"
        ssh_run "$AWS_SERVER_SSH_KEY" "$AWS_SERVER_IP" "python3 -c $(printf '%q' "$rtt_py") $first_east" || true
    fi
    if [ -n "$first_west" ]; then
        echo "  server -> us-west-2 ($first_west):"
        ssh_run "$AWS_SERVER_SSH_KEY" "$AWS_SERVER_IP" "python3 -c $(printf '%q' "$rtt_py") $first_west" || true
    fi
}

cmd_deploy() {
    info "Sincronizando código para ${#ALL_IPS[@]} instâncias em '$AWS_REMOTE_DIR'..."
    local pids=()
    local i
    for ((i = 0; i < ${#ALL_IPS[@]}; i++)); do
        (
            local label="${ALL_LABELS[$i]}" ip="${ALL_IPS[$i]}" key="${ALL_KEYS[$i]}"
            rsync -az --delete \
                --exclude '.git' \
                --exclude '.venv' \
                --exclude '.env' \
                --exclude 'results' \
                --exclude '__pycache__' \
                --exclude '*.py[cod]' \
                --exclude '*.pem' \
                --exclude '*.out' \
                --exclude '*.log' \
                --exclude 'branches.txt' \
                --exclude 'replica*_round*.json' \
                -e "ssh -i \"$key\" -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10" \
                "$ROOT/" "${AWS_SSH_USER}@${ip}:${REMOTE_RSYNC_DIR}/"
            ssh_run "$key" "$ip" "chmod +x \"$REMOTE_BASH_DIR/aws/run_replica.sh\" \"$REMOTE_BASH_DIR/run_local.sh\" \"$REMOTE_BASH_DIR/aws/lab.sh\""
            printf "  [OK] %-8s (%s)\n" "$label" "$ip"
        ) &
        pids+=("$!")
    done

    local failed=0
    for pid in "${pids[@]}"; do
        wait "$pid" || failed=1
    done
    [ "$failed" -eq 0 ] || die "Falha no deploy em uma ou mais instâncias."
}

cmd_setup() {
    cmd_deploy
    info "Preparando Python .venv e dependências em ${#ALL_IPS[@]} instâncias (em paralelo)..."
    local pids=()
    local i
    for ((i = 0; i < ${#ALL_IPS[@]}; i++)); do
        (
            local label="${ALL_LABELS[$i]}" ip="${ALL_IPS[$i]}" key="${ALL_KEYS[$i]}"
            ssh_run "$key" "$ip" "bash -se" <<EOF
set -euo pipefail
cd "$REMOTE_BASH_DIR"
if [ ! -x .venv/bin/python ]; then
    if ! python3 -m venv .venv 2>/dev/null; then
        rm -rf .venv
        sudo DEBIAN_FRONTEND=noninteractive apt-get update -qq
        sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq python3-venv
        python3 -m venv .venv
    fi
fi
.venv/bin/pip install -q -r requirements.txt
EOF
            printf "  [OK] %-8s (%s) .venv pronto\n" "$label" "$ip"
        ) &
        pids+=("$!")
    done

    local failed=0
    for pid in "${pids[@]}"; do
        wait "$pid" || failed=1
    done
    [ "$failed" -eq 0 ] || die "Falha no setup em uma ou mais instâncias."
}

cmd_stop() {
    info "Encerrando processos remotos em ${#ALL_IPS[@]} instâncias..."
    local pids=()
    local i
    for ((i = 0; i < ${#ALL_IPS[@]}; i++)); do
        (
            local ip="${ALL_IPS[$i]}" key="${ALL_KEYS[$i]}"
            ssh_run "$key" "$ip" "pkill -f 'GroupMngr\.py|coordinator\.py|replica\.py' 2>/dev/null || true"
        ) &
        pids+=("$!")
    done
    for pid in "${pids[@]}"; do
        wait "$pid" || true
    done
}

cmd_start() {
    cmd_stop
    sleep 1

    info "Limpando logs/JSONs antigos nas instâncias..."
    local pids=()
    local i
    for ((i = 0; i < ${#ALL_IPS[@]}; i++)); do
        (
            local ip="${ALL_IPS[$i]}" key="${ALL_KEYS[$i]}"
            ssh_run "$key" "$ip" "cd \"$REMOTE_BASH_DIR\" && rm -f groupmngr.out coordinator.out replica.out branches.txt replica*_round*.json"
        ) &
        pids+=("$!")
    done
    for pid in "${pids[@]}"; do
        wait "$pid" || die "Falha ao limpar diretório remoto."
    done

    info "Iniciando Group Manager no servidor ($AWS_SERVER_IP)..."
    ssh_bg "$AWS_SERVER_SSH_KEY" "$AWS_SERVER_IP" \
        "cd \"$REMOTE_BASH_DIR\" || exit 1; LOG_LEVEL=\"$LOG_LEVEL\" nohup .venv/bin/python -u GroupMngr.py </dev/null >groupmngr.out 2>&1 &"

    # Aguarda o Group Manager subir na porta 5680
    ssh_run "$AWS_SERVER_SSH_KEY" "$AWS_SERVER_IP" "bash -se" <<EOF
set -euo pipefail
cd "$REMOTE_BASH_DIR"
for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
    if .venv/bin/python -c "import socket; s=socket.create_connection(('127.0.0.1', 5680), 1); s.close()" 2>/dev/null; then
        exit 0
    fi
    sleep 0.5
done
echo "Group Manager não respondeu na porta 5680. Log:" >&2
cat groupmngr.out >&2 || true
exit 1
EOF

    info "Iniciando ${#REPLICA_IPS[@]} réplicas (us-east-1 primeiro, depois us-west-2)..."
    for ((i = 0; i < ${#REPLICA_IPS[@]}; i++)); do
        local label="${REPLICA_LABELS[$i]}" region="${REPLICA_REGIONS[$i]}" ip="${REPLICA_IPS[$i]}" key="${REPLICA_KEYS[$i]}"
        printf "  Subindo %-8s (%-9s) %s...\n" "$label" "$region" "$ip"
        ssh_bg "$key" "$ip" \
            "cd \"$REMOTE_BASH_DIR\" || exit 1; nohup env \
                PEER_ADVERTISED_HOST=\"$ip\" \
                UDP_RETRANSMIT_TIMEOUT=\"$UDP_RETRANSMIT_TIMEOUT\" \
                UDP_LOSS_RATE=\"$UDP_LOSS_RATE\" \
                PEER_SEND_MIN_MS=\"$PEER_SEND_MIN_MS\" \
                PEER_SEND_MAX_MS=\"$PEER_SEND_MAX_MS\" \
                RPC_CALL_TIMEOUT=\"$RPC_CALL_TIMEOUT\" \
                BANK_ACCOUNTS=\"$BANK_ACCOUNTS\" \
                BANK_INITIAL_CENTS=\"$BANK_INITIAL_CENTS\" \
                LOG_LEVEL=\"$LOG_LEVEL\" \
                ./aws/run_replica.sh \"$AWS_SERVER_IP\" </dev/null >replica.out 2>&1 &"
        # Pequeno intervalo para preservar a ordem de registro dos IDs no Group Manager
        sleep 0.5
    done

    local expected="${#REPLICA_IPS[@]}"
    info "Aguardando registro das $expected agências no Group Manager..."
    local attempt count branches_out=""
    for attempt in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
        branches_out="$(ssh_run "$AWS_SERVER_SSH_KEY" "$AWS_SERVER_IP" \
            "cd \"$REMOTE_BASH_DIR\" && .venv/bin/python bankClient.py branches" 2>/dev/null || true)"
        count="$(printf '%s\n' "$branches_out" | grep -c '^branch ' || true)"
        if [ "$count" -ge "$expected" ]; then
            ssh_run "$AWS_SERVER_SSH_KEY" "$AWS_SERVER_IP" \
                "cd \"$REMOTE_BASH_DIR\" && .venv/bin/python bankClient.py branches > branches.txt"
            echo "$branches_out"
            return 0
        fi
        sleep 1
    done

    echo "Apenas $count de $expected réplicas registraram:" >&2
    echo "$branches_out" >&2
    cmd_logs
    die "Verifique Security Groups (TCP 5680/5679/5678, UDP 6789) e se rodou 'make aws-setup'."
}

cmd_status() {
    info "Agências registradas no Group Manager ($AWS_SERVER_IP):"
    ssh_run "$AWS_SERVER_SSH_KEY" "$AWS_SERVER_IP" \
        "cd \"$REMOTE_BASH_DIR\" && .venv/bin/python bankClient.py branches" || true
}

cmd_run() {
    info "Executando rodadas automáticas: AWS_ROUNDS=\"$AWS_ROUNDS\" (WORKLOAD_SEED=\"${WORKLOAD_SEED:-aleatória}\")"
    local input_lines=""
    local r
    for r in $AWS_ROUNDS; do
        input_lines="${input_lines}${r}\n"
    done
    input_lines="${input_lines}0\n"

    # Executa coordinator.py no servidor, mostra saída ao vivo e grava coordinator.out
    ssh_run "$AWS_SERVER_SSH_KEY" "$AWS_SERVER_IP" "bash -se" <<EOF
set -euo pipefail
cd "$REMOTE_BASH_DIR"
export RPC_CALL_TIMEOUT="$RPC_CALL_TIMEOUT"
export RPC_LOG_WAIT_TIMEOUT="$RPC_LOG_WAIT_TIMEOUT"
export LOG_LEVEL="$LOG_LEVEL"
if [ -n "$WORKLOAD_SEED" ]; then
    export WORKLOAD_SEED="$WORKLOAD_SEED"
fi
printf '$input_lines' | .venv/bin/python -u coordinator.py 2>&1 | tee coordinator.out
EOF

    # Aguarda os processos terminarem de gravar logs/JSON após o comando 0
    sleep 2
}

cmd_collect() {
    local run_id="${RUN_ID:-$(date +%Y%m%d-%H%M%S)}"
    local out_dir="$ROOT/$RESULTS_DIR/$run_id"
    mkdir -p "$out_dir/replicas"

    info "Coletando logs e JSONs em '$RESULTS_DIR/$run_id/'..."

    # Arquivos do servidor
    local f
    for f in coordinator.out groupmngr.out branches.txt; do
        scp -q -i "$AWS_SERVER_SSH_KEY" \
            -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 \
            "${AWS_SSH_USER}@${AWS_SERVER_IP}:${REMOTE_RSYNC_DIR}/${f}" "$out_dir/${f}" 2>/dev/null || true
    done

    # Logs e JSONs de cada réplica
    local i
    for ((i = 0; i < ${#REPLICA_IPS[@]}; i++)); do
        local label="${REPLICA_LABELS[$i]}" region="${REPLICA_REGIONS[$i]}" ip="${REPLICA_IPS[$i]}" key="${REPLICA_KEYS[$i]}"
        local dest="$out_dir/replicas/${label}_${region}_${ip}"
        mkdir -p "$dest"
        scp -q -i "$key" \
            -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 \
            "${AWS_SSH_USER}@${ip}:${REMOTE_RSYNC_DIR}/replica.out" "$dest/replica.out" 2>/dev/null || true
        scp -q -i "$key" \
            -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 \
            "${AWS_SSH_USER}@${ip}:${REMOTE_RSYNC_DIR}/replica*_round*.json" "$dest/" 2>/dev/null || true
    done

    # Metadados (sem caminhos de chave privada)
    {
        echo "timestamp=$run_id"
        echo "server_region=$AWS_SERVER_REGION"
        echo "server_ip=$AWS_SERVER_IP"
        echo "us_east_1_replicas=$AWS_US_EAST_1_REPLICA_IPS"
        echo "us_west_2_replicas=$AWS_US_WEST_2_REPLICA_IPS"
        echo "rounds=$AWS_ROUNDS"
        echo "workload_seed=${WORKLOAD_SEED:-random}"
        echo "udp_retransmit_timeout=$UDP_RETRANSMIT_TIMEOUT"
        echo "udp_loss_rate=$UDP_LOSS_RATE"
        echo "peer_send_ms=${PEER_SEND_MIN_MS}-${PEER_SEND_MAX_MS}"
        echo "bank_accounts=$BANK_ACCOUNTS"
        echo "bank_initial_cents=$BANK_INITIAL_CENTS"
    } > "$out_dir/metadata.txt"

    echo "$out_dir" > "$ROOT/$RESULTS_DIR/.last_run"

    if [ -f "$out_dir/coordinator.out" ]; then
        python3 "$ROOT/aws/parse_results.py" "$out_dir/coordinator.out" | tee "$out_dir/summary.md"
    else
        echo "AVISO: coordinator.out não encontrado no servidor." >&2
    fi

    info "Artefatos salvos em: $RESULTS_DIR/$run_id/"
}

cmd_summary() {
    local target="${1:-}"
    if [ -z "$target" ]; then
        if [ -f "$ROOT/$RESULTS_DIR/.last_run" ]; then
            target="$(cat "$ROOT/$RESULTS_DIR/.last_run")/coordinator.out"
        else
            die "Informe o caminho de coordinator.out ou rode 'make aws-collect' primeiro."
        fi
    fi
    python3 "$ROOT/aws/parse_results.py" "$target"
}

cmd_interactive() {
    info "Abrindo coordinator.py interativo no servidor ($AWS_SERVER_IP)..."
    echo "Dica: digite 'i' para rodada interativa e, em outro terminal, use:"
    echo "  make aws-client ARGS=\"branches\""
    echo "  make aws-client ARGS=\"--branch 0 deposit 3 100\""
    ssh_tty "$AWS_SERVER_SSH_KEY" "$AWS_SERVER_IP" \
        "cd \"$REMOTE_BASH_DIR\" && RPC_CALL_TIMEOUT=\"$RPC_CALL_TIMEOUT\" RPC_LOG_WAIT_TIMEOUT=\"$RPC_LOG_WAIT_TIMEOUT\" LOG_LEVEL=\"$LOG_LEVEL\" .venv/bin/python -u coordinator.py"
}

cmd_client() {
    [ "$#" -gt 0 ] || die "Uso: make aws-client ARGS=\"branches\" (ou deposit/withdraw/transfer/interest/balance)"
    local quoted=""
    local arg
    for arg in "$@"; do
        quoted="$quoted $(printf '%q' "$arg")"
    done
    ssh_run "$AWS_SERVER_SSH_KEY" "$AWS_SERVER_IP" \
        "cd \"$REMOTE_BASH_DIR\" && RPC_CALL_TIMEOUT=\"$RPC_CALL_TIMEOUT\" BANK_ACCOUNTS=\"$BANK_ACCOUNTS\" .venv/bin/python bankClient.py$quoted"
}

cmd_logs() {
    echo "--- server ($AWS_SERVER_IP): groupmngr.out ---"
    ssh_run "$AWS_SERVER_SSH_KEY" "$AWS_SERVER_IP" \
        "cd \"$REMOTE_BASH_DIR\" && tail -n 25 groupmngr.out 2>/dev/null || echo '(sem log)'" || true
    local i
    for ((i = 0; i < ${#REPLICA_IPS[@]}; i++)); do
        local label="${REPLICA_LABELS[$i]}" region="${REPLICA_REGIONS[$i]}" ip="${REPLICA_IPS[$i]}" key="${REPLICA_KEYS[$i]}"
        echo "--- $label ($region / $ip): replica.out ---"
        ssh_run "$key" "$ip" \
            "cd \"$REMOTE_BASH_DIR\" && tail -n 25 replica.out 2>/dev/null || echo '(sem log)'" || true
    done
}

cmd_all() {
    cmd_deploy
    cmd_start
    local run_rc=0
    cmd_run || run_rc=$?
    cmd_collect
    cmd_stop
    return "$run_rc"
}

# --- despacho ----------------------------------------------------------------

usage() {
    cat <<EOF
Uso: $0 <comando> [args...]

Comandos:
  check         Testa SSH em todas as EC2 e mede RTT entre regiões
  deploy        Sincroniza o código local para todas as EC2 (rsync)
  setup         Faz deploy + cria .venv e instala requirements.txt em todas as EC2
  start         Inicia Group Manager e réplicas (us-east-1 primeiro, us-west-2 depois)
  status        Lista as agências registradas no Group Manager
  run           Executa as rodadas automáticas (AWS_ROUNDS) no coordenador
  collect       Baixa logs, JSONs e gera tabela Markdown em results/<timestamp>/
  summary       Gera a tabela Markdown a partir do último coordinator.out (ou caminho)
  all           Executa deploy -> start -> run -> collect -> stop
  interactive   Abre o coordinator.py interativo via SSH
  client ...    Executa bankClient.py no servidor (ex.: client branches)
  logs          Exibe as últimas linhas dos logs do servidor e das réplicas
  stop          Encerra processos remotos (fallback)
EOF
}

CMD="${1:-help}"
shift || true

case "$CMD" in
    help|-h|--help)
        usage
        ;;
    summary)
        if [ "$#" -gt 0 ]; then
            cmd_summary "$@"
        else
            RESULTS_DIR="${RESULTS_DIR:-results}"
            if [ -f "$ENV_FILE" ]; then
                load_env
            fi
            cmd_summary
        fi
        ;;
    check|deploy|setup|start|status|run|collect|all|interactive|client|logs|stop)
        load_env
        validate_config
        "cmd_${CMD}" "$@"
        ;;
    *)
        usage >&2
        die "Comando desconhecido: $CMD"
        ;;
esac
