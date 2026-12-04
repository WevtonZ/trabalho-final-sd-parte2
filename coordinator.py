"""Coordenador e auditor das rodadas do banco replicado.

Inicia as rodadas nas réplicas, recebe o relatório de estado de cada uma no
fim e confere a consistência entre elas:

- entrega: cada réplica aplicou cada operação exatamente uma vez, em ordem
  FIFO por agência (o que a Parte 1 garante);
- estado: as réplicas terminaram com os mesmos saldos (mesmo digest)?
- ordem: em que posição as sequências aplicadas começam a diferir, e quantos
  pares de operações foram aplicados em ordem invertida.
"""

import os
import random
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import grpc

import mpcomm_pb2
import mpcomm_pb2_grpc
import rpcClient
from bank import money
from constMP import (
    RPC_CALL_TIMEOUT,
    RPC_LOG_WAIT_TIMEOUT,
    SERVER_BIND_ADDR,
    SERVER_RPC_PORT,
    configure_logging,
)


# Quantas contas divergentes listar no relatório.
_MAX_ACCOUNTS_SHOWN = 10


class PeerCallError(Exception):
    """A gRPC call to a specific replica failed."""

    def __init__(self, peer, error):
        super().__init__(
            f"branch {peer['id']} ({peer['host']}:{peer['rpc_port']}): "
            f"{rpcClient.describe_error(error)}"
        )


class ReportCollector(mpcomm_pb2_grpc.CoordinatorServicer):
    """Recebe os relatórios; SubmitReport roda em threads do gRPC."""

    def __init__(self):
        self._condition = threading.Condition()
        self._reports = {}
        self._experiment_id = None

    def begin(self, experiment_id):
        with self._condition:
            self._experiment_id = experiment_id
            self._reports = {}

    def SubmitReport(self, request, context):
        with self._condition:
            if request.experiment_id != self._experiment_id:
                print(f"Ignoring report from branch {request.peer_id}: round "
                      f"{request.experiment_id} is not the current one "
                      f"({self._experiment_id})")
                return mpcomm_pb2.Reply(message="ignored: stale round")
            self._reports[request.peer_id] = request
            # Imprime antes de acordar a thread principal, para as linhas
            # não se misturarem com o relatório da comparação.
            print(f"Received state report from branch {request.peer_id} "
                  f"({len(request.applied)} operations applied)")
            self._condition.notify_all()
        return mpcomm_pb2.Reply(message="report received")

    def wait_for_reports(self, peer_ids, timeout):
        with self._condition:
            complete = self._condition.wait_for(
                lambda: set(peer_ids) <= self._reports.keys(), timeout
            )
            if not complete:
                missing = sorted(set(peer_ids) - self._reports.keys())
                raise TimeoutError(f"Timed out waiting for reports from "
                                   f"branches {missing}")
            return {peer_id: self._reports[peer_id] for peer_id in peer_ids}


# --- chamadas às réplicas ---------------------------------------------------

def call_peer(peer, method_name, request):
    try:
        with rpcClient.peer(peer) as stub:
            reply = getattr(stub, method_name)(request, timeout=RPC_CALL_TIMEOUT)
    except grpc.RpcError as error:
        raise PeerCallError(peer, error) from error
    return reply


def call_all(peers, method_name, request, *, strict=True):
    """Chama o mesmo método em todas as réplicas, em paralelo.

    Em sequência, a última réplica receberia a chamada vários RTTs depois da
    primeira; em paralelo, todas recebem quase ao mesmo tempo. Com ``strict``
    a primeira falha é levantada (depois de todas as chamadas terminarem);
    sem ele, as falhas são só informadas.
    """
    with ThreadPoolExecutor(max_workers=max(len(peers), 1)) as pool:
        futures = [pool.submit(call_peer, peer, method_name, request)
                   for peer in peers]
    errors = []
    for future in futures:
        try:
            print(future.result().message)
        except PeerCallError as error:
            errors.append(error)
    if errors and strict:
        for error in errors[1:]:
            print("Also failed:", error)
        raise errors[0]
    for error in errors:
        print(f"Could not call {method_name}:", error)


def stop_group_manager():
    try:
        with rpcClient.group_manager() as group_manager:
            group_manager.Stop(mpcomm_pb2.Empty(), timeout=RPC_CALL_TIMEOUT)
    except grpc.RpcError as error:
        print("Could not stop the Group Manager:",
              rpcClient.describe_error(error))


# --- análise dos relatórios (funções puras) --------------------------------

def fifo_violations(log_entries):
    """Operações aplicadas depois de outra posterior da mesma agência."""
    highest = {}
    violations = 0
    for sender, number in log_entries:
        if number < highest.get(sender, -1):
            violations += 1
        else:
            highest[sender] = number
    return violations


def count_inversions(values):
    """Pares (i < j) com values[i] > values[j], por merge sort: O(n log n)."""
    values = list(values)
    inversions = 0
    width = 1
    while width < len(values):
        merged = []
        for start in range(0, len(values), 2 * width):
            left = values[start:start + width]
            right = values[start + width:start + 2 * width]
            i = j = 0
            while i < len(left) and j < len(right):
                if left[i] <= right[j]:
                    merged.append(left[i])
                    i += 1
                else:
                    merged.append(right[j])
                    inversions += len(left) - i
                    j += 1
            merged.extend(left[i:])
            merged.extend(right[j:])
        values = merged
        width *= 2
    return inversions


def order_difference(reference, other):
    """Compara duas ordens de aplicação.

    Devolve (primeira posição diferente ou None, pares invertidos, pares
    comparados). Um par de operações está invertido se as duas réplicas o
    aplicaram em ordens opostas; só operações presentes nas duas contam.
    """
    first = next((index for index, (a, b) in enumerate(zip(reference, other))
                  if a != b), None)
    if first is None and len(reference) != len(other):
        first = min(len(reference), len(other))
    rank = {op: index for index, op in enumerate(reference)}
    common = [rank[op] for op in other if op in rank]
    pairs = len(common) * (len(common) - 1) // 2
    return first, count_inversions(common), pairs


def divergent_accounts(balances_by_branch):
    """Contas cujo saldo não é igual em todas as réplicas."""
    columns = list(zip(*balances_by_branch.values()))
    return [account for account, values in enumerate(columns)
            if len(set(values)) > 1]


# --- relatório -------------------------------------------------------------

def check_delivery(reports):
    """Completude, duplicatas e FIFO de cada réplica (garantias da Parte 1)."""
    expected = {(report.peer_id, number) for report in reports.values()
                for number in range(report.originated)}
    print(f"{'branch':>6} {'applied':>7} {'missing':>7} {'duplicates':>10} "
          f"{'FIFO violations':>15} {'rejected':>8}  digest")
    totals = Counter()
    for peer_id, report in reports.items():
        entries = [(op.sender, op.number) for op in report.applied]
        counts = Counter(entries)
        missing = len(expected - counts.keys())
        duplicates = sum(count - 1 for count in counts.values())
        violations = fifo_violations(entries)
        rejected = sum(1 for op in report.applied if not op.accepted)
        totals.update(missing=missing, duplicates=duplicates,
                      violations=violations)
        print(f"{peer_id:>6} {len(entries):>7} {missing:>7} {duplicates:>10} "
              f"{violations:>15} {rejected:>8}  {report.digest}")
    print(f"Expected {len(expected)} operations per replica. Totals: "
          f"{totals['missing']} missing, {totals['duplicates']} duplicates, "
          f"{totals['violations']} FIFO violations")


def compare_states(reports):
    states = {}
    for peer_id, report in reports.items():
        states.setdefault(report.digest, []).append(peer_id)
    if len(states) == 1:
        print(f"Replica states: CONSISTENT (all {len(reports)} replicas with "
              f"digest {next(iter(states))})")
        return True

    print(f"Replica states: DIVERGENT ({len(states)} distinct states among "
          f"{len(reports)} replicas)")
    for digest, branches in states.items():
        print(f"  digest {digest}: branches {branches}")

    balances = {peer_id: list(report.balances)
                for peer_id, report in reports.items()}
    accounts = divergent_accounts(balances)
    n_accounts = len(next(iter(balances.values())))
    print(f"Divergent accounts: {len(accounts)} of {n_accounts}")
    header = "".join(f"{f'branch {peer_id}':>14}" for peer_id in balances)
    print(f"  {'acc':>3}{header}")
    for account in accounts[:_MAX_ACCOUNTS_SHOWN]:
        row = "".join(f"{money(values[account]):>14}"
                      for values in balances.values())
        print(f"  {account:>3}{row}")
    if len(accounts) > _MAX_ACCOUNTS_SHOWN:
        print(f"  ... and {len(accounts) - _MAX_ACCOUNTS_SHOWN} more")
    return False


def compare_orders(reports):
    """Ordem de aplicação de cada réplica comparada com a de menor id."""
    peer_ids = sorted(reports)
    reference_id = peer_ids[0]
    reference = [(op.sender, op.number) for op in reports[reference_id].applied]
    reference_ops = {(op.sender, op.number): op
                     for op in reports[reference_id].applied}
    print(f"Application order compared with branch {reference_id}:")
    for peer_id in peer_ids[1:]:
        applied = reports[peer_id].applied
        order = [(op.sender, op.number) for op in applied]
        first, inverted, pairs = order_difference(reference, order)
        outcome = sum(1 for op in applied
                      if (op.sender, op.number) in reference_ops
                      and reference_ops[(op.sender, op.number)].accepted
                      != op.accepted)
        if first is None:
            print(f"  branch {peer_id}: same order")
            continue
        share = 100 * inverted / pairs if pairs else 0
        print(f"  branch {peer_id}: first difference at position {first}; "
              f"{inverted} of {pairs} pairs inverted ({share:.1f}%); "
              f"{outcome} operations accepted in one replica and rejected in "
              "the other")
        if first < len(reference) and first < len(order):
            print(f"    position {first}: branch {reference_id} applied "
                  f"{reference[first]} {reference_ops[reference[first]].description}; "
                  f"branch {peer_id} applied {order[first]} "
                  f"{applied[first].description}")


def print_udp_stats(reports):
    fields = [field.name for field in mpcomm_pb2.PeerStats.DESCRIPTOR.fields]
    totals = {field: sum(getattr(report.stats, field)
                         for report in reports.values())
              for field in fields}
    held = sum(report.held for report in reports.values())
    print("UDP totals:", ", ".join(f"{k}={v}" for k, v in totals.items()),
          f"| held in FIFO queue: {held}")


def analyze(reports):
    check_delivery(reports)
    consistent = compare_states(reports)
    if not consistent:
        compare_orders(reports)
    print_udp_stats(reports)
    return consistent


# --- rodadas ---------------------------------------------------------------

def prompt_user():
    """('auto', n), ('interactive', 0) ou ('stop', 0)."""
    while True:
        try:
            text = input("Operations per branch for an automatic round, "
                         "'i' for an interactive round, 0 to terminate => ")
        except EOFError:
            return "stop", 0
        text = text.strip().lower()
        if text in ("i", "interactive"):
            return "interactive", 0
        try:
            n_ops = int(text)
        except ValueError:
            print("Please enter an integer or 'i'.")
            continue
        if n_ops < 0:
            print("Please enter a number greater than or equal to zero.")
            continue
        return ("stop", 0) if n_ops == 0 else ("auto", n_ops)


def wait_interactive_round():
    print("Interactive round open. Send operations with bankClient.py, e.g.:\n"
          "  python3 bankClient.py --branch 0 deposit 3 100\n"
          "  python3 bankClient.py --branch 1 interest 1\n"
          "  python3 bankClient.py --branch 2 balance\n"
          "Press Enter to close the round.")
    try:
        input()
    except EOFError:
        pass


def run_round(collector, peers, mode, n_ops, experiment_id, seed):
    collector.begin(experiment_id)
    interactive = mode == "interactive"
    peer_ids = [peer["id"] for peer in peers]
    description = ("interactive" if interactive
                   else f"automatic, {n_ops} operations per branch, seed {seed}")
    print(f"Round {experiment_id} ({description}), branches {peer_ids}")
    try:
        call_all(peers, "PrepareExperiment", mpcomm_pb2.PrepareRequest(
            experiment_id=experiment_id, n_ops=n_ops, seed=seed,
            interactive=interactive))
        started = time.monotonic()
        call_all(peers, "StartExperiment", mpcomm_pb2.Empty())
        if interactive:
            wait_interactive_round()
            call_all(peers, "FinishExperiment", mpcomm_pb2.Empty())
        print(f"Round {experiment_id}: waiting for the state reports...")
        reports = collector.wait_for_reports(peer_ids, RPC_LOG_WAIT_TIMEOUT)
    except (PeerCallError, TimeoutError) as error:
        print(f"Round {experiment_id} failed: {error}")
        print("Aborting the round on all replicas.")
        call_all(peers, "AbortExperiment", mpcomm_pb2.Empty(), strict=False)
        return
    print(f"Round {experiment_id} finished in "
          f"{time.monotonic() - started:.1f} s")
    analyze(reports)


def coordinate(collector):
    experiment_id = 0
    fixed_seed = os.getenv("WORKLOAD_SEED")
    while True:
        mode, n_ops = prompt_user()
        try:
            peers = rpcClient.list_peers(RPC_CALL_TIMEOUT)
        except grpc.RpcError as error:
            print("Could not reach the Group Manager:",
                  rpcClient.describe_error(error))
            if mode == "stop":
                return
            continue

        if mode == "stop":
            print("Stopping.")
            call_all(peers, "Stop", mpcomm_pb2.Empty(), strict=False)
            stop_group_manager()
            return

        if not peers:
            print("No replicas registered. Start the replicas and try again.")
            continue

        experiment_id += 1
        seed = int(fixed_seed) if fixed_seed else random.randrange(1 << 30)
        run_round(collector, peers, mode, n_ops, experiment_id, seed)


def main():
    configure_logging()
    collector = ReportCollector()
    server = grpc.server(ThreadPoolExecutor(max_workers=16))
    mpcomm_pb2_grpc.add_CoordinatorServicer_to_server(collector, server)
    server.add_insecure_port(f"{SERVER_BIND_ADDR}:{SERVER_RPC_PORT}")
    server.start()
    print(f"Coordinator gRPC listening on {SERVER_BIND_ADDR}:{SERVER_RPC_PORT}")

    try:
        coordinate(collector)
    except KeyboardInterrupt:
        print("\nInterrupted.")
    finally:
        server.stop(grace=1).wait()


if __name__ == "__main__":
    main()
