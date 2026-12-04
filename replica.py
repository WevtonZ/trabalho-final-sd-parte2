"""Réplica do banco (agência): servidor gRPC, grupo multicast e saldos.

Cada réplica tem uma cópia de todas as contas. Operações de clientes (via
``SubmitCommand``) e do gerador de carga são enviadas ao grupo por multicast;
nenhuma réplica altera o próprio estado na hora do envio. Todas, inclusive a
de origem, aplicam a operação quando o grupo a entrega (``_apply``), na ordem
de entrega. O estado final de cada réplica depende só dessa ordem.
"""

import json
import logging
import random
import signal
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from socket import (
    AF_INET,
    SO_RCVBUF,
    SO_REUSEADDR,
    SOCK_DGRAM,
    SOL_SOCKET,
    socket,
)

import grpc

import mpcomm_pb2
import mpcomm_pb2_grpc
import rpcClient
from bank import Bank, InvalidCommand, describe, validate
from constMP import (
    BANK_ACCOUNTS,
    BANK_INITIAL_CENTS,
    PEER_ADVERTISED_HOST,
    PEER_BIND_ADDR,
    PEER_RPC_PORT,
    PEER_SEND_MAX_MS,
    PEER_SEND_MIN_MS,
    PEER_UDP_PORT,
    RPC_CALL_TIMEOUT,
    UDP_DELAY_MS,
    UDP_JITTER_MS,
    UDP_LOSS_RATE,
    UDP_MAX_RETRIES,
    UDP_RCVBUF,
    UDP_RETRANSMIT_TIMEOUT,
    configure_logging,
)
from groupComm import GroupChannel
from workload import Workload

log = logging.getLogger("replica")

MY_INFO = mpcomm_pb2.PeerInfo(
    host=PEER_ADVERTISED_HOST,
    udp_port=PEER_UDP_PORT,
    rpc_port=PEER_RPC_PORT,
)

# Intervalo com que as threads verificam se a rodada foi abortada.
_POLL = 0.1
# Tempo que a réplica segue respondendo ACKs depois de entregar o relatório,
# para atender quem não recebeu o último ACK e ainda retransmite (como o
# TIME_WAIT do TCP).
_LINGER = 2.0


class RoundNotReady(Exception):
    """A rodada não aceita comandos agora (não começou ou está terminando)."""


def register_with_group_manager():
    log.info("Connecting to Group Manager gRPC...")
    with rpcClient.group_manager() as group_manager:
        reply = group_manager.Register(MY_INFO, timeout=RPC_CALL_TIMEOUT)
    log.info("Registered as branch %d (%s, UDP %d, gRPC %d)", reply.id,
             MY_INFO.host, MY_INFO.udp_port, MY_INFO.rpc_port)
    return reply.id


def unregister_from_group_manager():
    try:
        with rpcClient.group_manager() as group_manager:
            group_manager.Unregister(MY_INFO, timeout=RPC_CALL_TIMEOUT)
        log.info("Unregistered from the Group Manager.")
    except grpc.RpcError as error:
        # Expected when the Group Manager has already been stopped.
        log.info("Could not unregister: %s", rpcClient.describe_error(error))


class _Waiter:
    """Espera de um cliente pela aplicação da própria operação."""

    def __init__(self):
        self.event = threading.Event()
        self.result = None  # bank.Result, ou None se a rodada foi abortada


class Round:
    """Uma rodada: estado inicial do banco, grupo multicast e carga."""

    def __init__(self, my_id, experiment_id, n_ops, seed, interactive):
        self.my_id = my_id
        self.experiment_id = experiment_id
        self.n_ops = n_ops
        self.seed = seed
        self.interactive = interactive
        members = rpcClient.list_peers(RPC_CALL_TIMEOUT)
        if my_id not in [member["id"] for member in members]:
            raise RuntimeError(f"branch {my_id} is not in the group {members}")
        self.members = members

        # Toda rodada começa do mesmo estado, para as rodadas serem
        # comparáveis entre si.
        self.bank = Bank(BANK_ACCOUNTS, BANK_INITIAL_CENTS)
        self.applied = []  # (sender, number, accepted, descrição), em ordem
        self._state_lock = threading.Lock()  # bank, applied e _waiting
        self._waiting = {}  # seq de uma operação desta réplica -> _Waiter

        self.aborted = threading.Event()
        self.finish_requested = threading.Event()
        self.finished = False  # relatório pronto; só responde ACKs

        # Um único socket envia e recebe, para que os ACKs voltem à porta
        # UDP divulgada (o endereço de origem dos datagramas).
        self.sock = socket(AF_INET, SOCK_DGRAM)
        self.sock.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
        if UDP_RCVBUF > 0:
            self.sock.setsockopt(SOL_SOCKET, SO_RCVBUF, UDP_RCVBUF)
        # O timeout deixa o receptor perceber o fim ou abort da rodada.
        self.sock.settimeout(_POLL)
        try:
            self.sock.bind((PEER_BIND_ADDR, PEER_UDP_PORT))
        except OSError:
            self.sock.close()
            raise

        self.group = GroupChannel(
            self.sock, my_id, experiment_id, members, self._apply,
            loss_rate=UDP_LOSS_RATE,
            retransmit_timeout=UDP_RETRANSMIT_TIMEOUT,
            max_retries=UDP_MAX_RETRIES,
            delay_ms=UDP_DELAY_MS,
            jitter_ms=UDP_JITTER_MS,
        )
        self.group.start()
        self.sender_thread = None
        if UDP_LOSS_RATE > 0:
            log.info("Simulating UDP loss: %.0f%% of the datagrams",
                     UDP_LOSS_RATE * 100)
        if UDP_DELAY_MS or UDP_JITTER_MS:
            log.info("Emulating network delay: %g ms + up to %g ms of jitter",
                     UDP_DELAY_MS, UDP_JITTER_MS)

    # --- ciclo de vida -----------------------------------------------------

    @property
    def started(self):
        return self.sender_thread is not None

    def is_running(self):
        """True enquanto uma rodada iniciada não terminou.

        Depois de entregar o relatório a réplica ainda responde ACKs por
        _LINGER segundos, mas a rodada já é considerada concluída.
        """
        return (self.started and not self.finished
                and self.sender_thread.is_alive())

    def start(self):
        self.sender_thread = threading.Thread(
            target=self._run,
            name=f"round-{self.experiment_id}",
            daemon=True,
        )
        self.sender_thread.start()

    def request_finish(self):
        self.finish_requested.set()

    def abort(self):
        """Encerra a rodada, preparada ou em andamento, e libera o socket."""
        self.aborted.set()
        if self.sender_thread is not None:
            self.sender_thread.join(timeout=2)
        self._close()
        with self._state_lock:
            waiters = list(self._waiting.values())
            self._waiting.clear()
        for waiter in waiters:
            waiter.event.set()  # result None: a operação não foi aplicada

    def _close(self):
        self.group.close()
        self.sock.close()

    def _wait(self, wait_step):
        """Repete wait_step(_POLL) até ele dar True; False se abortar antes."""
        while not wait_step(_POLL):
            if self.aborted.is_set():
                return False
        return not self.aborted.is_set()

    def _run(self):
        try:
            log.info("Round %d: branch %d, members %s", self.experiment_id,
                     self.my_id, [m["id"] for m in self.members])
            self.group.announce()
            if not self._wait(self.group.handshake_complete.wait):
                return
            if self.n_ops and not self._generate():
                return
            if self.interactive:
                log.info("Interactive round: accepting commands from "
                         "bankClient until the coordinator ends the round.")
                if not self._wait(self.finish_requested.wait):
                    return
            self.group.finish()

            # Termina quando recebeu tudo de todos e todos confirmaram tudo
            # o que esta réplica enviou.
            if not self._wait(self.group.delivery_complete.wait):
                return
            if not self._wait(self.group.wait_until_acked):
                return
            self._finish()

            # Continua respondendo ACKs: outra réplica pode não ter recebido
            # o último ACK desta e ainda estar retransmitindo.
            self.aborted.wait(_LINGER)
        except OSError:
            if not self.aborted.is_set():
                raise
        finally:
            self._close()

    def _generate(self):
        """Envia n_ops operações aleatórias. False se a rodada abortar."""
        workload = Workload(self.seed, self.my_id, BANK_ACCOUNTS)
        for _ in range(self.n_ops):
            pause = random.uniform(PEER_SEND_MIN_MS, PEER_SEND_MAX_MS)
            if self.aborted.wait(pause / 1000):
                return False
            self.group.multicast(workload.next_command())
        log.info("Sent %d generated operations.", self.n_ops)
        return True

    # --- operações ---------------------------------------------------------

    def submit(self, command, timeout):
        """Envia a operação de um cliente ao grupo e espera esta réplica
        aplicá-la. Devolve (seq, bank.Result)."""
        command = validate(command, BANK_ACCOUNTS)
        if self.aborted.is_set() or not self.group.handshake_complete.is_set():
            raise RoundNotReady("the round has not started")
        waiter = _Waiter()

        def register(seq):
            with self._state_lock:
                self._waiting[seq] = waiter

        try:
            seq = self.group.multicast(command, before_send=register)
        except RuntimeError as error:
            raise RoundNotReady("the round is finishing") from error
        if not waiter.event.wait(timeout):
            raise TimeoutError(f"operation ({self.my_id}, {seq}) was sent "
                               "but not delivered yet")
        if waiter.result is None:
            raise RoundNotReady("the round was aborted")
        return seq, waiter.result

    def _apply(self, src, seq, body):
        """Chamado pelo grupo, na ordem de entrega, uma vez por operação."""
        command = body if body is not None else {}
        with self._state_lock:
            result = self.bank.apply(command)
            self.applied.append((src, seq, result.accepted, describe(command)))
            waiter = self._waiting.pop(seq, None) if src == self.my_id else None
        log.info("(%d,%d) %-38s %s %s", src, seq, describe(command),
                 "ok      " if result.accepted else "REJECTED", result.detail)
        if waiter is not None:
            waiter.result = result
            waiter.event.set()

    def query(self):
        with self._state_lock:
            return mpcomm_pb2.QueryReply(
                peer_id=self.my_id,
                experiment_id=self.experiment_id,
                balances=self.bank.snapshot(),
                digest=self.bank.digest(),
                applied=len(self.applied),
                finished=self.finished,
            )

    # --- fim da rodada -----------------------------------------------------

    def _finish(self):
        # Marca antes do RPC: assim que o coordenador recebe o último
        # relatório ele pode iniciar a próxima rodada, e esta já deve contar
        # como concluída.
        self.finished = True
        with self._state_lock:
            applied = list(self.applied)
            balances = self.bank.snapshot()
            digest = self.bank.digest()
        stats = self.group.stats()
        originated = self.group.sent_count

        with open(f"replica{self.my_id}_round{self.experiment_id}.json", "w",
                  encoding="utf-8") as output:
            json.dump({
                "branch": self.my_id,
                "round": self.experiment_id,
                "digest": digest,
                "balances": balances,
                "applied": [
                    {"op": [src, seq], "accepted": accepted, "command": text}
                    for src, seq, accepted, text in applied
                ],
            }, output, indent=1)

        log.info("Final state: digest %s, %d operations applied (%d rejected)",
                 digest, len(applied),
                 sum(1 for *_, accepted, _ in applied if not accepted))
        log.info("UDP stats: %s",
                 ", ".join(f"{k}={v}" for k, v in asdict(stats).items()))
        log.info("FIFO: %d messages arrived early and waited in the hold-back "
                 "queue", self.group.held_count)
        if stats.gave_up:
            log.warning("Gave up on %d packets after %d retransmissions",
                        stats.gave_up, UDP_MAX_RETRIES)

        report = mpcomm_pb2.StateReport(
            peer_id=self.my_id,
            experiment_id=self.experiment_id,
            originated=originated,
            applied=[
                mpcomm_pb2.AppliedOp(sender=src, number=seq,
                                     accepted=accepted, description=text)
                for src, seq, accepted, text in applied
            ],
            balances=balances,
            digest=digest,
            stats=mpcomm_pb2.PeerStats(**asdict(stats)),
            held=self.group.held_count,
        )
        try:
            with rpcClient.coordinator() as coordinator:
                coordinator.SubmitReport(report, timeout=RPC_CALL_TIMEOUT)
            log.info("State report sent to the coordinator.")
        except grpc.RpcError as error:
            log.warning("Could not submit the report: %s",
                        rpcClient.describe_error(error))


class PeerServicer(mpcomm_pb2_grpc.PeerServicer):
    def __init__(self, stop_event):
        self._lock = threading.Lock()
        self._stop_event = stop_event
        self.my_id = None  # definido depois do Register
        self.experiment = None

    def PrepareExperiment(self, request, context):
        if request.n_ops < 0 or (request.n_ops == 0 and not request.interactive):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT,
                          "a round needs n_ops > 0 or interactive mode")
        with self._lock:
            if self.my_id is None:
                context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                              "Replica is not registered yet")
            current = self.experiment
            if (current is not None and current.is_running()
                    and current.experiment_id == request.experiment_id):
                context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                              "Replica is already running this round")

            # There is a single coordinator, so a new round id means the
            # previous round is over. It may have finished, never started, or
            # be stuck because its abort was lost; in any case discard it.
            if current is not None and current.is_running():
                log.info("Discarding unfinished round %d.",
                         current.experiment_id)
            self._discard_experiment()
            try:
                self.experiment = Round(
                    self.my_id,
                    request.experiment_id,
                    request.n_ops,
                    request.seed,
                    request.interactive,
                )
            except (OSError, RuntimeError, grpc.RpcError) as error:
                message = f"Could not prepare: {rpcClient.describe_error(error)}"
                log.warning(message)
                context.abort(grpc.StatusCode.FAILED_PRECONDITION, message)

            return mpcomm_pb2.Reply(
                message=f"Branch {self.my_id} prepared "
                        f"(round {request.experiment_id})."
            )

    def StartExperiment(self, request, context):
        with self._lock:
            if self.experiment is None or self.experiment.started:
                context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                              "Replica has no prepared round")
            self.experiment.start()
            return mpcomm_pb2.Reply(message=f"Branch {self.my_id} started.")

    def FinishExperiment(self, request, context):
        with self._lock:
            if self.experiment is None or not self.experiment.started:
                context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                              "Replica has no running round")
            self.experiment.request_finish()
        return mpcomm_pb2.Reply(message=f"Branch {self.my_id} finishing.")

    def AbortExperiment(self, request, context):
        with self._lock:
            had_experiment = self.experiment is not None
            self._discard_experiment()
        if had_experiment:
            log.info("Round aborted by the coordinator.")
            return mpcomm_pb2.Reply(message="round aborted")
        return mpcomm_pb2.Reply(message="no round to abort")

    def SubmitCommand(self, request, context):
        with self._lock:
            current = self.experiment
        if current is None:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                          "No round is open; start one in the coordinator")
        remaining = context.time_remaining()
        timeout = RPC_CALL_TIMEOUT if remaining is None else max(remaining - 0.5, 0.1)
        try:
            seq, result = current.submit(rpcClient.command_from_proto(request),
                                         timeout)
        except InvalidCommand as error:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(error))
        except RoundNotReady as error:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, str(error))
        except TimeoutError as error:
            context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, str(error))
        return mpcomm_pb2.CommandReply(accepted=result.accepted,
                                       detail=result.detail,
                                       sender=self.my_id, number=seq)

    def Query(self, request, context):
        with self._lock:
            current = self.experiment
        if current is None:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                          "No round has been prepared yet")
        return current.query()

    def Stop(self, request, context):
        log.info("Terminating.")
        with self._lock:
            self._discard_experiment()
        self._stop_event.set()
        return mpcomm_pb2.Reply(message=f"Branch {self.my_id} stopping.")

    def shutdown(self):
        with self._lock:
            self._discard_experiment()

    def _discard_experiment(self):
        # Caller must hold self._lock.
        if self.experiment is not None:
            self.experiment.abort()
            self.experiment = None


def main():
    configure_logging()
    stop_event = threading.Event()
    # Ctrl+C or `kill` end the replica cleanly, so it unregisters first.
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signal_number, lambda *_: stop_event.set())
    servicer = PeerServicer(stop_event)
    server = grpc.server(ThreadPoolExecutor(max_workers=16))
    mpcomm_pb2_grpc.add_PeerServicer_to_server(servicer, server)
    server.add_insecure_port(f"{PEER_BIND_ADDR}:{PEER_RPC_PORT}")
    # Start serving before registering, so the coordinator can always reach
    # a replica that appears in the membership list.
    server.start()
    log.info("Replica gRPC listening on %s:%s", PEER_BIND_ADDR, PEER_RPC_PORT)

    registered = False
    try:
        servicer.my_id = register_with_group_manager()
        registered = True
        log.info("Waiting for the coordinator to start a round...")
        while not stop_event.wait(0.5):
            pass
        log.info("Shutting down.")
    except grpc.RpcError as error:
        log.error("Could not register with the Group Manager: %s",
                  rpcClient.describe_error(error))
    finally:
        servicer.shutdown()
        if registered:
            unregister_from_group_manager()
        server.stop(grace=1).wait()


if __name__ == "__main__":
    main()
