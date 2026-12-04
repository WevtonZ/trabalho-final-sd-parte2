"""Réplica do banco (agência): servidor gRPC, grupo multicast e saldos.

Cada réplica tem uma cópia de todas as contas. Operações de clientes (via
``SubmitCommand``) e do gerador de carga são enviadas ao grupo por multicast;
nenhuma réplica altera o próprio estado na hora do envio. Todas, inclusive a
de origem, aplicam a operação quando o grupo a entrega (``_apply``), na ordem
de entrega. O estado final de cada réplica depende só dessa ordem.
"""

import json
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
import reliableUDP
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
    UDP_LOSS_RATE,
    UDP_MAX_RETRIES,
    UDP_RCVBUF,
    UDP_RETRANSMIT_TIMEOUT,
)
from reliableUDP import DATA, READY, STOP
from workload import Workload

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
    print("Connecting to Group Manager gRPC...")
    with rpcClient.group_manager() as group_manager:
        group_manager.Register(MY_INFO, timeout=RPC_CALL_TIMEOUT)
    print("Registered replica:", (MY_INFO.host, MY_INFO.udp_port,
                                  MY_INFO.rpc_port))


def unregister_from_group_manager():
    try:
        with rpcClient.group_manager() as group_manager:
            group_manager.Unregister(MY_INFO, timeout=RPC_CALL_TIMEOUT)
        print("Unregistered from the Group Manager.")
    except grpc.RpcError as error:
        # Expected when the Group Manager has already been stopped.
        print("Could not unregister:", rpcClient.describe_error(error))


class MessageHandler(threading.Thread):
    """Recebe os pacotes UDP de uma rodada e entrega as operações ao banco.

    ACKs, retransmissões e duplicatas são resolvidos pelo ReliableChannel;
    aqui só chegam pacotes novos, que são entregues em ordem FIFO por
    agência e repassados a ``deliver(src, seq, body)``. A thread continua
    rodando depois que tudo foi entregue, para seguir respondendo ACKs, até
    ``stop_receiving``.
    """

    def __init__(self, sock, channel, peer_id, experiment_id, expected_peers,
                 stop_receiving, deliver):
        super().__init__(name=f"message-handler-{peer_id}", daemon=True)
        self.sock = sock
        self.channel = channel
        self.peer_id = peer_id
        self.experiment_id = experiment_id
        self.expected_peers = expected_peers
        self.stop_receiving = stop_receiving
        self.deliver = deliver
        self.handshake_complete = threading.Event()
        self.delivery_complete = threading.Event()
        self._handshakes = set()
        self._announced = {}  # remetente -> quantidade de DATA (do STOP)
        self._delivered = {}  # remetente -> quantidade de DATA entregues
        self._held = {}       # remetente -> {seq: body} esperando (FIFO)
        self.held_count = 0   # mensagens que chegaram adiantadas e esperaram

    def run(self):
        print("Handler is ready. Waiting for the handshakes...")
        while not self.stop_receiving.is_set():
            try:
                raw, addr = self.sock.recvfrom(65535)
            except (TimeoutError, ConnectionError):
                # ConnectionError: no Windows, um ICMP "porta inacessível"
                # de um envio anterior aparece no recvfrom; basta ignorar.
                continue
            except OSError:
                return  # socket fechado pelo fim ou abort da rodada

            packet = reliableUDP.decode(raw)
            if packet is None or packet["exp"] != self.experiment_id:
                continue  # datagrama inválido ou de outra rodada
            packet = self.channel.receive(packet, addr)
            if packet is not None:
                self._handle(packet)

    def _handle(self, packet):
        kind, src, seq = packet["t"], packet["src"], packet["seq"]
        if kind == READY:
            self._handshakes.add(src)
            print("--- Handshake received:", src)
            if len(self._handshakes) >= self.expected_peers:
                if not self.handshake_complete.is_set():
                    print("Received all handshakes. Receiving operations.")
                self.handshake_complete.set()
        elif kind == DATA:
            self._on_data(src, seq, packet.get("body"))
        elif kind == STOP:
            self._announced[src] = seq
        self._check_complete()

    def _on_data(self, src, seq, body):
        """Ordenação FIFO com fila de espera (hold-back queue).

        A operação só é entregue quando todas as anteriores da mesma agência
        já foram; quem chega adiantado espera na fila, junto com o conteúdo.
        Como os números começam em 0, o próximo número esperado de uma
        agência é a quantidade de operações já entregues dela.

        Agências diferentes são independentes: FIFO não define como
        intercalar operações de agências diferentes.
        """
        held = self._held.setdefault(src, {})
        held[seq] = body
        expected = self._delivered.get(src, 0)
        if seq != expected:
            self.held_count += 1
            print(f"Operation {seq} from branch {src} held "
                  f"(waiting for {expected})")
        while expected in held:
            body = held.pop(expected)
            self._delivered[src] = expected + 1
            self.deliver(src, expected, body)
            expected += 1

    def _check_complete(self):
        """A rodada termina quando todos anunciaram o fim (STOP) e todas as
        operações anunciadas foram entregues."""
        if self.delivery_complete.is_set():
            return
        if len(self._announced) < self.expected_peers:
            return
        if all(self._delivered.get(src, 0) >= count
               for src, count in self._announced.items()):
            print("All operations delivered.")
            self.delivery_complete.set()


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
        self.members = rpcClient.list_peers(RPC_CALL_TIMEOUT)
        if not 0 <= my_id < len(self.members):
            raise RuntimeError(f"branch {my_id} is not in the group "
                               f"{self.members}")

        # Toda rodada começa do mesmo estado, para as rodadas serem
        # comparáveis entre si.
        self.bank = Bank(BANK_ACCOUNTS, BANK_INITIAL_CENTS)
        self.applied = []  # (sender, number, accepted, descrição), em ordem
        self._state_lock = threading.Lock()  # bank, applied e _waiting
        self._waiting = {}  # seq de uma operação desta réplica -> _Waiter

        self.aborted = threading.Event()
        self.stop_receiving = threading.Event()
        self.finish_requested = threading.Event()
        self.finished = False  # relatório pronto; só responde ACKs
        self._send_lock = threading.Lock()  # numeração das operações enviadas
        self._next_seq = 0
        self._sending_closed = False  # STOP enviado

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

        self.channel = reliableUDP.ReliableChannel(
            self.sock,
            my_id,
            experiment_id,
            self.members,
            loss_rate=UDP_LOSS_RATE,
            retransmit_timeout=UDP_RETRANSMIT_TIMEOUT,
            max_retries=UDP_MAX_RETRIES,
        )
        self.handler = MessageHandler(
            self.sock,
            self.channel,
            my_id,
            experiment_id,
            len(self.members),
            self.stop_receiving,
            self._apply,
        )
        self.channel.start()
        self.handler.start()
        self.sender_thread = None
        if UDP_LOSS_RATE > 0:
            print(f"Simulating UDP loss: {UDP_LOSS_RATE:.0%} of the datagrams")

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
        self.stop_receiving.set()
        self.handler.join(timeout=2)
        if self.sender_thread is not None:
            self.sender_thread.join(timeout=2)
        self._close()
        with self._state_lock:
            waiters = list(self._waiting.values())
            self._waiting.clear()
        for waiter in waiters:
            waiter.event.set()  # result None: a operação não foi aplicada

    def _close(self):
        self.stop_receiving.set()
        self.channel.close()
        self.sock.close()

    def _wait(self, wait_step):
        """Repete wait_step(_POLL) até ele dar True; False se abortar antes."""
        while not wait_step(_POLL):
            if self.aborted.is_set():
                return False
        return not self.aborted.is_set()

    def _run(self):
        try:
            print(f"Round {self.experiment_id}: I am branch {self.my_id}. "
                  f"Sending handshake to {len(self.members)} branches")
            self.channel.multicast(READY, 0)
            if not self._wait(self.handler.handshake_complete.wait):
                return
            if self.n_ops and not self._generate():
                return
            if self.interactive:
                print("Interactive round: accepting commands from bankClient "
                      "until the coordinator ends the round.")
                if not self._wait(self.finish_requested.wait):
                    return
            # O STOP leva a quantidade de operações enviadas: quem recebe
            # sabe quantas esperar, mesmo que o STOP chegue antes de alguma
            # retransmissão.
            with self._send_lock:
                self._sending_closed = True
                self.channel.multicast(STOP, self._next_seq)

            # Termina quando recebeu tudo de todos e todos confirmaram tudo
            # o que esta réplica enviou.
            if not self._wait(self.handler.delivery_complete.wait):
                return
            if not self._wait(self.channel.wait_until_acked):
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
            self.handler.join(timeout=2)

    def _generate(self):
        """Envia n_ops operações aleatórias. False se a rodada abortar."""
        workload = Workload(self.seed, self.my_id, BANK_ACCOUNTS)
        for _ in range(self.n_ops):
            pause = random.uniform(PEER_SEND_MIN_MS, PEER_SEND_MAX_MS)
            if self.aborted.wait(pause / 1000):
                return False
            self._multicast(workload.next_command())
        print(f"Sent {self.n_ops} generated operations.")
        return True

    def _multicast(self, command, waiter=None):
        """Envia a operação ao grupo e devolve o número de sequência usado.

        O ``waiter`` é registrado antes do envio, sob o mesmo lock, para não
        haver corrida com a entrega da própria operação.
        """
        with self._send_lock:
            if self._sending_closed:
                raise RoundNotReady("the round is finishing")
            seq = self._next_seq
            self._next_seq += 1
            if waiter is not None:
                with self._state_lock:
                    self._waiting[seq] = waiter
            self.channel.multicast(DATA, seq, command)
            return seq

    # --- operações ---------------------------------------------------------

    def submit(self, command, timeout):
        """Envia a operação de um cliente ao grupo e espera esta réplica
        aplicá-la. Devolve (seq, bank.Result)."""
        command = validate(command, BANK_ACCOUNTS)
        if (self.aborted.is_set()
                or not self.handler.handshake_complete.is_set()):
            raise RoundNotReady("the round has not started")
        waiter = _Waiter()
        seq = self._multicast(command, waiter)
        if not waiter.event.wait(timeout):
            raise TimeoutError(f"operation ({self.my_id}, {seq}) was sent "
                               "but not delivered yet")
        if waiter.result is None:
            raise RoundNotReady("the round was aborted")
        return seq, waiter.result

    def _apply(self, src, seq, body):
        """Chamado pelo MessageHandler, na ordem de entrega, uma vez por
        operação."""
        command = body if body is not None else {}
        with self._state_lock:
            result = self.bank.apply(command)
            self.applied.append((src, seq, result.accepted, describe(command)))
            waiter = self._waiting.pop(seq, None) if src == self.my_id else None
        print(f"({src},{seq}) {describe(command):<38} "
              f"{'ok      ' if result.accepted else 'REJECTED'} {result.detail}")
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
        stats = self.channel.stats()
        with self._send_lock:
            originated = self._next_seq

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

        rejected = sum(1 for *_, accepted, _ in applied if not accepted)
        print(f"Final state: digest {digest}, {len(applied)} operations "
              f"applied ({rejected} rejected)")
        print("UDP stats:", ", ".join(f"{k}={v}" for k, v in asdict(stats).items()))
        print(f"FIFO: {self.handler.held_count} operations arrived early and "
              "waited in the hold-back queue")
        if stats.gave_up:
            print(f"WARNING: gave up on {stats.gave_up} packets after "
                  f"{UDP_MAX_RETRIES} retransmissions")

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
            held=self.handler.held_count,
        )
        try:
            with rpcClient.coordinator() as coordinator:
                coordinator.SubmitReport(report, timeout=RPC_CALL_TIMEOUT)
            print("State report sent to the coordinator.")
        except grpc.RpcError as error:
            print("Could not submit the report:",
                  rpcClient.describe_error(error))


class PeerServicer(mpcomm_pb2_grpc.PeerServicer):
    def __init__(self, stop_event):
        self._lock = threading.Lock()
        self._stop_event = stop_event
        self.my_id = None  # posição na lista do Group Manager (Prepare)
        self.experiment = None

    def PrepareExperiment(self, request, context):
        if request.n_ops < 0 or (request.n_ops == 0 and not request.interactive):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT,
                          "a round needs n_ops > 0 or interactive mode")
        with self._lock:
            current = self.experiment
            if (current is not None and current.is_running()
                    and current.experiment_id == request.experiment_id):
                context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                              "Replica is already running this round")

            # There is a single coordinator, so a new round id means the
            # previous round is over. It may have finished, never started, or
            # be stuck because its abort was lost; in any case discard it.
            if current is not None and current.is_running():
                print(f"Discarding unfinished round {current.experiment_id}.")
            self._discard_experiment()
            self.my_id = request.peer_id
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
                print(message)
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
            print("Round aborted by the coordinator.")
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
        print("Terminating.")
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
    print(f"Replica gRPC listening on {PEER_BIND_ADDR}:{PEER_RPC_PORT}")

    registered = False
    try:
        register_with_group_manager()
        registered = True
        print("Waiting for the coordinator to start a round...")
        while not stop_event.wait(0.5):
            pass
        print("Shutting down.")
    except grpc.RpcError as error:
        print("Could not register with the Group Manager:",
              rpcClient.describe_error(error))
    finally:
        servicer.shutdown()
        if registered:
            unregister_from_group_manager()
        server.stop(grace=1).wait()


if __name__ == "__main__":
    main()
