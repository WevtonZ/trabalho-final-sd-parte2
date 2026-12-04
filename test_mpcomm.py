"""Testes automáticos.  Rodar com:  python3 -m unittest -v

- transporte (Parte 1b): canal confiável, perda, duplicatas;
- ordenação FIFO na fila de espera do MessageHandler;
- aplicação (Parte 2): banco, gerador de carga e métricas do coordenador.

Usam sockets UDP reais na interface de loopback, sem gRPC nem outros
processos, e terminam em poucos segundos.
"""

import contextlib
import io
import pickle
import threading
import unittest
from socket import AF_INET, SOCK_DGRAM, socket

import reliableUDP
import rpcClient
from bank import Bank, InvalidCommand, validate
from coordinator import divergent_accounts, fifo_violations
from reliableUDP import DATA, STOP, ReliableChannel
from replica import MessageHandler
from workload import Workload


class Endpoint:
    """Um socket UDP com um ReliableChannel e uma thread que recebe."""

    def __init__(self, my_id, peers, loss_rate=0.0, max_retries=30, seed=0):
        self.sock = socket(AF_INET, SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(0.05)
        self.peers = peers
        self.loss_rate = loss_rate
        self.max_retries = max_retries
        self.my_id = my_id
        self.seed = seed
        self.delivered = []
        self._stop = threading.Event()

    @property
    def address(self):
        host, port = self.sock.getsockname()
        return {"host": host, "udp_port": port}

    def start(self):
        self.channel = ReliableChannel(
            self.sock, self.my_id, 1, self.peers,
            loss_rate=self.loss_rate, retransmit_timeout=0.02,
            max_retries=self.max_retries,
        )
        self.channel._random.seed(self.seed)  # perdas reproduzíveis
        self.channel.start()
        self._thread = threading.Thread(target=self._receive, daemon=True)
        self._thread.start()

    def _receive(self):
        while not self._stop.is_set():
            try:
                raw, addr = self.sock.recvfrom(65535)
            except TimeoutError:
                continue
            except OSError:
                return
            packet = reliableUDP.decode(raw)
            if packet is not None:
                packet = self.channel.receive(packet, addr)
                if packet is not None:
                    self.delivered.append((packet["src"], packet["seq"]))

    def close(self):
        self._stop.set()
        self._thread.join()
        self.channel.close()
        self.sock.close()


def run_transfer(n_messages, loss_rate, max_retries=30):
    """Envia n_messages DATA de A para B e devolve (A, B)."""
    receiver = Endpoint(1, [], loss_rate, max_retries, seed=1)
    sender = Endpoint(0, [receiver.address], loss_rate, max_retries, seed=2)
    receiver.start()
    sender.start()
    for seq in range(n_messages):
        sender.channel.multicast(DATA, seq)
    sender.channel.wait_until_acked(timeout=20)
    sender.close()
    receiver.close()
    return sender, receiver


class DecodeTest(unittest.TestCase):
    def test_rejects_invalid_datagrams(self):
        invalid = [
            b"lixo",
            b"\xff\xfe",
            b"{}",
            pickle.dumps(("READY", 1)),  # formato antigo
            b'{"t":"DATA","exp":1,"src":"x","seq":0,"dst":0}',  # src não é int
            b'{"t":"ACK","exp":1,"src":0,"seq":0,"dst":0}',  # ACK sem ack_t
            b'{"t":"OUTRO","exp":1,"src":0,"seq":0,"dst":0}',
            b'{"t":"DATA","exp":1,"src":0,"seq":0,"dst":0,"body":[1]}',
            b'{"t":"READY","exp":1,"src":0,"seq":0,"dst":0,"body":{}}',
        ]
        for raw in invalid:
            with self.subTest(raw=raw):
                self.assertIsNone(reliableUDP.decode(raw))

    def test_round_trip(self):
        packet = {"t": DATA, "exp": 1, "src": 0, "seq": 3, "dst": 2}
        self.assertEqual(reliableUDP.decode(reliableUDP.encode(packet)), packet)

    def test_round_trip_with_body(self):
        packet = {"t": DATA, "exp": 1, "src": 0, "seq": 3, "dst": 2,
                  "body": {"op": "DEPOSIT", "account": 1, "amount": 500}}
        self.assertEqual(reliableUDP.decode(reliableUDP.encode(packet)), packet)


class ReliableChannelTest(unittest.TestCase):
    def test_no_loss(self):
        sender, receiver = run_transfer(100, loss_rate=0.0)
        stats = sender.channel.stats()
        self.assertEqual(sorted(receiver.delivered), [(0, n) for n in range(100)])
        self.assertEqual(stats.retransmissions, 0)
        self.assertEqual(stats.acks_received, 100)

    def test_loss_is_recovered_exactly_once(self):
        sender, receiver = run_transfer(200, loss_rate=0.3)
        sender_stats = sender.channel.stats()
        receiver_stats = receiver.channel.stats()
        # Todas chegaram, cada uma uma única vez...
        self.assertEqual(sorted(receiver.delivered), [(0, n) for n in range(200)])
        # ...porque houve retransmissões e duplicatas descartadas.
        self.assertGreater(sender_stats.retransmissions, 0)
        self.assertGreater(receiver_stats.duplicates, 0)
        self.assertEqual(sender_stats.gave_up, 0)

    def test_without_retransmission_messages_are_lost(self):
        sender, receiver = run_transfer(200, loss_rate=0.3, max_retries=0)
        self.assertLess(len(receiver.delivered), 200)
        self.assertEqual(sender.channel.stats().retransmissions, 0)

    def test_duplicate_is_acked_but_not_delivered(self):
        receiver = Endpoint(1, [])
        receiver.start()
        packet = {"t": DATA, "exp": 1, "src": 0, "seq": 0, "dst": 0}
        address = ("127.0.0.1", receiver.address["udp_port"])
        self.assertIsNotNone(receiver.channel.receive(dict(packet), address))
        self.assertIsNone(receiver.channel.receive(dict(packet), address))
        stats = receiver.channel.stats()
        receiver.close()
        self.assertEqual(stats.acks_sent, 2)  # o ACK repetido é necessário
        self.assertEqual(stats.duplicates, 1)


class FifoMetricTest(unittest.TestCase):
    def test_fifo_violations(self):
        self.assertEqual(fifo_violations([(0, 0), (1, 0), (0, 1), (1, 1)]), 0)
        self.assertEqual(fifo_violations([(0, 1), (0, 0), (0, 3), (0, 2)]), 2)
        self.assertEqual(fifo_violations([(0, 2), (0, 0), (0, 1)]), 2)


def new_handler(expected_peers=1):
    """MessageHandler sem socket, para alimentar _handle diretamente."""
    delivered = []
    handler = MessageHandler(
        None, None, peer_id=0, experiment_id=1, expected_peers=expected_peers,
        stop_receiving=threading.Event(),
        deliver=lambda src, seq, body: delivered.append((src, seq, body)))
    return handler, delivered


def feed(handler, packets):
    """Entrega pacotes (tipo, remetente, número[, body]) ao handler, sem
    imprimir."""
    with contextlib.redirect_stdout(io.StringIO()):
        for kind, src, seq, *body in packets:
            packet = {"t": kind, "src": src, "seq": seq}
            if body:
                packet["body"] = body[0]
            handler._handle(packet)


def ops(delivered):
    return [(src, seq) for src, seq, _ in delivered]


class FifoDeliveryTest(unittest.TestCase):
    """Ordenação FIFO: a fila de espera do MessageHandler."""

    def test_out_of_order_arrivals_are_delivered_in_fifo_order(self):
        handler, delivered = new_handler()
        feed(handler, [(DATA, 0, seq) for seq in [2, 0, 3, 1, 4]]
             + [(STOP, 0, 5)])
        self.assertEqual(ops(delivered), [(0, n) for n in range(5)])
        self.assertEqual(handler.held_count, 2)  # o 2 e o 3 esperaram
        self.assertTrue(handler.delivery_complete.is_set())

    def test_senders_are_independent(self):
        # O 0 da agência 0 está atrasado, mas isso não segura a agência 1:
        # FIFO só ordena operações de uma mesma agência.
        handler, delivered = new_handler(expected_peers=2)
        feed(handler, [(DATA, 0, 1), (DATA, 1, 0), (DATA, 1, 1), (DATA, 0, 0)])
        self.assertEqual(ops(delivered), [(1, 0), (1, 1), (0, 0), (0, 1)])

    def test_body_is_delivered_with_the_message(self):
        handler, delivered = new_handler()
        feed(handler, [(DATA, 0, 1, {"x": 1})])
        self.assertEqual(delivered, [])
        feed(handler, [(DATA, 0, 0, {"x": 0})])
        self.assertEqual(delivered, [(0, 0, {"x": 0}), (0, 1, {"x": 1})])

    def test_round_ends_only_after_the_gap_is_filled(self):
        handler, delivered = new_handler()
        feed(handler, [(DATA, 0, 1), (DATA, 0, 2), (STOP, 0, 3)])
        self.assertEqual(delivered, [])  # tudo esperando pelo 0
        self.assertFalse(handler.delivery_complete.is_set())
        feed(handler, [(DATA, 0, 0)])  # chega a retransmissão
        self.assertEqual(ops(delivered), [(0, 0), (0, 1), (0, 2)])
        self.assertTrue(handler.delivery_complete.is_set())

    def test_fifo_over_real_lossy_transfer(self):
        # Ordem de chegada real produzida pelo canal com 30% de perda.
        _, receiver = run_transfer(200, loss_rate=0.3)
        arrivals = receiver.delivered
        self.assertGreater(fifo_violations(arrivals), 0)  # chegou fora de ordem
        handler, delivered = new_handler()
        feed(handler, [(DATA, src, seq) for src, seq in arrivals]
             + [(STOP, 0, 200)])
        self.assertEqual(ops(delivered), [(0, n) for n in range(200)])
        self.assertEqual(fifo_violations(ops(delivered)), 0)
        self.assertTrue(handler.delivery_complete.is_set())


def deposit(account, amount):
    return {"op": "DEPOSIT", "account": account, "amount": amount}


def withdraw(account, amount):
    return {"op": "WITHDRAW", "account": account, "amount": amount}


def interest(basis_points):
    return {"op": "INTEREST", "basis_points": basis_points}


class BankTest(unittest.TestCase):
    def test_deposit_and_interest_do_not_commute(self):
        # Exemplo do livro (Cap. 5): R$ 1000 + R$ 100 e juros de 1%.
        first = Bank(1, 100_000)
        first.apply(deposit(0, 10_000))
        first.apply(interest(100))
        second = Bank(1, 100_000)
        second.apply(interest(100))
        second.apply(deposit(0, 10_000))
        self.assertEqual(first.balance(0), 111_100)   # R$ 1111,00
        self.assertEqual(second.balance(0), 111_000)  # R$ 1110,00
        self.assertNotEqual(first.digest(), second.digest())

    def test_withdraw_outcome_depends_on_order(self):
        first = Bank(1, 10_000)
        self.assertTrue(first.apply(deposit(0, 5_000)).accepted)
        self.assertTrue(first.apply(withdraw(0, 12_000)).accepted)
        second = Bank(1, 10_000)
        self.assertFalse(second.apply(withdraw(0, 12_000)).accepted)
        self.assertTrue(second.apply(deposit(0, 5_000)).accepted)
        self.assertEqual((first.balance(0), second.balance(0)), (3_000, 15_000))

    def test_transfer_conserves_money(self):
        bank = Bank(3, 10_000)
        self.assertTrue(bank.apply({"op": "TRANSFER", "account": 0,
                                    "target": 2, "amount": 7_000}).accepted)
        self.assertFalse(bank.apply({"op": "TRANSFER", "account": 0,
                                     "target": 1, "amount": 7_000}).accepted)
        self.assertEqual(bank.snapshot(), [3_000, 10_000, 17_000])
        self.assertEqual(bank.total(), 30_000)

    def test_same_sequence_gives_same_state(self):
        commands = [cmd for _, cmd in zip(range(300),
                                          iter(Workload(5, 0, 10).next_command, None))]
        banks = [Bank(10, 100_000) for _ in range(2)]
        for bank in banks:
            for command in commands:
                bank.apply(command)
        self.assertEqual(banks[0].digest(), banks[1].digest())

    def test_invalid_commands(self):
        invalid = [
            None,
            {"op": "ROB", "account": 0, "amount": 1},
            {"op": "DEPOSIT", "account": 0},
            {"op": "DEPOSIT", "account": 10, "amount": 1},
            {"op": "DEPOSIT", "account": 0, "amount": 0},
            {"op": "DEPOSIT", "account": 0, "amount": 1.5},
            {"op": "DEPOSIT", "account": True, "amount": 1},
            {"op": "TRANSFER", "account": 1, "target": 1, "amount": 1},
            {"op": "INTEREST", "basis_points": 0},
        ]
        bank = Bank(10, 100)
        for command in invalid:
            with self.subTest(command=command):
                with self.assertRaises(InvalidCommand):
                    validate(command, 10)
                # Entregue mesmo assim, é rejeitado sem mudar o estado.
                self.assertFalse(bank.apply(command).accepted)
        self.assertEqual(bank.snapshot(), [100] * 10)

    def test_validate_drops_extra_fields(self):
        self.assertEqual(validate({"op": "INTEREST", "basis_points": 5,
                                   "account": 3}, 10),
                         {"op": "INTEREST", "basis_points": 5})

    def test_proto_conversion(self):
        command = {"op": "TRANSFER", "account": 1, "target": 2, "amount": 300}
        message = rpcClient.command_to_proto(command)
        self.assertEqual(rpcClient.command_from_proto(message), command)


class WorkloadTest(unittest.TestCase):
    def take(self, workload, n):
        return [workload.next_command() for _ in range(n)]

    def test_same_seed_same_commands(self):
        self.assertEqual(self.take(Workload(42, 1, 10), 100),
                         self.take(Workload(42, 1, 10), 100))
        self.assertNotEqual(self.take(Workload(42, 1, 10), 100),
                            self.take(Workload(42, 2, 10), 100))

    def test_generated_commands_are_valid(self):
        for command in self.take(Workload(1, 0, 10), 500):
            self.assertEqual(validate(command, 10), command)
        for command in self.take(Workload(1, 0, 1), 50):
            validate(command, 1)  # com uma conta não há transferência


class StateMetricsTest(unittest.TestCase):
    def test_divergent_accounts(self):
        self.assertEqual(divergent_accounts({0: [1, 2, 3], 1: [1, 5, 3],
                                             2: [1, 2, 4]}), [1, 2])


if __name__ == "__main__":
    unittest.main()
