"""Testes automáticos.  Rodar com:  python3 -m unittest -v

- transporte (Parte 1b): canal confiável, perda, duplicatas;
- grupo: ordenação FIFO, fim da rodada, atraso emulado;
- aplicação (Parte 2): banco, gerador de carga, métricas do coordenador e
  argumentos do bankClient.

Usam sockets UDP reais na interface de loopback, sem gRPC nem outros
processos, e terminam em poucos segundos.
"""

import argparse
import itertools
import pickle
import random
import threading
import time
import unittest
from socket import AF_INET, SOCK_DGRAM, socket

import bankClient
import reliableUDP
import rpcClient
from bank import Bank, InvalidCommand, validate
from coordinator import (
    count_inversions,
    divergent_accounts,
    fifo_violations,
    order_difference,
)
from groupComm import FifoDelivery, GroupChannel
from reliableUDP import DATA, READY, STOP, ReliableChannel
from workload import Workload


class Endpoint:
    """Um socket UDP com um ReliableChannel e uma thread que recebe."""

    def __init__(self, my_id, peers, loss_rate=0.0, max_retries=30, seed=0,
                 delay_ms=0.0, jitter_ms=0.0):
        self.sock = socket(AF_INET, SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(0.05)
        self.peers = peers
        self.loss_rate = loss_rate
        self.max_retries = max_retries
        self.my_id = my_id
        self.seed = seed
        self.delay_ms = delay_ms
        self.jitter_ms = jitter_ms
        self.delivered = []
        self.arrival_times = []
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
            delay_ms=self.delay_ms, jitter_ms=self.jitter_ms,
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
                    self.arrival_times.append(time.monotonic())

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


class DelayTest(unittest.TestCase):
    """Atraso emulado (UDP_DELAY_MS / UDP_JITTER_MS)."""

    def test_datagrams_are_delayed_and_reordered(self):
        receiver = Endpoint(1, [])
        sender = Endpoint(0, [receiver.address], delay_ms=50, jitter_ms=50)
        receiver.start()
        sender.start()
        sent_at = time.monotonic()
        for seq in range(50):
            sender.channel.multicast(DATA, seq)
        self.assertTrue(sender.channel.wait_until_acked(timeout=10))
        sender.close()
        receiver.close()
        self.assertEqual(sorted(receiver.delivered), [(0, n) for n in range(50)])
        self.assertGreaterEqual(min(receiver.arrival_times) - sent_at, 0.045)
        # Cada datagrama tem seu próprio atraso: a ordem de chegada muda.
        self.assertGreater(fifo_violations(receiver.delivered), 0)
        # O prazo do ACK acompanha o RTT emulado: nada é reenviado à toa.
        self.assertEqual(sender.channel.stats().retransmissions, 0)


def fifo_feed(policy, arrivals):
    """Passa chegadas (remetente, número) pela política; devolve as entregas."""
    delivered = []
    for src, seq in arrivals:
        delivered += [(s, n) for s, n, _ in policy.on_receive(src, seq, None)]
    return delivered


def new_group(n_members=1, deliver=None):
    """GroupChannel sem socket, para alimentar _handle diretamente."""
    members = [{"id": i, "host": "127.0.0.1", "udp_port": 1}
               for i in range(n_members)]
    delivered = []
    group = GroupChannel(None, 0, 1, members,
                         deliver or (lambda s, n, b: delivered.append((s, n))))
    return group, delivered


def feed(group, packets):
    for kind, src, seq in packets:
        group._handle({"t": kind, "src": src, "seq": seq})


class FifoDeliveryTest(unittest.TestCase):
    """Ordenação FIFO: a fila de espera (FifoDelivery)."""

    def test_out_of_order_arrivals_are_delivered_in_fifo_order(self):
        policy = FifoDelivery()
        delivered = fifo_feed(policy, [(0, seq) for seq in [2, 0, 3, 1, 4]])
        self.assertEqual(delivered, [(0, n) for n in range(5)])
        self.assertEqual(policy.held_count, 2)  # o 2 e o 3 esperaram

    def test_senders_are_independent(self):
        # O 0 do remetente 0 está atrasado, mas isso não segura o remetente 1:
        # FIFO só ordena mensagens de um mesmo remetente.
        delivered = fifo_feed(FifoDelivery(),
                              [(0, 1), (1, 0), (1, 1), (0, 0)])
        self.assertEqual(delivered, [(1, 0), (1, 1), (0, 0), (0, 1)])

    def test_body_is_delivered_with_the_message(self):
        policy = FifoDelivery()
        self.assertEqual(policy.on_receive(0, 1, {"x": 1}), [])
        self.assertEqual(policy.on_receive(0, 0, {"x": 0}),
                         [(0, 0, {"x": 0}), (0, 1, {"x": 1})])

    def test_round_ends_only_after_the_gap_is_filled(self):
        group, delivered = new_group()
        feed(group, [(READY, 0, 0), (DATA, 0, 1), (DATA, 0, 2), (STOP, 0, 3)])
        self.assertTrue(group.handshake_complete.is_set())
        self.assertEqual(delivered, [])  # tudo esperando pelo 0
        self.assertFalse(group.delivery_complete.is_set())
        feed(group, [(DATA, 0, 0)])  # chega a retransmissão
        self.assertEqual(delivered, [(0, 0), (0, 1), (0, 2)])
        self.assertTrue(group.delivery_complete.is_set())

    def test_round_waits_for_every_member_stop(self):
        group, _ = new_group(n_members=2)
        feed(group, [(DATA, 0, 0), (STOP, 0, 1)])
        self.assertFalse(group.delivery_complete.is_set())
        feed(group, [(STOP, 1, 0)])  # o membro 1 não enviou nada
        self.assertTrue(group.delivery_complete.is_set())

    def test_fifo_over_real_lossy_transfer(self):
        # Ordem de chegada real produzida pelo canal com 30% de perda.
        _, receiver = run_transfer(200, loss_rate=0.3)
        arrivals = receiver.delivered
        self.assertGreater(fifo_violations(arrivals), 0)  # chegou fora de ordem
        delivered = fifo_feed(FifoDelivery(), arrivals)
        self.assertEqual(delivered, [(0, n) for n in range(200)])
        self.assertEqual(fifo_violations(delivered), 0)


class GroupChannelTest(unittest.TestCase):
    """Três membros no loopback, com atraso, perda e corpo das mensagens."""

    def test_every_member_delivers_every_message_once_in_fifo_order(self):
        n_members, n_messages = 3, 20
        sockets = []
        for _ in range(n_members):
            sock = socket(AF_INET, SOCK_DGRAM)
            sock.bind(("127.0.0.1", 0))
            sock.settimeout(0.05)
            sockets.append(sock)
        members = [{"id": i, "host": "127.0.0.1",
                    "udp_port": sock.getsockname()[1]}
                   for i, sock in enumerate(sockets)]
        delivered = {i: [] for i in range(n_members)}
        groups = [
            GroupChannel(sock, i, 1, members,
                         lambda s, n, body, i=i: delivered[i].append((s, n, body)),
                         loss_rate=0.1, retransmit_timeout=0.02,
                         delay_ms=5, jitter_ms=20)
            for i, sock in enumerate(sockets)
        ]
        try:
            for group in groups:
                group.channel._random.seed(group.my_id)
                group.start()
            for group in groups:
                group.announce()
            for group in groups:
                self.assertTrue(group.handshake_complete.wait(10))
            for n in range(n_messages):
                for group in groups:
                    seq = group.multicast({"from": group.my_id, "n": n})
                    self.assertEqual(seq, n)
            for group in groups:
                group.finish()
            for group in groups:
                self.assertTrue(group.delivery_complete.wait(15))
                self.assertTrue(group.wait_until_acked(15))
        finally:
            for group, sock in zip(groups, sockets):
                group.close()
                sock.close()

        expected = {(s, n) for s in range(n_members) for n in range(n_messages)}
        for member, entries in delivered.items():
            with self.subTest(member=member):
                ops = [(s, n) for s, n, _ in entries]
                self.assertEqual(len(ops), len(expected))
                self.assertEqual(set(ops), expected)
                self.assertEqual(fifo_violations(ops), 0)
                self.assertTrue(all(body == {"from": s, "n": n}
                                    for s, n, body in entries))

    def test_multicast_after_finish_fails(self):
        group, _ = new_group(n_members=0)  # sem destinatários: nada é enviado
        group.finish()
        with self.assertRaises(RuntimeError):
            group.multicast({"op": "DEPOSIT"})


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


class OrderMetricsTest(unittest.TestCase):
    def test_count_inversions_matches_brute_force(self):
        rng = random.Random(3)
        for size in (0, 1, 2, 7, 50):
            values = list(range(size))
            rng.shuffle(values)
            brute = sum(1 for i, j in itertools.combinations(range(size), 2)
                        if values[i] > values[j])
            self.assertEqual(count_inversions(values), brute)

    def test_order_difference(self):
        a = [(0, 0), (1, 0), (0, 1), (2, 0)]
        self.assertEqual(order_difference(a, list(a)), (None, 0, 6))
        b = [(0, 0), (0, 1), (1, 0), (2, 0)]
        self.assertEqual(order_difference(a, b), (1, 1, 6))
        self.assertEqual(order_difference(a, a[:3]), (3, 0, 3))

    def test_divergent_accounts(self):
        self.assertEqual(divergent_accounts({0: [1, 2, 3], 1: [1, 5, 3],
                                             2: [1, 2, 4]}), [1, 2])


class BankClientTest(unittest.TestCase):
    """Conversão e validação dos argumentos do bankClient (sem rede)."""

    def test_amounts_and_rates(self):
        self.assertEqual(bankClient.cents("100"), 10000)
        self.assertEqual(bankClient.cents("50,25"), 5025)
        self.assertEqual(bankClient.cents("0.5"), 50)
        self.assertEqual(bankClient.basis_points("1.5"), 150)
        for text in ("0", "-3", "1.001", "abc", "inf", "-inf", "nan", "snan"):
            with self.assertRaises(argparse.ArgumentTypeError, msg=text):
                bankClient.cents(text)
            with self.assertRaises(argparse.ArgumentTypeError, msg=text):
                bankClient.basis_points(text)

    def test_address(self):
        self.assertEqual(bankClient.address("10.0.0.1:5700"),
                         ("10.0.0.1", 5700))
        for text in ("10.0.0.1", ":5700", "host:", "host:abc", "host:70000"):
            with self.assertRaises(argparse.ArgumentTypeError, msg=text):
                bankClient.address(text)

    def test_commands_are_validated_before_sending(self):
        def command(*argv):
            return bankClient.build_command(bankClient.parse_args(argv))

        self.assertEqual(command("transfer", "1", "4", "300"),
                         {"op": "TRANSFER", "account": 1, "target": 4,
                          "amount": 30000})
        self.assertEqual(command("interest", "1"),
                         {"op": "INTEREST", "basis_points": 100})
        # Valores que não caberiam nos campos int32/int64 do protobuf são
        # rejeitados aqui, com mensagem, e não como exceção do protobuf.
        for argv in (("deposit", "99999999999", "10"),
                     ("deposit", "-1", "10"),
                     ("deposit", "3", "99999999999999999999"),
                     ("transfer", "2", "2", "10"),
                     ("interest", "200")):
            with self.assertRaises(InvalidCommand, msg=argv):
                command(*argv)


if __name__ == "__main__":
    unittest.main()
