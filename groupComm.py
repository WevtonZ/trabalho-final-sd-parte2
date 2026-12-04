"""Comunicação em grupo: multicast confiável + política de entrega.

Camadas de um processo (de baixo para cima):

    reliableUDP.ReliableChannel   ACK, retransmissão, descarte de duplicatas
    GroupChannel (este módulo)    handshake, fim da rodada, ordem de entrega
    aplicação (bank.py)           recebe as mensagens já ordenadas

``GroupChannel`` não sabe o que as mensagens significam: recebe um ``body``
(objeto JSON) da aplicação, faz multicast e chama ``deliver(src, seq, body)``
quando a ``DeliveryPolicy`` libera a mensagem. A política é a única parte que
decide a ordem. Esta parte do trabalho usa ``FifoDelivery``; uma política de
ordem total (Parte 3) implementa a mesma interface.
"""

import logging
import threading

import reliableUDP
from reliableUDP import DATA, READY, STOP

log = logging.getLogger(__name__)

# Intervalo com que a thread de recepção verifica se deve parar.
_POLL = 0.1


class DeliveryPolicy:
    """Decide quando uma mensagem recebida pode ser entregue à aplicação.

    ``on_receive`` é chamado uma única vez por mensagem (o canal confiável já
    descartou as duplicatas) e devolve a lista de mensagens que podem ser
    entregues agora, na ordem de entrega: ``[(src, seq, body), ...]``.
    """

    def on_receive(self, src, seq, body):
        raise NotImplementedError

    def delivered_count(self, src):
        """Quantas mensagens de ``src`` já foram entregues."""
        raise NotImplementedError


class FifoDelivery(DeliveryPolicy):
    """Ordem FIFO com fila de espera (hold-back queue) por remetente.

    Uma mensagem só é entregue depois de todas as anteriores do mesmo
    remetente. Quem chega adiantado espera na fila; ao entregar a esperada,
    liberam-se as seguintes que já estavam na fila. Como os números começam
    em 0, o próximo número esperado de um remetente é a quantidade de
    mensagens já entregues dele.

    Remetentes diferentes são independentes: FIFO não define como intercalar
    mensagens de agências diferentes, e é isso que permite a divergência.
    """

    def __init__(self):
        self._held = {}       # remetente -> {seq: body} esperando na fila
        self._delivered = {}  # remetente -> quantidade entregue
        self.held_count = 0   # mensagens que chegaram adiantadas e esperaram

    def on_receive(self, src, seq, body):
        held = self._held.setdefault(src, {})
        held[seq] = body
        expected = self._delivered.get(src, 0)
        if seq != expected:
            self.held_count += 1
            log.debug("message %s from %s held (waiting for %s)",
                      seq, src, expected)
        ready = []
        while expected in held:
            ready.append((src, expected, held.pop(expected)))
            expected += 1
        self._delivered[src] = expected
        return ready

    def delivered_count(self, src):
        return self._delivered.get(src, 0)


class GroupChannel:
    """Grupo de processos de uma rodada, sobre um socket UDP já vinculado.

    - ``announce()`` envia o READY; ``handshake_complete`` indica que todos
      os membros estão prontos para receber.
    - ``multicast(body)`` envia uma mensagem a todos, inclusive a si; o
      processo também só aplica a própria mensagem quando ela é entregue.
    - ``finish()`` envia o STOP com a quantidade de mensagens enviadas.
      ``delivery_complete`` indica que todos enviaram STOP e todas as
      mensagens anunciadas foram entregues.

    ``deliver`` é chamado sempre pela thread de recepção, uma mensagem por
    vez, então a aplicação não precisa de lock para aplicar as entregas.
    """

    def __init__(self, sock, my_id, experiment_id, members, deliver, *,
                 policy=None, loss_rate=0.0, retransmit_timeout=0.1,
                 max_retries=30, delay_ms=0.0, jitter_ms=0.0):
        self.sock = sock
        self.my_id = my_id
        self.experiment_id = experiment_id
        self.member_ids = [m["id"] for m in members]
        self.deliver = deliver
        self.policy = policy if policy is not None else FifoDelivery()
        self.channel = reliableUDP.ReliableChannel(
            sock, my_id, experiment_id, members,
            loss_rate=loss_rate,
            retransmit_timeout=retransmit_timeout,
            max_retries=max_retries,
            delay_ms=delay_ms,
            jitter_ms=jitter_ms,
        )
        self.handshake_complete = threading.Event()
        self.delivery_complete = threading.Event()
        self._stop_receiving = threading.Event()
        self._send_lock = threading.Lock()
        self._next_seq = 0
        self._finished = False
        self._handshakes = set()
        self._announced = {}  # remetente -> quantidade de DATA (do STOP)
        self._thread = threading.Thread(
            target=self._receive_loop,
            name=f"group-receiver-{my_id}",
            daemon=True,
        )

    # --- ciclo de vida -----------------------------------------------------

    def start(self):
        self.channel.start()
        self._thread.start()

    def close(self):
        """Para a recepção e as retransmissões. Não fecha o socket."""
        self._stop_receiving.set()
        if self._thread.is_alive() and threading.current_thread() is not self._thread:
            self._thread.join(timeout=2)
        self.channel.close()

    def stats(self):
        return self.channel.stats()

    @property
    def held_count(self):
        return getattr(self.policy, "held_count", 0)

    # --- envio -------------------------------------------------------------

    def announce(self):
        self.channel.multicast(READY, 0)

    @property
    def sent_count(self):
        with self._send_lock:
            return self._next_seq

    def multicast(self, body, before_send=None):
        """Envia ``body`` ao grupo e devolve o número de sequência usado.

        ``before_send(seq)``, se informado, roda antes do envio e sob o
        mesmo lock: serve para a aplicação registrar a espera pela própria
        entrega sem corrida com a thread de recepção.
        """
        with self._send_lock:
            if self._finished:
                raise RuntimeError("the round is finishing")
            seq = self._next_seq
            self._next_seq += 1
            if before_send is not None:
                before_send(seq)
            self.channel.multicast(DATA, seq, body)
            return seq

    def finish(self):
        """Anuncia o fim dos envios. Depois disso ``multicast`` falha."""
        with self._send_lock:
            if self._finished:
                return
            self._finished = True
            # O STOP leva a quantidade de mensagens enviadas: quem recebe
            # sabe quantas esperar, mesmo que o STOP chegue antes de alguma
            # retransmissão.
            self.channel.multicast(STOP, self._next_seq)

    def wait_until_acked(self, timeout):
        return self.channel.wait_until_acked(timeout)

    # --- recepção ----------------------------------------------------------

    def _receive_loop(self):
        while not self._stop_receiving.is_set():
            try:
                raw, addr = self.sock.recvfrom(65535)
            except (TimeoutError, ConnectionError):
                # ConnectionError: no Windows, um ICMP "porta inacessível" de
                # um envio anterior aparece no recvfrom; basta ignorar.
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
            log.debug("handshake received from %s", src)
            if (len(self._handshakes) >= len(self.member_ids)
                    and not self.handshake_complete.is_set()):
                log.info("Received all %d handshakes.", len(self.member_ids))
                self.handshake_complete.set()
        elif kind == DATA:
            for message in self.policy.on_receive(src, seq,
                                                  packet.get("body")):
                self.deliver(*message)
        elif kind == STOP:
            self._announced[src] = seq
        self._check_complete()

    def _check_complete(self):
        if self.delivery_complete.is_set():
            return
        if len(self._announced) < len(self.member_ids):
            return
        if all(self.policy.delivered_count(src) >= count
               for src, count in self._announced.items()):
            log.info("All messages delivered.")
            self.delivery_complete.set()
