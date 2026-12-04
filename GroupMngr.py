"""gRPC service responsible for group membership.

Cada réplica recebe no ``Register`` um id estável. Ele é atribuído em ordem
de chegada e guardado pelo endereço (host, porta UDP, porta gRPC): uma
réplica que sai e volta com o mesmo endereço recupera o mesmo id. O id é o
número da agência no banco e identifica as operações dela, ``(id, seq)``.
"""

import itertools
import logging
import threading
from concurrent.futures import ThreadPoolExecutor

import grpc

import mpcomm_pb2
import mpcomm_pb2_grpc
from constMP import GROUPMNGR_BIND_ADDR, GROUPMNGR_RPC_PORT, configure_logging

log = logging.getLogger("groupmngr")


def peer_key(peer_info):
    return (peer_info.host, peer_info.udp_port, peer_info.rpc_port)


class GroupManagerServicer(mpcomm_pb2_grpc.GroupManagerServicer):
    def __init__(self, stop_event):
        # gRPC handles requests in parallel threads, so membership needs a lock.
        self._lock = threading.Lock()
        self._ids = {}         # endereço -> id (mantido depois do Unregister)
        self._members = set()  # endereços registrados agora
        self._next_id = itertools.count()
        self._stop_event = stop_event

    def Register(self, request, context):
        peer = peer_key(request)
        with self._lock:
            if peer not in self._ids:
                self._ids[peer] = next(self._next_id)
            self._members.add(peer)
            peer_id = self._ids[peer]
        log.info("Registered peer %d: %s", peer_id, peer)
        return mpcomm_pb2.RegisterReply(id=peer_id)

    def ListPeers(self, request, context):
        with self._lock:
            peers = sorted((self._ids[peer], peer) for peer in self._members)
        log.info("List of peers sent: %s", [peer_id for peer_id, _ in peers])
        return mpcomm_pb2.PeerList(peers=[
            mpcomm_pb2.PeerInfo(id=peer_id, host=host, udp_port=udp_port,
                                rpc_port=rpc_port)
            for peer_id, (host, udp_port, rpc_port) in peers
        ])

    def Unregister(self, request, context):
        peer = peer_key(request)
        with self._lock:
            removed = peer in self._members
            self._members.discard(peer)
        if removed:
            log.info("Unregistered peer %d: %s", self._ids[peer], peer)
            return mpcomm_pb2.Reply(message="unregistered")
        return mpcomm_pb2.Reply(message="peer was not registered")

    def Stop(self, request, context):
        log.info("Stopping Group Manager.")
        self._stop_event.set()
        return mpcomm_pb2.Reply(message="stopping")


def main():
    configure_logging()
    stop_event = threading.Event()
    server = grpc.server(ThreadPoolExecutor(max_workers=10))
    mpcomm_pb2_grpc.add_GroupManagerServicer_to_server(
        GroupManagerServicer(stop_event), server
    )
    server.add_insecure_port(f"{GROUPMNGR_BIND_ADDR}:{GROUPMNGR_RPC_PORT}")
    server.start()
    log.info("Group Manager gRPC listening on %s:%s",
             GROUPMNGR_BIND_ADDR, GROUPMNGR_RPC_PORT)

    try:
        while not stop_event.wait(0.5):
            pass
    except KeyboardInterrupt:
        log.info("Interrupted.")
    finally:
        # The grace period lets the reply to Stop (and other calls) finish.
        server.stop(grace=1).wait()


if __name__ == "__main__":
    main()
