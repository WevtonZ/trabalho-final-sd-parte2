"""Helpers shared by the gRPC clients (replicas, coordinator, bankClient)."""

from contextlib import contextmanager

import grpc

import bank
import mpcomm_pb2
import mpcomm_pb2_grpc
from constMP import (
    GROUPMNGR_ADDR,
    GROUPMNGR_RPC_PORT,
    SERVER_ADDR,
    SERVER_RPC_PORT,
)


@contextmanager
def connect(host, port, stub_class):
    """Open a channel to host:port and yield a stub of ``stub_class``.

    Every call made through the stub should pass ``timeout=RPC_CALL_TIMEOUT``,
    which gRPC turns into a deadline (StatusCode.DEADLINE_EXCEEDED).
    """
    with grpc.insecure_channel(f"{host}:{port}") as channel:
        yield stub_class(channel)


def group_manager():
    return connect(GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT,
                   mpcomm_pb2_grpc.GroupManagerStub)


def coordinator():
    return connect(SERVER_ADDR, SERVER_RPC_PORT,
                   mpcomm_pb2_grpc.CoordinatorStub)


def peer(peer_info):
    return connect(peer_info["host"], peer_info["rpc_port"],
                   mpcomm_pb2_grpc.PeerStub)


def peer_to_dict(peer_info):
    """PeerInfo (protobuf) -> dict usado pelos módulos de comunicação."""
    return {"id": peer_info.id, "host": peer_info.host,
            "udp_port": peer_info.udp_port, "rpc_port": peer_info.rpc_port}


def list_peers(timeout):
    """Membros atuais do grupo, ordenados por id."""
    with group_manager() as stub:
        reply = stub.ListPeers(mpcomm_pb2.Empty(), timeout=timeout)
    return [peer_to_dict(p) for p in reply.peers]


def command_from_proto(message):
    """Command (protobuf) -> dict do banco, só com os campos da operação."""
    op = message.op.upper()
    command = {"op": op}
    for field in bank.FIELDS.get(op, ()):
        command[field] = getattr(message, field)
    return command


def command_to_proto(command):
    return mpcomm_pb2.Command(**command)


def describe_error(error):
    """Short text for an RpcError, e.g. 'UNAVAILABLE: failed to connect'."""
    if isinstance(error, grpc.RpcError) and hasattr(error, "code"):
        return f"{error.code().name}: {error.details()}"
    return str(error)
