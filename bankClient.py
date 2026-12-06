"""Cliente do banco replicado: envia operações e consultas a uma agência.

Exemplos (com uma rodada aberta no coordenador):

    python3 bankClient.py branches                 # agências do grupo
    python3 bankClient.py --branch 0 deposit 3 100 # R$ 100,00 na conta 3
    python3 bankClient.py --branch 1 withdraw 3 50.25
    python3 bankClient.py --branch 2 transfer 1 4 300
    python3 bankClient.py --branch 1 interest 1.5  # juros de 1,5% em todas
    python3 bankClient.py --branch 2 balance       # saldos nesta réplica
    python3 bankClient.py --branch 2 balance 3     # saldo da conta 3

A operação é enviada a todas as agências por multicast. A resposta chega
quando a própria agência a aplica: o saldo informado é o dessa réplica.
``balance`` é uma leitura local e não passa pelo multicast. Por isso duas
agências podem responder saldos diferentes para a mesma conta.
"""

import argparse
import sys
from decimal import Decimal, InvalidOperation

import grpc

import mpcomm_pb2
import rpcClient
from bank import InvalidCommand, money, validate
from constMP import BANK_ACCOUNTS, RPC_CALL_TIMEOUT


def _hundredths(text, what):
    """Número decimal positivo com até 2 casas -> inteiro em centésimos.

    Aceita vírgula ou ponto: '100', '100.5' e '100,50'. Rejeita valores não
    finitos ('inf', 'nan'), que o Decimal aceita mas não viram inteiro.
    """
    try:
        value = Decimal(text.replace(",", "."))
        if not value.is_finite():
            raise InvalidOperation
        value *= 100
    except InvalidOperation:
        raise argparse.ArgumentTypeError(f"invalid {what}: {text}") from None
    if value != value.to_integral_value() or value <= 0:
        raise argparse.ArgumentTypeError(
            f"{what} must be positive with at most 2 decimals: {text}")
    return int(value)


def cents(text):
    """'100', '100.5' ou '100,50' (reais) -> centavos (int)."""
    return _hundredths(text, "amount")


def basis_points(text):
    """'1.5' (%) -> 150 pontos-base."""
    return _hundredths(text, "rate")


def address(text):
    """'HOST:PORT' -> (host, porta)."""
    host, _, port = text.rpartition(":")
    if not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise argparse.ArgumentTypeError(
            f"expected HOST:PORT (e.g. 127.0.0.1:5700), got: {text}")
    return host, int(port)


def parse_args(argv):
    parser = argparse.ArgumentParser(
        description="Client of the replicated bank.",
        epilog="Amounts in reais (e.g. 10.50); interest in percent.")
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--branch", type=int, default=0,
                        help="branch (replica) id, resolved via the Group "
                             "Manager (default: 0)")
    target.add_argument("--address", metavar="HOST:PORT", type=address,
                        help="gRPC address of the replica")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("branches", help="list the branches in the group")
    p = sub.add_parser("deposit", help="deposit into an account")
    p.add_argument("account", type=int)
    p.add_argument("amount", type=cents)
    p = sub.add_parser("withdraw", help="withdraw from an account")
    p.add_argument("account", type=int)
    p.add_argument("amount", type=cents)
    p = sub.add_parser("transfer", help="transfer between accounts")
    p.add_argument("account", type=int, help="source account")
    p.add_argument("target", type=int, help="target account")
    p.add_argument("amount", type=cents)
    p = sub.add_parser("interest", help="apply interest to every account")
    p.add_argument("rate", type=basis_points, help="percent, e.g. 1.5")
    p = sub.add_parser("balance", help="read balances at this replica")
    p.add_argument("account", type=int, nargs="?")
    return parser.parse_args(argv)


def resolve(args):
    if args.address:
        host, port = args.address
        return {"id": None, "host": host, "rpc_port": port}
    for peer in rpcClient.list_peers(RPC_CALL_TIMEOUT):
        if peer["id"] == args.branch:
            return peer
    sys.exit(f"Branch {args.branch} is not in the group "
             "(see: bankClient.py branches)")


def build_command(args):
    """Comando do banco já validado; levanta ``InvalidCommand``.

    A réplica valida de novo ao receber, mas validar aqui dá uma mensagem
    clara antes de qualquer conexão e evita valores que nem cabem nos campos
    do protobuf (ex.: conta 99999999999).
    """
    if args.command == "interest":
        command = {"op": "INTEREST", "basis_points": args.rate}
    else:
        command = {"op": args.command.upper(), "account": args.account,
                   "amount": args.amount}
        if args.command == "transfer":
            command["target"] = args.target
    return validate(command, BANK_ACCOUNTS)


def main(argv=None):
    args = parse_args(argv)
    command = None
    if args.command not in ("branches", "balance"):
        try:
            command = build_command(args)
        except InvalidCommand as error:
            sys.exit(f"Invalid operation: {error}")
    try:
        if args.command == "branches":
            for peer in rpcClient.list_peers(RPC_CALL_TIMEOUT):
                print(f"branch {peer['id']}: {peer['host']} "
                      f"(gRPC {peer['rpc_port']}, UDP {peer['udp_port']})")
            return

        peer = resolve(args)
        with rpcClient.peer(peer) as stub:
            if args.command == "balance":
                reply = stub.Query(mpcomm_pb2.Empty(), timeout=RPC_CALL_TIMEOUT)
                n_accounts = len(reply.balances)
                if args.account is not None and not 0 <= args.account < n_accounts:
                    sys.exit(f"Account {args.account} does not exist "
                             f"(0..{n_accounts - 1})")
                state = "final" if reply.finished else "current"
                print(f"Branch {reply.peer_id}, round {reply.experiment_id} "
                      f"({state} state, {reply.applied} operations applied, "
                      f"digest {reply.digest})")
                accounts = (range(n_accounts) if args.account is None
                            else [args.account])
                for account in accounts:
                    print(f"  account {account:>2}: "
                          f"{money(reply.balances[account]):>12}")
                return

            reply = stub.SubmitCommand(
                rpcClient.command_to_proto(command),
                timeout=RPC_CALL_TIMEOUT)
            status = "accepted" if reply.accepted else "REJECTED"
            print(f"Operation ({reply.sender},{reply.number}) {status} at "
                  f"branch {reply.sender}: {reply.detail}")
    except grpc.RpcError as error:
        sys.exit(f"Error: {rpcClient.describe_error(error)}")


if __name__ == "__main__":
    main()
