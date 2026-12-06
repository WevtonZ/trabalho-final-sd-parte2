"""Banco replicado: a máquina de estados que cada réplica (agência) mantém.

Cada réplica guarda os saldos de todas as contas e aplica, na ordem em que o
grupo entrega, os comandos enviados por todas as agências. A classe ``Bank``
é determinística e não faz E/S: a mesma sequência de comandos leva sempre ao
mesmo estado. Logo, se duas réplicas terminam com estados diferentes, elas
aplicaram os comandos em ordens diferentes.

Valores em centavos (inteiros) e juros em pontos-base (1% = 100 bp) com
divisão inteira. Com ponto flutuante, réplicas poderiam divergir por
arredondamento, e não pela ordem.

Comandos (o ``body`` das mensagens multicast):

    {"op": "DEPOSIT",  "account": 3, "amount": 10000}
    {"op": "WITHDRAW", "account": 3, "amount": 5000}
    {"op": "TRANSFER", "account": 1, "target": 4, "amount": 2500}
    {"op": "INTEREST", "basis_points": 100}

Nenhum par de tipos comuta em geral: juros multiplicam o saldo, e saques e
transferências são rejeitados se o saldo não basta. Por isso a ordem de
aplicação define o estado final.
"""

import hashlib
import json
from dataclasses import dataclass

DEPOSIT = "DEPOSIT"
WITHDRAW = "WITHDRAW"
TRANSFER = "TRANSFER"
INTEREST = "INTEREST"
OPERATIONS = (DEPOSIT, WITHDRAW, TRANSFER, INTEREST)

MAX_AMOUNT = 10**12            # 10 bilhões de reais, em centavos
MAX_BASIS_POINTS = 10_000      # juros de até 100% por operação

FIELDS = {
    DEPOSIT: ("account", "amount"),
    WITHDRAW: ("account", "amount"),
    TRANSFER: ("account", "target", "amount"),
    INTEREST: ("basis_points",),
}


class InvalidCommand(ValueError):
    pass


def validate(command, n_accounts):
    """Devolve o comando normalizado (só os campos da operação) ou levanta
    ``InvalidCommand``."""
    if not isinstance(command, dict):
        raise InvalidCommand("command must be an object")
    op = command.get("op")
    if op not in FIELDS:
        raise InvalidCommand(f"unknown operation {op!r}")
    normalized = {"op": op}
    for field in FIELDS[op]:
        value = command.get(field)
        if not isinstance(value, int) or isinstance(value, bool):
            raise InvalidCommand(f"{op}: '{field}' must be an integer")
        normalized[field] = value
    for field in ("account", "target"):
        if field in normalized and not 0 <= normalized[field] < n_accounts:
            raise InvalidCommand(f"{op}: account {normalized[field]} does "
                                 f"not exist (0..{n_accounts - 1})")
    if "amount" in normalized and not 0 < normalized["amount"] <= MAX_AMOUNT:
        raise InvalidCommand(f"{op}: amount must be between 0.01 and "
                             f"{money(MAX_AMOUNT)}")
    if (op == TRANSFER and normalized["account"] == normalized["target"]):
        raise InvalidCommand("TRANSFER: source and target are the same")
    if (op == INTEREST
            and not 0 < normalized["basis_points"] <= MAX_BASIS_POINTS):
        raise InvalidCommand("INTEREST: rate must be between 0.01% and 100%")
    return normalized


def money(cents):
    """12345 -> '123.45'."""
    sign = "-" if cents < 0 else ""
    cents = abs(cents)
    return f"{sign}{cents // 100}.{cents % 100:02d}"


def describe(command):
    """Texto curto de um comando, para logs e relatórios."""
    op = command.get("op")
    if op in (DEPOSIT, WITHDRAW):
        return f"{op} acc {command['account']} {money(command['amount'])}"
    if op == TRANSFER:
        return (f"TRANSFER acc {command['account']} -> acc "
                f"{command['target']} {money(command['amount'])}")
    if op == INTEREST:
        return f"INTEREST {command['basis_points'] / 100:g}%"
    return f"INVALID {command!r}"


@dataclass(frozen=True)
class Result:
    accepted: bool
    detail: str


class Bank:
    def __init__(self, n_accounts, initial_balance):
        self.balances = [initial_balance] * n_accounts

    @property
    def n_accounts(self):
        return len(self.balances)

    def apply(self, command):
        """Aplica um comando já entregue pelo grupo.

        Um comando inválido é rejeitado, e não ignorado: todas as réplicas
        tomam a mesma decisão, então isso não causa divergência.
        """
        try:
            command = validate(command, self.n_accounts)
        except InvalidCommand as error:
            return Result(False, f"invalid: {error}")

        op = command["op"]
        b = self.balances
        if op == DEPOSIT:
            b[command["account"]] += command["amount"]
            return Result(True, f"balance {money(b[command['account']])}")
        if op == WITHDRAW:
            account, amount = command["account"], command["amount"]
            if b[account] < amount:
                return Result(False, f"insufficient funds "
                                     f"(balance {money(b[account])})")
            b[account] -= amount
            return Result(True, f"balance {money(b[account])}")
        if op == TRANSFER:
            source, target = command["account"], command["target"]
            amount = command["amount"]
            if b[source] < amount:
                return Result(False, f"insufficient funds "
                                     f"(balance {money(b[source])})")
            b[source] -= amount
            b[target] += amount
            return Result(True, f"balances {money(b[source])} / "
                                f"{money(b[target])}")
        # INTEREST
        rate = command["basis_points"]
        for account, balance in enumerate(b):
            b[account] = balance + balance * rate // 10_000
        return Result(True, f"total {money(self.total())}")

    def balance(self, account):
        return self.balances[account]

    def total(self):
        return sum(self.balances)

    def snapshot(self):
        return list(self.balances)

    def digest(self):
        """Resumo do estado: réplicas com o mesmo digest têm os mesmos
        saldos."""
        raw = json.dumps(self.balances, separators=(",", ":")).encode()
        return hashlib.sha256(raw).hexdigest()[:16]
