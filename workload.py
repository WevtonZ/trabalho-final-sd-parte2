"""Gerador de operações bancárias para as rodadas automáticas.

Cada agência gera a sua sequência a partir de ``(seed, id da agência)``: com
a mesma semente, a carga de uma rodada pode ser repetida. O que muda de uma
execução para outra é só a ordem em que a rede entrega as operações.

Os valores são escolhidos para que saques e transferências às vezes não
tenham saldo, porque assim a aceitação depende da ordem.
"""

import random

from bank import DEPOSIT, INTEREST, TRANSFER, WITHDRAW

# Proporção de cada operação na carga.
MIX = (
    (DEPOSIT, 35),
    (WITHDRAW, 25),
    (TRANSFER, 30),
    (INTEREST, 10),
)


class Workload:
    def __init__(self, seed, branch_id, n_accounts):
        # Semente em texto: determinística entre execuções e plataformas.
        self._random = random.Random(f"{seed}-{branch_id}")
        self.n_accounts = n_accounts
        self._ops = [op for op, _ in MIX]
        self._weights = [weight for _, weight in MIX]

    def _amount(self, low_reais, high_reais):
        return self._random.randint(low_reais, high_reais) * 100

    def next_command(self):
        op = self._random.choices(self._ops, self._weights)[0]
        if op == TRANSFER and self.n_accounts < 2:
            op = DEPOSIT  # transferência exige duas contas
        account = self._random.randrange(self.n_accounts)
        if op == DEPOSIT:
            return {"op": op, "account": account,
                    "amount": self._amount(10, 500)}
        if op == WITHDRAW:
            return {"op": op, "account": account,
                    "amount": self._amount(50, 800)}
        if op == TRANSFER:
            target = self._random.randrange(self.n_accounts - 1)
            if target >= account:
                target += 1  # qualquer conta, menos a de origem
            return {"op": op, "account": account, "target": target,
                    "amount": self._amount(50, 800)}
        return {"op": op, "basis_points": self._random.randint(50, 200)}
