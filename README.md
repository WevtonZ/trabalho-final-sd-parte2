# Trabalho Final de Sistemas Distribuídos — Parte 2: banco replicado

Continuação da [Parte 1](docs/parte1.md), que é baseada no MPComm do professor.
Na Parte 1, os peers trocavam mensagens sem conteúdo (`(remetente, número)`) por
multicast UDP confiável com ordem FIFO. Nesta parte, as mensagens passam a ser
**operações bancárias** e os peers, **agências** de um banco. Cada agência
mantém uma réplica de todas as contas.

## Integrantes

- Gabriel Freitas — 202003564
- Wevton Santana — 202103785
- Gabriel Soares — 202301444

## Sumário

1. [Aplicação](#aplicação)
2. [Arquitetura](#arquitetura)
3. [Protocolo](#protocolo)
4. [Fluxo de uma rodada](#fluxo-de-uma-rodada)
5. [Melhorias no código-base](#melhorias-no-código-base)
6. [Execução](#execução)
7. [Configuração](#configuração)
8. [Resultados](#resultados)
9. [Limitações e próximas partes](#limitações-e-próximas-partes)

## Aplicação

### Cenário

Um banco tem agências em regiões diferentes. Cada agência guarda uma cópia
dos saldos de todas as contas, para atender clientes localmente, inclusive
consultas, sem depender de um servidor central. Quando um cliente faz uma
operação numa agência, ela envia a operação a todas as agências, inclusive a
si mesma, por multicast. **Nenhuma agência altera o saldo na hora do envio.**
Todas aplicam a operação quando o grupo a entrega, na ordem de entrega.

A réplica é uma máquina de estados determinística ([`bank.py`](bank.py)).
Partindo do mesmo estado e aplicando as mesmas operações na mesma ordem, duas
réplicas chegam aos mesmos saldos. Se terminam com saldos diferentes, é porque
aplicaram as operações em ordens diferentes.

### Operações

| Operação | Efeito | Exemplo no cliente |
|---|---|---|
| `DEPOSIT conta valor` | soma o valor ao saldo | `deposit 3 100` |
| `WITHDRAW conta valor` | saque; **rejeitado** se o saldo não basta | `withdraw 3 50.25` |
| `TRANSFER origem destino valor` | transferência; rejeitada se a origem não tem saldo | `transfer 1 4 300` |
| `INTEREST taxa` | juros sobre **todas** as contas | `interest 1.5` |
| `balance [conta]` | consulta **local**, sem multicast | `balance 3` |

Os valores são guardados em centavos (inteiros) e os juros em pontos-base
(1% = 100), com divisão inteira. Com ponto flutuante, réplicas poderiam
divergir por arredondamento, e não pela ordem. Toda rodada começa com 10
contas de R$ 1000,00 (configurável).

### Por que a ordem é crítica

As operações não comutam. O exemplo é o do livro-texto (Cap. 5, multicast com
ordem total). A conta 3 tem R$ 1000,00; a agência 0 recebe um depósito de
R$ 100,00 e, ao mesmo tempo, a agência 2 aplica juros de 1%:

| Ordem de aplicação | Saldo final |
|---|---:|
| depósito, depois juros: (1000 + 100) × 1,01 | **R$ 1111,00** |
| juros, depois depósito: 1000 × 1,01 + 100 | **R$ 1110,00** |

Saques e transferências também dependem da ordem. Com R$ 100,00 na conta, um
depósito de R$ 50,00 seguido de um saque de R$ 120,00 aceita o saque; na ordem
inversa, o saque é rejeitado. Uma réplica registra a operação como feita e a
outra como recusada.

A Parte 1 garante que toda réplica recebe cada operação **exatamente uma vez**
e que as operações de uma mesma agência são aplicadas **na ordem em que ela as
enviou (FIFO)**. Isso não basta: FIFO não define como intercalar operações de
agências diferentes. Com latência variável, cada réplica intercala de um jeito
e os saldos divergem. Esta parte do trabalho mede essa divergência. A
Parte 3 a elimina com ordem total.

## Arquitetura

### Processos

```mermaid
flowchart LR
    subgraph clientes
        C1[bankClient]
        C2[bankClient]
    end
    subgraph grupo[Grupo de réplicas: multicast UDP confiável + FIFO]
        R0[Réplica 0<br/>agência]
        R1[Réplica 1<br/>agência]
        R2[Réplica 2<br/>agência]
    end
    GM[Group Manager<br/>membros e ids]
    CO[Coordenador<br/>rodadas e auditoria]

    C1 -- "gRPC SubmitCommand / Query" --> R0
    C2 -- "gRPC" --> R2
    R0 <-. "UDP: DATA/ACK" .-> R1
    R1 <-. "UDP" .-> R2
    R0 <-. "UDP" .-> R2
    R0 & R1 & R2 -- "gRPC Register" --> GM
    CO -- "gRPC ListPeers" --> GM
    CO -- "gRPC Prepare / Start / Finish / Abort" --> R0 & R1 & R2
    R0 & R1 & R2 -- "gRPC SubmitReport" --> CO
```

| Processo | Arquivo | Papel |
|---|---|---|
| Réplica (agência) | [`replica.py`](replica.py) | mantém os saldos; recebe operações de clientes e do gerador de carga; aplica as entregas do grupo |
| Cliente | [`bankClient.py`](bankClient.py) | envia uma operação ou consulta a uma agência |
| Coordenador | [`coordinator.py`](coordinator.py) | inicia as rodadas, recebe o estado final de cada réplica e compara |
| Group Manager | [`GroupMngr.py`](GroupMngr.py) | cadastro das réplicas e atribuição dos ids das agências |

### Camadas dentro de uma réplica

```mermaid
flowchart TB
    A["Aplicação — bank.py<br/>Bank.apply(cmd): saldos, aceitação/rejeição"]
    G["Grupo — groupComm.py<br/>GroupChannel: handshake, fim da rodada<br/>DeliveryPolicy: FifoDelivery (fila de espera por remetente)"]
    T["Transporte — reliableUDP.py<br/>ReliableChannel: ACK, retransmissão com backoff,<br/>descarte de duplicatas, atraso emulado"]
    S[(socket UDP)]
    A -- "multicast(body)" --> G
    G -- "deliver(src, seq, body)" --> A
    G --> T --> S
```

Cada camada só conhece a de baixo. O transporte não interpreta o conteúdo
(`body`). O grupo não sabe que as mensagens são operações bancárias. A
aplicação não sabe como a ordem foi decidida. A ordem de entrega é decidida
num único ponto, a `DeliveryPolicy`. Na Parte 3, a ordem total entra como uma
nova política (`TotalOrderDelivery`), sem mudar o transporte nem o banco.

### Arquivos

| Arquivo | Conteúdo |
|---|---|
| `bank.py` | máquina de estados do banco: validação, aplicação, digest |
| `workload.py` | gerador de operações aleatórias com semente |
| `groupComm.py` | `GroupChannel`, `DeliveryPolicy`, `FifoDelivery` |
| `reliableUDP.py` | multicast UDP confiável (Parte 1b) + campo `body` + atraso emulado |
| `replica.py` | réplica: servidor gRPC `Peer`, rodada, ligação grupo ↔ banco |
| `coordinator.py` | servidor gRPC `Coordinator`, rodadas, análise de consistência |
| `bankClient.py` | cliente de linha de comando |
| `GroupMngr.py` | servidor gRPC `GroupManager` |
| `rpcClient.py` | canais gRPC, conversão de comandos, mensagens de erro |
| `constMP.py` | configuração por variáveis de ambiente |
| `protos/mpcomm.proto` | contrato gRPC; `mpcomm_pb2*.py` são gerados por `gen_proto.sh` |
| `run_local.sh` | rodadas automáticas locais com um comando |
| `aws/run_replica.sh` | sobe uma réplica numa instância EC2 |
| `aws/lab.sh` | automação do laboratório AWS: SSH, deploy, rodadas e coleta dos resultados |
| `aws/parse_results.py` | gera as tabelas em Markdown a partir da saída do coordenador |
| `Makefile` | atalhos para os fluxos local (`make test`, `make local`) e AWS (`make aws-*`) |
| `.env.example` | modelo de configuração do laboratório AWS (copiar para `.env`) |
| `test_mpcomm.py` | testes automáticos (`python3 -m unittest -v`) |

## Protocolo

### Multicast entre réplicas (UDP)

O formato é o da Parte 1b, com o campo `body` no `DATA`:

```json
{"t": "DATA", "exp": 4, "src": 1, "seq": 7, "dst": 2,
 "body": {"op": "TRANSFER", "account": 1, "target": 4, "amount": 30000}}
{"t": "ACK",  "exp": 4, "src": 2, "seq": 7, "dst": 2, "ack_t": "DATA"}
```

O par `(src, seq)` identifica a operação: agência de origem e número de
sequência dentro da rodada. `READY` (handshake) e `STOP` (fim dos envios, com a
quantidade de operações enviadas) não mudam. A confiabilidade (ACK,
retransmissão com backoff exponencial, descarte de duplicatas) e a fila FIFO
estão descritas na [documentação da Parte 1](docs/parte1.md#tratamento-de-perda-de-mensagens-parte-1b).

### Serviços gRPC

| Serviço | Métodos | Clientes |
|---|---|---|
| `GroupManager` | `Register` (devolve o id), `ListPeers`, `Unregister`, `Stop` | réplicas, coordenador, cliente |
| `Peer` | `PrepareExperiment`, `StartExperiment`, `FinishExperiment`, `AbortExperiment`, `Stop` | coordenador |
| `Peer` | `SubmitCommand`, `Query` | cliente |
| `Coordinator` | `SubmitReport` (saldos, digest, operações na ordem aplicada, contadores UDP) | réplicas |

`SubmitCommand` só responde depois que a **própria agência** aplica a
operação. A resposta informa se ela foi aceita e o saldo resultante naquela
réplica. Outra agência pode ter aplicado a mesma operação em outro momento,
com outro resultado.

## Fluxo de uma rodada

Uma rodada começa sempre do mesmo estado inicial. Há dois modos:

- **automático** (`N` no prompt do coordenador): cada agência gera `N`
  operações aleatórias, geradas a partir da semente da rodada e do id da
  agência (`WORKLOAD_SEED` fixa a semente entre execuções);
- **interativo** (`i`): as agências aceitam operações do `bankClient` até o
  operador fechar a rodada no coordenador.

```mermaid
sequenceDiagram
    participant CO as Coordenador
    participant GM as Group Manager
    participant R as Réplicas (todas)
    participant CL as bankClient
    CO->>GM: ListPeers
    CO->>R: PrepareExperiment(rodada, n_ops, seed, interactive) [em paralelo]
    Note over R: estado inicial, socket UDP, GroupChannel
    CO->>R: StartExperiment [em paralelo]
    R-->>R: READY (multicast) até todos prontos
    alt automático
        R-->>R: DATA(operação) x n_ops (multicast)
    else interativo
        CL->>R: SubmitCommand(op)
        R-->>R: DATA(op) (multicast)
        R->>CL: resultado após aplicar localmente
        CO->>R: FinishExperiment (operador pressiona Enter)
    end
    R-->>R: STOP(qtd enviada) (multicast)
    Note over R: aplica cada DATA na ordem FIFO de entrega
    R->>CO: SubmitReport(saldos, digest, ordem aplicada)
    Note over CO: compara estados e ordens
```

O coordenador confere três coisas no relatório:

1. **Entrega** (garantias da Parte 1): cada réplica aplicou cada operação
   exatamente uma vez, sem violar FIFO.
2. **Estado:** as réplicas têm o mesmo digest (sha256 dos saldos)? Se não,
   quais contas diferem e com quais saldos.
3. **Ordem:** comparando com a réplica de menor id: em que posição as
   sequências começam a diferir, quantos pares de operações foram aplicados em
   ordem invertida e quantas operações foram aceitas numa réplica e rejeitadas
   na outra.

## Melhorias no código-base

| # | Antes (Parte 1) | Depois (Parte 2) |
|---|---|---|
| M1 | `MessageHandler` misturava recepção, handshake, FIFO, fim da rodada e log; trocar a ordenação exigiria reescrevê-lo | Camadas separadas: `GroupChannel` (grupo) e `DeliveryPolicy` (ordem). A FIFO virou `FifoDelivery`, substituível pela ordem total na Parte 3 |
| M2 | O pacote `DATA` só tinha o número de sequência | Campo `body` (objeto JSON) validado em `decode`; o transporte não interpreta o conteúdo |
| M3 | O id do peer era a posição na lista que o coordenador montava; mudava se a lista mudasse | O Group Manager atribui um id estável no `Register`; o mesmo endereço recebe o mesmo id ao voltar |
| M4 | `Prepare`/`Start` eram chamados um peer por vez; entre regiões, o último começava alguns RTTs depois | Chamadas do coordenador em paralelo, com os erros agregados |
| M5 | Um `print` por mensagem | `logging` com `LOG_LEVEL`: INFO mostra cada operação aplicada; DEBUG mostra handshakes e mensagens retidas |
| M6 | Divergência de ordem só aparecia na AWS ou com perda simulada | Atraso emulado por datagrama (`UDP_DELAY_MS` + `UDP_JITTER_MS`), com prazo do ACK ajustado automaticamente |
| M7 | Métrica posicional: uma mensagem adiantada deslocava todas as posições seguintes | Digest do estado, contas divergentes, primeira posição diferente, pares invertidos (Kendall tau, O(n log n)), divergência de aceitação |
| M8 | `PrepareExperiment` com `n_messages = 0` significava "encerrar" | RPC `Stop` explícita; nomes dos processos de acordo com o papel (`replica.py`, `coordinator.py`) |

Também foram mantidos os mecanismos de falha da Parte 1: deadlines em toda
chamada gRPC, abort da rodada por timeout, descarte de rodadas antigas pelo
`experiment_id` e linger de 2 s respondendo ACKs ao fim da rodada.

## Execução

### Requisitos

- Python 3.10 ou superior;
- dependências em `requirements.txt` (`grpcio`, `protobuf` e, para regenerar
  os stubs, `grpcio-tools`).

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Depois de alterar `protos/mpcomm.proto`, rode `sh gen_proto.sh` com o ambiente
virtual ativado.

O [`Makefile`](Makefile) automatiza tanto a execução local quanto o laboratório
na AWS (veja todos os alvos em [Makefile](#makefile) ou rode `make help`):

```bash
make venv                          # cria .venv e instala as dependências
make test                          # roda os testes automáticos
make local PEERS=5 OPS=50 ROUNDS=3 # o mesmo que ./run_local.sh 5 50 3
```

### Rodadas automáticas com um comando

```bash
./run_local.sh                                    # 3 réplicas, 20 operações, 1 rodada
./run_local.sh 5 50 3                             # 5 réplicas, 50 operações, 3 rodadas
UDP_DELAY_MS=40 UDP_JITTER_MS=60 ./run_local.sh 3 30   # latência variável
UDP_LOSS_RATE=0.2 ./run_local.sh 3 30             # 20% de perda simulada
WORKLOAD_SEED=7 ./run_local.sh 3 30 3             # mesma carga nas 3 rodadas
```

A saída de cada processo e os arquivos `replica<ID>_round<R>.json` (operações
na ordem aplicada e saldos finais) ficam num diretório temporário, informado no
fim.

### Rodada interativa (demonstração)

Em terminais separados, com o ambiente virtual ativado:

```bash
python3 GroupMngr.py
UDP_DELAY_MS=40 UDP_JITTER_MS=60 PEER_UDP_PORT=6789 PEER_RPC_PORT=5700 python3 replica.py
UDP_DELAY_MS=40 UDP_JITTER_MS=60 PEER_UDP_PORT=6790 PEER_RPC_PORT=5701 python3 replica.py
UDP_DELAY_MS=40 UDP_JITTER_MS=60 PEER_UDP_PORT=6791 PEER_RPC_PORT=5702 python3 replica.py
python3 coordinator.py        # digite i
```

Com a rodada aberta, num outro terminal:

```bash
python3 bankClient.py branches
python3 bankClient.py --branch 0 deposit 3 100 & python3 bankClient.py --branch 2 interest 1 & wait
python3 bankClient.py --branch 1 withdraw 3 50,25
for b in 0 1 2; do python3 bankClient.py --branch $b balance 3; done
```

Pressione Enter no coordenador para fechar a rodada e ver a comparação. Depois
do fechamento, `balance` continua mostrando o estado final de cada réplica.

Saída de uma execução (os dois primeiros comandos enviados juntos):

```
Operation (2,0) accepted at branch 2: total 10201.00
Operation (0,0) accepted at branch 0: balance 1110.00
...
Branch 0, round 1 (current state, 4 operations applied, digest e7361c816cd3197a)
  account  3:      1059.75
Branch 1, round 1 (current state, 4 operations applied, digest e7361c816cd3197a)
  account  3:      1059.75
Branch 2, round 1 (current state, 4 operations applied, digest 9b55f04636092d9f)
  account  3:      1060.75
```

As agências 0 e 1 aplicaram os juros antes do depósito; a agência 2, depois.
No coordenador:

```
Replica states: DIVERGENT (2 distinct states among 3 replicas)
  digest e7361c816cd3197a: branches [0, 1]
  digest 9b55f04636092d9f: branches [2]
Divergent accounts: 1 of 10
  acc      branch 0      branch 1      branch 2
    3       1059.75       1059.75       1060.75
Application order compared with branch 0:
  branch 1: same order
  branch 2: first difference at position 0; 1 of 6 pairs inverted (16.7%); ...
    position 0: branch 0 applied (2, 0) INTEREST 1%; branch 2 applied (0, 0) DEPOSIT acc 3 100.00
```

### AWS (duas regiões)

A topologia é a mesma da Parte 1: réplicas em `us-east-1` e `us-west-2`, um
processo por instância, e Group Manager + coordenador numa instância separada.
Os Security Groups liberam TCP 5678–5680, UDP 6789 (ou a porta configurada nas
réplicas) e SSH (TCP 22) a partir da máquina de controle.

#### Fluxo automatizado (`.env` + `Makefile`)

Todo o ciclo na AWS (deploy, setup de `.venv`, inicialização, rodadas e coleta
de resultados) é automatizado por [`aws/lab.sh`](aws/lab.sh) via
[`Makefile`](Makefile), lendo IPs, chaves e parâmetros do arquivo `.env`:

```bash
# 1. Crie e preencha o .env com os IPs das EC2 e caminhos das chaves .pem
cp .env.example .env
chmod 400 ~/.ssh/sua-chave-us-east-1.pem ~/.ssh/sua-chave-us-west-2.pem

# 2. Verifique o SSH em todas as instâncias e meça o RTT entre regiões
make aws-check

# 3. Primeira vez: envia o código (rsync), cria .venv e instala requirements.txt
make aws-setup

# 4. Fluxo completo: deploy -> start -> run -> collect -> stop
make aws-all
```

Também é possível rodar as etapas separadamente (`make aws-start`,
`make aws-status`, `make aws-run`, `make aws-collect`, `make aws-stop`) ou
abrir uma rodada interativa na AWS (`make aws-interactive` num terminal e
`make aws-client ARGS="--branch 0 deposit 3 100"` em outro). Ao final de
`aws-collect`, os logs, JSONs das réplicas, `metadata.txt` e a tabela resumo
`summary.md` (gerada por [`aws/parse_results.py`](aws/parse_results.py)) são
salvos em `results/<timestamp>/`.

#### Execução manual

Se preferir operar diretamente nas instâncias via SSH, sem `.env`:

```bash
# instância do servidor
python3 GroupMngr.py
python3 coordinator.py
# cada instância de réplica
./aws/run_replica.sh <ip-publico-do-servidor>
# cliente (de qualquer máquina com acesso)
GROUPMNGR_ADDR=<ip-publico-do-servidor> python3 bankClient.py --branch 0 deposit 3 100
```

Entre regiões, use `UDP_RETRANSMIT_TIMEOUT=0.3` nas réplicas. Na AWS não é
preciso atraso emulado: a latência é a da rede.

### Makefile

O [`Makefile`](Makefile) centraliza os atalhos locais e os comandos do
laboratório AWS (`make help` exibe a lista resumida):

| Alvo | Categoria | O que faz |
|---|---|---|
| `make help` | Local | lista os alvos disponíveis e os valores padrão |
| `make venv` | Local | cria `.venv` e instala `requirements.txt` |
| `make test` | Local | executa a suíte de testes (`$(PYTHON) -m unittest -v`) |
| `make local` | Local | executa `./run_local.sh $(PEERS) $(OPS) $(ROUNDS)` |
| `make aws-check` | AWS | testa SSH e estado do `.venv` em todas as EC2 e mede RTT (TCP porta 22, 5 amostras) a partir do servidor |
| `make aws-deploy` | AWS | sincroniza o código para todas as EC2 com `rsync --delete` (exclui `.git`, `.venv`, `.env`, `results`, `*.pem`, logs e JSONs) |
| `make aws-setup` | AWS | executa `aws-deploy` e cria `.venv` + instala `requirements.txt` em paralelo em todas as EC2 (instala `python3-venv` via `apt-get` se necessário) |
| `make aws-start` | AWS | encerra processos antigos, limpa logs/JSONs remotos, sobe o Group Manager e inicia as réplicas (`us-east-1` antes de `us-west-2`, para que `us-east-1` fique com os menores IDs), aguardando todas se registrarem |
| `make aws-status` | AWS | lista as agências registradas no Group Manager (`bankClient.py branches`) |
| `make aws-run` | AWS | executa `coordinator.py` no servidor com a sequência de rodadas em `AWS_ROUNDS`, exibindo a saída ao vivo e salvando `coordinator.out` |
| `make aws-collect` | AWS | baixa `coordinator.out`, `groupmngr.out`, `branches.txt`, `replica.out` e `replica*_round*.json` para `results/<timestamp>/`, grava `metadata.txt` (sem chaves) e gera `summary.md` |
| `make aws-summary` | AWS | gera a tabela Markdown do último `coordinator.out` coletado (ou do caminho informado em `FILE=...`) |
| `make aws-all` | AWS | fluxo completo: `deploy` → `start` → `run` → `collect` → `stop` |
| `make aws-interactive` | AWS | abre `coordinator.py` em modo interativo no servidor via SSH (com TTY) |
| `make aws-client` | AWS | executa `bankClient.py` no servidor com os argumentos passados em `ARGS="..."` |
| `make aws-logs` | AWS | mostra as últimas 25 linhas de `groupmngr.out` e de `replica.out` de cada instância |
| `make aws-stop` | AWS | encerra `GroupMngr.py`, `coordinator.py` e `replica.py` em todas as EC2 |

Variáveis aceitas diretamente na chamada do `make`:

| Variável | Padrão | Usada por | Finalidade |
|---|---|---|---|
| `PYTHON` | `.venv/bin/python` (ou `python3`) | `test` | interpretador Python usado nos testes |
| `PEERS` | `3` | `local` | número de réplicas locais |
| `OPS` | `20` | `local` | operações por agência em cada rodada local |
| `ROUNDS` | `1` | `local` | número de rodadas locais |
| `ARGS` | *(vazio)* | `aws-client` | argumentos repassados a `bankClient.py` |
| `FILE` | *(vazio)* | `aws-summary` | caminho de um `coordinator.out` específico |

Exemplos:

```bash
make local PEERS=5 OPS=50 ROUNDS=3
make aws-client ARGS="branches"
make aws-client ARGS="--branch 0 deposit 3 100"
make aws-summary FILE=results/20261205-145000/coordinator.out
AWS_ROUNDS="30 30 30" WORKLOAD_SEED=42 make aws-run
```

## Configuração

### Variáveis de execução (`constMP.py`)

Todos os valores de [`constMP.py`](constMP.py) podem ser sobrescritos por
variáveis de ambiente. As da Parte 1 (endereços, portas, timeouts, perda
simulada) estão na [documentação da Parte 1](docs/parte1.md#configuração). Novas
nesta parte:

| Variável | Padrão | Lida por | Finalidade |
|---|---:|---|---|
| `UDP_DELAY_MS` | `0` | réplica | atraso fixo de cada datagrama enviado |
| `UDP_JITTER_MS` | `0` | réplica | atraso adicional aleatório (0 a este valor) por datagrama |
| `BANK_ACCOUNTS` | `10` | réplica, cliente | número de contas |
| `BANK_INITIAL_CENTS` | `100000` | réplica | saldo inicial de cada conta (R$ 1000,00) |
| `WORKLOAD_SEED` | aleatória | coordenador | semente da carga das rodadas automáticas |
| `LOG_LEVEL` | `INFO` | todos | `DEBUG`, `INFO` ou `WARNING` |
| `PEER_SEND_MIN_MS` / `PEER_SEND_MAX_MS` | `10` / `100` | réplica | pausa entre operações geradas |

`BANK_ACCOUNTS` e `BANK_INITIAL_CENTS` precisam ser iguais em todas as réplicas.

### Arquivo `.env` (laboratório AWS)

Os alvos `make aws-*` carregam a configuração de `.env` na raiz do repositório,
criado a partir do modelo [`.env.example`](.env.example):

```bash
cp .env.example .env
```

O arquivo `.env` (assim como `*.pem` e `results/`) está listado no
[`.gitignore`](.gitignore) para não ser commitado e também é ignorado pelo
`rsync` do `make aws-deploy`.

#### Variáveis de infraestrutura e automação

| Variável | Padrão | Obrigatória | Finalidade |
|---|---|---|---|
| `AWS_SSH_USER` | `ubuntu` | não | usuário SSH das EC2 (`ubuntu` no Ubuntu, `ec2-user` no Amazon Linux) |
| `AWS_REMOTE_DIR` | `trabalho-final-sd-parte2` | não | diretório remoto do projeto nas EC2 (relativo ao `$HOME` remoto ou caminho absoluto) |
| `AWS_US_EAST_1_SSH_KEY` | — | se houver host em `us-east-1` | caminho local da chave `.pem` de `us-east-1` (aceita `~`; use `chmod 400`) |
| `AWS_US_WEST_2_SSH_KEY` | — | se houver host em `us-west-2` | caminho local da chave `.pem` de `us-west-2` (pode ser a mesma chave) |
| `AWS_SERVER_REGION` | `us-east-1` | não | região da EC2 do servidor (`us-east-1` ou `us-west-2`); escolhe a chave padrão do servidor |
| `AWS_SERVER_IP` | — | **sim** | IP público da EC2 que roda Group Manager e coordenador |
| `AWS_SERVER_SSH_KEY` | chave da `AWS_SERVER_REGION` | não | chave `.pem` dedicada para a EC2 do servidor, caso difira da chave da região |
| `AWS_US_EAST_1_REPLICA_IPS` | — | ao menos 1 réplica (east ou west) | IPs públicos das réplicas em `us-east-1`, separados por espaço (registradas primeiro) |
| `AWS_US_WEST_2_REPLICA_IPS` | — | ao menos 1 réplica (east ou west) | IPs públicos das réplicas em `us-west-2`, separados por espaço (registradas em seguida) |
| `AWS_ROUNDS` | `"5 10 30 50"` | não | quantidade de operações por agência em cada rodada de `make aws-run` / `make aws-all` |
| `RESULTS_DIR` | `results` | não | diretório local onde `make aws-collect` salva logs, JSONs, `metadata.txt` e `summary.md` |

#### Parâmetros de execução repassados pelo `.env`

O `.env` também aceita os parâmetros de rede, timeout e banco de `constMP.py` —
`WORKLOAD_SEED` (padrão `7` no `.env.example`), `UDP_RETRANSMIT_TIMEOUT` (`0.3`),
`UDP_LOSS_RATE` (`0.0`), `PEER_SEND_MIN_MS` (`10`), `PEER_SEND_MAX_MS` (`100`),
`RPC_CALL_TIMEOUT` (`15`), `RPC_LOG_WAIT_TIMEOUT` (`120`), `BANK_ACCOUNTS`
(`10`), `BANK_INITIAL_CENTS` (`100000`) e `LOG_LEVEL` (`INFO`) — que o
`aws/lab.sh` exporta automaticamente ao subir o servidor e as réplicas nas EC2.

#### Sobrescritas pontuais na linha de comando

Sem precisar editar o `.env`, é possível sobrescrever `AWS_ROUNDS`,
`WORKLOAD_SEED`, `UDP_RETRANSMIT_TIMEOUT`, `UDP_LOSS_RATE` e `LOG_LEVEL`
diretamente na chamada do `make`, além de escolher outro arquivo de ambiente
(`ENV_FILE`) ou o nome da pasta de resultados (`RUN_ID`):

```bash
AWS_ROUNDS="100 200" WORKLOAD_SEED=7 make aws-run
ENV_FILE=.env.alt make aws-check
RUN_ID=teste-perda-10pct make aws-collect
```

## Resultados

### Testes automáticos

```bash
python3 -m unittest -v
```

São 32 testes, cerca de 6 s, com sockets UDP reais no loopback e sem gRPC:

| Grupo | Verifica |
|---|---|
| `DecodeTest` | datagramas inválidos descartados, inclusive `body` que não é objeto ou fora do `DATA` |
| `ReliableChannelTest` | entrega exatamente uma vez com 30% de perda; sem retransmissão, há perda |
| `DelayTest` | o atraso emulado atrasa e reordena os datagramas sem causar retransmissões |
| `FifoDeliveryTest` | fila de espera FIFO, independência entre remetentes, fim da rodada só com todas as lacunas preenchidas |
| `GroupChannelTest` | 3 membros com atraso e 10% de perda: todos entregam as 60 mensagens uma vez, em FIFO, com o `body` intacto |
| `BankTest` | depósito e juros não comutam (1111 × 1110); aceitação de saque depende da ordem; transferência conserva o total; comandos inválidos rejeitados sem mudar o estado |
| `WorkloadTest` | mesma semente gera a mesma carga; operações geradas são válidas |
| `OrderMetricsTest` | contagem de pares invertidos confere com força bruta; posição da 1ª diferença; contas divergentes |
| `BankClientTest` | conversão de valores (`50,25`) e taxas; `inf`, `nan`, endereço sem porta e contas ou valores fora do limite rejeitados com mensagem antes do envio |

### Execução local

Linux, Python 3.14, 3 réplicas, 30 operações por agência (90 por réplica),
`WORKLOAD_SEED=7`:

| Cenário | Rodada | Faltando / duplicadas / violações FIFO | Estados distintos | Contas divergentes | Pares invertidos (vs. agência 0) | Aceita × rejeitada diferente |
|---|---:|---|---:|---:|---|---|
| sem atraso nem perda | 1 | 0 / 0 / 0 | 1 | 0 | – | – |
| sem atraso nem perda | 2 | 0 / 0 / 0 | 2 | 2 | 0 e 2 de 4005 | 0 |
| sem atraso nem perda | 3 | 0 / 0 / 0 | 1 | 0 | – | – |
| atraso 40 ms + até 60 ms | 1 | 0 / 0 / 0 | 3 | 6 | 44 e 39 de 4005 | 1 e 1 |
| atraso 40 ms + até 60 ms | 2 | 0 / 0 / 0 | 3 | 7 | 38 e 36 de 4005 | 0 e 0 |
| atraso 40 ms + até 60 ms | 3 | 0 / 0 / 0 | 3 | 10 | 45 e 46 de 4005 | 0 e 0 |
| 20% de perda simulada | 1 | 0 / 0 / 0 | 3 | 10 | 578 e 553 de 4005 | 4 e 3 |

- As garantias da Parte 1 se mantêm em todos os cenários: nenhuma operação
  faltou ou foi aplicada duas vezes, e nenhuma violou FIFO.
- Mesmo no loopback, sem atraso, uma em três rodadas divergiu: duas operações
  de agências diferentes, enviadas quase ao mesmo tempo, chegaram em ordens
  diferentes a uma réplica.
- Com latência variável, todas as rodadas divergem. Cerca de 1% dos pares
  invertidos basta para alterar de 6 a 10 das 10 contas, porque um único
  `INTEREST` fora de ordem muda o saldo de todas.
- Com perda, a retransmissão atrasa a mensagem perdida em dezenas a centenas
  de milissegundos e as inversões aumentam (cerca de 14% dos pares).
- Com a carga fixada pela semente, o que muda entre rodadas é só a ordem de
  entrega. A carga é a mesma, mas os digests mudam a cada rodada.

Falha durante a rodada (réplica congelada com `kill -STOP`, `RPC_CALL_TIMEOUT=3`,
`RPC_LOG_WAIT_TIMEOUT=6`): o coordenador aborta a rodada por timeout. A chamada
de abort para a réplica congelada expira com `DEADLINE_EXCEEDED`. Depois do
`kill -CONT`, a rodada seguinte termina com as três réplicas consistentes, e o
comando `0` encerra todos os processos.

### AWS

Configuração executada nas duas regiões (Ubuntu, Python 3.14.4, automatizada via `Makefile` / `aws/lab.sh`):

- **6 réplicas (agências):** 3 em N. Virginia (`us-east-1`, agências `0`, `1` e `2`) e 3 em Oregon (`us-west-2`, agências `3`, `4` e `5`), uma por instância EC2;
- **Group Manager e coordenador:** em uma instância EC2 separada em `us-east-1`;
- **Latência medida (RTT TCP, porta 22):** mediana de **0,32 ms** intra-região (`us-east-1`) contra **57,85 ms** entre regiões (`us-east-1` ↔ `us-west-2`), cerca de 180× maior;
- **Parâmetros:** `WORKLOAD_SEED=7`, `UDP_RETRANSMIT_TIMEOUT=0.3`, `UDP_LOSS_RATE=0.0`, `PEER_SEND_MIN_MS=10`, `PEER_SEND_MAX_MS=100`, 10 contas iniciais de R$ 1000,00.

| Rodada | Operações por agência | Faltando / duplicadas / violações FIFO | Estados distintos | Contas divergentes | Pares invertidos (vs. agência 0) | Aceita × rejeitada diferente | Tempo |
|---:|---:|---|---:|---:|---|---|---:|
| 1 | 5 | 0 / 0 / 0 | 3 de 6 | 8 de 10 | 0–46 de 435 (0,0%–10,6%) | 0 | 0,7 s |
| 2 | 10 | 0 / 0 / 0 | 3 de 6 | 9 de 10 | 1–87 de 1.770 (0,1%–4,9%) | 0 | 1,0 s |
| 3 | 30 | 0 / 0 / 0 | 4 de 6 | 10 de 10 | 8–271 de 16.110 (0,0%–1,7%) | 0–2 | 2,1 s |
| 4 | 50 | 0 / 0 / 0 | 4 de 6 | 10 de 10 | 12–450 de 44.850 (0,0%–1,0%) | 0–10 | 3,5 s |
| 5 | 100 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 20–992 de 179.700 (0,0%–0,6%) | 0–9 | 6,0 s |
| 6 | 200 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 40–1.827 de 719.400 (0,0%–0,3%) | 2–33 | 11,9 s |
| 7 | 500 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 106–4.630 de 4.498.500 (0,0%–0,1%) | 8–58 | 29,1 s |
| 8 | 1000 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 224–9.492 de 17.997.000 (0,0%–0,1%) | 28–79 | 57,3 s |

- **Confiabilidade e FIFO intactas:** em todas as 8 rodadas (chegando a 6.000 operações aplicadas por réplica e 36.000 pacotes `DATA` enviados na rodada 8), não houve nenhuma operação perdida, duplicada ou fora de ordem FIFO (`retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=0`). O `UDP_RETRANSMIT_TIMEOUT=0.3` absorveu o RTT inter-regional sem reenvios desnecessários.
- **Divergência imediata e total:** já com apenas 5 operações por agência, 8 das 10 contas divergem; a partir de 30 operações por agência, todas as 10 contas terminam com saldos distintos; a partir de 100 operações por agência, cada uma das 6 réplicas termina com um digest diferente (`6 de 6`).
- **Efeito da escalabilidade geográfica (intra-região × entre regiões):** comparando com a agência 0 (`us-east-1`), as agências da mesma região (`1` e `2`) mantêm exatamente o mesmo estado até 50 operações por agência (0 a 12 pares invertidos) e chegam a 224–235 inversões na rodada de 1000 operações. Já as agências em `us-west-2` (`3`, `4` e `5`) divergem logo nas posições 0 a 2 em todas as rodadas, acumulando cerca de **40× mais inversões** (8.993 a 9.492 na rodada 8) e até **79 operações aceitas em uma réplica e rejeitadas na outra**.
- **Escalabilidade do tempo:** o tempo de rodada cresce de forma linear com a carga (de 0,7 s para 5 operações até 57,3 s para 1000 operações por agência), dominado pelo intervalo aleatório entre envios (`10–100 ms`, média ~55 ms/operação).

## Limitações e próximas partes

- **FIFO não garante consistência.** É o resultado esperado desta parte: as
  réplicas divergem sempre que operações concorrentes de agências diferentes
  chegam em ordens diferentes. A **Parte 3** implementa multicast com ordem
  total (relógios de Lamport, Cap. 5) como uma nova `DeliveryPolicy`, e a
  mesma auditoria do coordenador deve mostrar todos os digests iguais.
- **Leituras locais:** `balance` lê a réplica da agência e pode mostrar um
  valor que outra agência não mostra. Com ordem total as réplicas convergem,
  mas uma leitura feita no meio da rodada ainda pode estar atrasada em relação
  a outra agência.
- **Grupo estático por rodada:** os membros são fixados no
  `PrepareExperiment`. Uma réplica que cai no meio da rodada faz a rodada ser
  abortada. Não há heartbeat, então uma réplica morta com `kill -9` continua
  cadastrada até ser reiniciada.
- **Estado por rodada:** cada rodada recomeça do saldo inicial, para que as
  rodadas sejam comparáveis. Não há persistência em disco.
- **Sem autenticação:** gRPC em modo `insecure` e UDP sem assinatura; qualquer
  processo que alcance as portas pode enviar operações.
