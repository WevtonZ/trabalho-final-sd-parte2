.PHONY: help venv test local \
        aws-check aws-deploy aws-setup aws-start aws-status aws-run \
        aws-collect aws-summary aws-all aws-interactive aws-client \
        aws-logs aws-stop

PYTHON ?= $(shell if [ -x .venv/bin/python ]; then echo .venv/bin/python; else echo python3; fi)
PEERS  ?= 3
OPS    ?= 20
ROUNDS ?= 1
ARGS   ?=
FILE   ?=

help:
	@echo "Uso: make <alvo>"
	@echo ""
	@echo "Local:"
	@echo "  make venv              Cria .venv e instala requirements.txt"
	@echo "  make test              Roda os testes unitarios (unittest)"
	@echo "  make local             Roda ./run_local.sh (PEERS=$(PEERS) OPS=$(OPS) ROUNDS=$(ROUNDS))"
	@echo ""
	@echo "AWS (configurado via .env — copie de .env.example):"
	@echo "  make aws-check         Testa SSH em todas as EC2 e mede RTT entre regioes"
	@echo "  make aws-deploy        Sincroniza o codigo para todas as EC2 (rsync)"
	@echo "  make aws-setup         Deploy + instala python3-venv/.venv/requirements em todas as EC2"
	@echo "  make aws-start         Sobe Group Manager e replicas (us-east-1 -> us-west-2)"
	@echo "  make aws-status        Lista as agencias registradas no Group Manager"
	@echo "  make aws-run           Executa as rodadas de AWS_ROUNDS no coordenador"
	@echo "  make aws-collect       Baixa logs/JSONs em results/<timestamp>/ e gera tabela Markdown"
	@echo "  make aws-summary       Gera tabela Markdown do ultimo coordinator.out (ou FILE=...)"
	@echo "  make aws-all           Fluxo completo: deploy -> start -> run -> collect -> stop"
	@echo "  make aws-interactive   Abre coordinator.py interativo via SSH"
	@echo "  make aws-client ARGS=\"branches\"   Executa bankClient.py no servidor"
	@echo "  make aws-logs          Mostra ultimas linhas dos logs remotos"
	@echo "  make aws-stop          Encerra processos remotos em todas as EC2"

venv:
	python3 -m venv .venv
	.venv/bin/pip install -r requirements.txt

test:
	$(PYTHON) -m unittest -v

local:
	./run_local.sh $(PEERS) $(OPS) $(ROUNDS)

aws-check:
	./aws/lab.sh check

aws-deploy:
	./aws/lab.sh deploy

aws-setup:
	./aws/lab.sh setup

aws-start:
	./aws/lab.sh start

aws-status:
	./aws/lab.sh status

aws-run:
	./aws/lab.sh run

aws-collect:
	./aws/lab.sh collect

aws-summary:
	./aws/lab.sh summary $(FILE)

aws-all:
	./aws/lab.sh all

aws-interactive:
	./aws/lab.sh interactive

aws-client:
	./aws/lab.sh client $(ARGS)

aws-logs:
	./aws/lab.sh logs

aws-stop:
	./aws/lab.sh stop
