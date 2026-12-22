# Fila de tarefas com RabbitMQ, Prometheus e Grafana

## Por que RabbitMQ

O exercício é uma fila de trabalho: cada tarefa deve ser processada por um consumidor e sair da fila. O RabbitMQ foi feito para isso. Ele tem confirmação por mensagem (ack), reentrega automática se o consumidor cair e métricas para Prometheus já incluídas. O Kafka é mais indicado para grandes fluxos de eventos que precisam ser relidos. O Redis exigiria mais cuidado com persistência e reentrega.

## Arquitetura

```
produtor.py --> RabbitMQ (fila "tarefas") --> consumidor.py
                    |                              |
                    +------> Prometheus <----------+
                                 |
                              Grafana
```

| Arquivo | Função |
|---|---|
| `app/produtor.py` | Envia tarefas persistentes e espera a confirmação do RabbitMQ |
| `app/consumidor.py` | Processa uma tarefa por vez, confirma no final e expõe métricas |
| `app/relatorio.py` | Conta enviadas, processadas, pendentes e duplicadas |
| `docker-compose.yml` | Sobe todos os serviços |
| `prometheus/` | Coleta de métricas e regras de alerta |
| `grafana/` | Fonte de dados e dashboard, carregados automaticamente |
| `video/demonstracao.mp4` | Vídeo do funcionamento |

## Como executar

Requisito: Docker com Docker Compose.

```bash
docker compose up -d --build
```

- Dashboard no Grafana: http://localhost:3000 (sem login)
- Alertas no Prometheus: http://localhost:9090/alerts
- Painel do RabbitMQ: http://localhost:15672 (usuário e senha `aluno`, só para uso local)

## Teste de interrupção

```bash
docker compose run --rm produtor python produtor.py 12
```
```bash
docker compose kill consumidor
```
```bash
docker compose run --rm produtor python produtor.py 10
```
```bash
docker compose start consumidor
```
```bash
docker compose run --rm produtor python relatorio.py
```

Execute o `kill` enquanto as primeiras tarefas ainda estão sendo processadas. Para ver o consumidor: `docker compose logs -f consumidor`.

## Resultado observado

| Momento | Enviadas | Processadas | Pendentes |
|---|---|---|---|
| Consumidor interrompido durante a tarefa 5 | 12 | 4 | 8 |
| Mais 10 tarefas, consumidor ainda parado | 22 | 4 | 18 (alerta disparado) |
| Consumidor reiniciado e fila esvaziada | 22 | 22 | 0 |

- Com o consumidor parado, o RabbitMQ guardou as mensagens e o produtor continuou enviando.
- A tarefa 5 não tinha sido confirmada quando o consumidor caiu. Por isso, foi reentregue e processada desde o início.
- Com `docker compose stop`, em vez de `kill`, o consumidor conclui a tarefa atual antes de sair (até 30 segundos).
- Nenhuma tarefa foi perdida e nenhuma foi registrada em duplicidade.

Os registros ficam em `registro/enviadas.csv` e `registro/processadas.csv`.

## Monitoramento

| Métrica | Origem |
|---|---|
| Mensagens pendentes | `rabbitmq_detailed_queue_messages{queue="tarefas"}` |
| Mensagens enviadas | `rabbitmq_global_messages_received_total` |
| Mensagens processadas | `tarefas_processadas_total` |
| Estado do consumidor | `up{job="consumidor"}` |
| Tempo de processamento | `tarefa_duracao_segundos` |

Alertas em `prometheus/alertas.yml`:

- `MuitasTarefasPendentes`: mais de 10 pendentes por 5 segundos.
- `ConsumidorParado`: consumidor fora do ar por 10 segundos.

Os alertas aparecem no Prometheus, e o de pendentes também no dashboard. Não há envio por e-mail ou chat, que exigiria o Alertmanager.

## Limitações

- O processamento é simulado com uma espera (`--duracao`).
- O RabbitMQ atualiza suas estatísticas a cada 5 segundos, então o gráfico de pendentes tem esse atraso.
- O contador "Enviadas" do dashboard zera se o RabbitMQ reiniciar. O total permanente é o do CSV.
- Mensagens em formato inválido são descartadas e contadas em `tarefas_invalidas_total`.

## Encerrar

```bash
docker compose down
```

Para apagar também as mensagens guardadas, use `docker compose down -v` e remova os CSVs de `registro/`.

## Regravar o vídeo

Com a stack no ar e os registros zerados, `node video/gravar.mjs` (Node 22+ e Google Chrome) repete o teste e salva os quadros em `video/frames/`. O MP4 é montado com ffmpeg a partir de `video/frames/lista.txt`.
