# PayGuard

Sistema de orquestração de pagamentos em Java focado em **alta disponibilidade**, **troca de provedores em tempo de execução (runtime failover)** e **arquitetura orientada a eventos com Apache Kafka**.

> **Status do projeto:** Em fase inicial de arquitetura e planejamento. Veja os detalhes técnicos em [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Por que o PayGuard existe?

Integrações com gateways de pagamento externos falham: provedores sofrem degradação de latência, retornam erros `5xx`, atingem *rate limits* ou entram em manutenção. O **PayGuard** resolve esse problema atuando como uma camada de orquestração resiliente que:

- **Troca provedores em tempo de execução (Nível 3A):** combina **Circuit Breaker individual por provedor** (Resilience4j) com **configuração dinâmica em banco** (`priority` e `enabled` alteráveis via API administrativa sem reiniciar a aplicação).
- **Classifica falhas com critério de domínio:** erros de negócio (`4xx`, como saldo insuficiente ou cartão recusado) **não** disparam failover; erros de infraestrutura (`5xx`, falha de conexão) redirecionam automaticamente para o próximo provedor saudável; *timeouts* ambíguos entram em fluxo de **reconciliação assíncrona** para evitar cobrança duplicada.
- **Processa eventos com garantias reais (Apache Kafka):** utiliza **Transactional Outbox**, particionamento por `paymentId`, **Retry Topics + Dead Letter Topic (DLT)** e consumidores idempotentes.
- **Garante rastreabilidade ponta a ponta:** separa `Payment` de `PaymentAttempt`, permitindo auditoria completa dos failovers e garantindo que estornos (`refund`) sejam enviados ao provedor que efetivamente aprovou a cobrança.

## Arquitetura em alto nível

```text
  [Client] --POST /payments (Idempotency-Key)--> [PayGuard API (202 Accepted)]
                                                        |
                                            (PostgreSQL: Payment + Outbox)
                                                        |
                                                        v
                                                 [Apache Kafka]
                                                        |
                                                        v
                                           [PaymentWorker + PaymentRouter]
                                          (Dynamic Priority + CircuitBreaker)
                                              /         |         \
                                             v          v          v
                                         [Sim A]    [Sim B]    [Sim C]
                                        (Provedores simulados com /chaos)
```

Consulte [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) para a topologia completa, máquina de estados, tópicos Kafka e detalhes dos módulos.

## Stack planejada

- **Linguagem & Framework:** Java 25, Spring Boot 4.2 (Maven multi-módulo), Spring Modulith 2.2
- **Resiliência:** Resilience4j 2.4 (Circuit Breaker, TimeLimiter)
- **Documentação API:** Springdoc OpenAPI 3.2 (Swagger UI)
- **Mensageria:** Apache Kafka (KRaft) + Spring Kafka (`@RetryableTopic` + DLT)
- **Persistência:** PostgreSQL
- **Simulação de Provedores:** Módulo `provider-simulator` (3 instâncias com injeção de caos via API)
- **Observabilidade & Infra:** Docker Compose, Kafka UI, Prometheus e Grafana

## Estrutura planejada do repositório

Repositório multi-módulo com um **monólito modular** principal e um **simulador de provedor externo**:

- `payguard-app/` — Aplicação principal (módulos internos: `payment`, `routing`, `gateway`, `messaging`, `ledger`)
- `provider-simulator/` — Simulador de gateway externo instanciado como `sim-a`, `sim-b` e `sim-c` com endpoint `/chaos`
- `docs/` — Documentação de arquitetura e decisões técnicas

## Roadmap

- [x] Definição de escopo e arquitetura inicial
- [ ] Setup multi-módulo (Java 25 + Spring Boot 4.2) e `docker-compose.yml` (PostgreSQL, Kafka KRaft, Kafka UI, Prometheus, Grafana)
- [ ] Implementação do `provider-simulator` com injeção de falhas (`/chaos`)
- [ ] Módulo `payment` (API `202 Accepted`, `Idempotency-Key`, máquina de estados, `Payment` e `PaymentAttempt`)
- [ ] Módulo `messaging` (Transactional Outbox + Relay + Consumers + Retry/DLT)
- [ ] Módulo `routing` + `gateway` (Configuração dinâmica via Admin API + Circuit Breaker por provedor + Failover)
- [ ] Fluxo de reconciliação de *timeouts* e módulo `ledger` idempotente
- [ ] Dashboards Grafana (Circuit Breakers, taxa de failover e latência por provedor) e roteiro de demonstração
