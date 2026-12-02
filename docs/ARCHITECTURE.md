# Arquitetura — PayGuard

Este documento registra as decisões arquiteturais iniciais do **PayGuard**, um sistema de pagamentos orientado a eventos com troca dinâmica de provedores externos em tempo de execução.

---

## 1. Visão Geral e Estilo Arquitetural

O projeto adota uma estrutura de **monólito modular** (`payguard-app`) acompanhado de um mini-serviço simulador de provedores externos (`provider-simulator`) instanciado três vezes em containers separados (`sim-a`, `sim-b`, `sim-c`).

Essa separação permite:
- Manter o domínio coeso, testável e fácil de navegar em um único serviço Java.
- Exercitar chamadas HTTP reais, latência de rede, quedas de provedores e cenários de *timeout* reproduzíveis localmente via Docker Compose.

### Topologia de Infraestrutura (Docker Compose)

```text
  [Client / Postman]
         |
         v
  +------------------+     +------------------+     +------------------+
  |   payguard-app   |---->|    PostgreSQL    |     | Prometheus +     |
  | (Spring Boot +   |     | (payments, cfg,  |<----| Grafana          |
  |  Resilience4j)   |     |  outbox, ledger) |     | (dashboards CB)  |
  +---+----------+---+     +------------------+     +------------------+
      |          |
      | HTTP     | Kafka (KRaft)
      v          v
  +--------+  +------------------+
  | sim-a  |  | Kafka Broker     |<---- [Kafka UI]
  | sim-b  |  | - payment.requested
  | sim-c  |  | - payment.reconciliation (+ retry / DLT)
  +--------+  | - payment.events
              +------------------+
```

---

## 2. Módulos Internos (`payguard-app`)

```text
  payguard-app
  ======================================================================
  +-- payment/       API REST (POST /payments -> 202, GET /payments/{id},
  |                  POST /payments/{id}/refund), Idempotency-Key,
  |                  entidades Payment & PaymentAttempt, maquina de estados.
  |
  +-- routing/       ProviderConfig (DB) + Admin API (PATCH /admin/providers),
  |                  PaymentRouter, CircuitBreaker (Resilience4j) por
  |                  provedor, classificacao de erros (infra vs negocio).
  |
  +-- gateway/       Porta PaymentGateway e Adapters HTTP para os
  |                  provedores externos (sim-a, sim-b, sim-c).
  |
  +-- messaging/     Transactional Outbox + Relay para Kafka,
  |                  PaymentWorker, ReconciliationWorker (Retry + DLT)
  |                  e controle de idempotencia de consumidores.
  |
  +-- ledger/        Lancamentos contabeis idempotentes a partir dos
                     eventos de pagamento aprovado e estornado.
```

---

## 3. Roteamento Dinâmico e Failover em Runtime (Nível 3A)

A seleção do provedor combina **saúde automática** e **controle operacional em tempo de execução**, sem necessidade de reiniciar a aplicação:

1. **Configuração dinâmica (`ProviderConfig`):** armazenada no PostgreSQL com `providerId`, `priority` e `enabled`, alterável em tempo de execução via API administrativa (`PATCH /admin/providers/{id}`). Permite habilitar/desabilitar um provedor (*kill-switch*) ou reordenar prioridades sem *downtime*.
2. **Circuit Breaker individual por provedor (Resilience4j):** cada provedor possui seu próprio circuito (`CLOSED`, `OPEN`, `HALF_OPEN`). Quando um provedor degrada ou cai, seu circuito abre e o `PaymentRouter` passa a pulá-lo imediatamente até que a recuperação seja validada em `HALF_OPEN`.
3. **Classificação explícita de falhas:**
   - **Erro de negócio (`4xx` — ex.: saldo insuficiente, cartão inválido):** interrompe imediatamente e marca o pagamento como `DECLINED`. Não dispara failover.
   - **Erro de infraestrutura (`5xx`, `ConnectException`, `429`):** registra a tentativa com erro, notifica o Circuit Breaker e tenta o próximo provedor saudável na mesma execução.
   - **Timeout ambíguo:** **não** dispara failover cego para outro provedor (o que poderia gerar cobrança duplicada). Marca o pagamento como `PENDING_RECONCILIATION` e publica evento para reconciliação assíncrona.

---

## 4. Fluxo Orientado a Eventos (Kafka — Modelo B)

O processamento principal é assíncrono (`202 Accepted`), garantindo desacoplamento, absorção de picos (*backpressure*) e consistência via **Transactional Outbox**.

```text
  1. [Client] --POST /payments (Idempotency-Key)--> [payment API]
     Salva Payment(CREATED) + OutboxEvent(PAYMENT_REQUESTED) na mesma tx.
     Retorna 202 Accepted { paymentId, status: CREATED }.

  2. [OutboxRelay] publica no Kafka [topic: payment.requested] (key = paymentId).

  3. [PaymentWorker] consome [payment.requested]:
     - Verifica idempotencia (se status != CREATED, ignora).
     - Atualiza para PROCESSING e aciona [PaymentRouter]:
         * Ordena ProviderConfig (enabled = true, por priority).
         * Ignora provedores com CircuitBreaker == OPEN.
         * Executa tentativa via Adapter e registra PaymentAttempt:
           - 200 OK      --> APPROVED (+ Outbox: payment.events)
           - 4xx negocio --> DECLINED (+ Outbox: payment.events)
           - 5xx / rede  --> tenta proximo provedor saudavel
           - Timeout     --> PENDING_RECONCILIATION
                             (+ Outbox: payment.reconciliation)

  4. [ReconciliationWorker] consome [payment.reconciliation]:
     - Consulta GET /charges/{idempotencyKey} no provedor que deu timeout.
     - Usa @RetryableTopic com backoff exponencial; esgotadas as tentativas,
       encaminha para Dead Letter Topic (DLT).
     - Atualiza Payment para APPROVED ou FAILED (+ Outbox: payment.events).

  5. [LedgerConsumer] consome [payment.events] de forma idempotente (por eventId)
     e registra lancamentos de pagamentos aprovados e estornados.
```

### Tópicos Kafka

| Tópico | Chave de Partição | Propósito |
| --- | --- | --- |
| `payment.requested` | `paymentId` | Ingestão de novos pagamentos para processamento pelo `PaymentWorker` |
| `payment.reconciliation` | `paymentId` | Reconciliação de *timeouts* com `@RetryableTopic` + backoff exponencial + DLT |
| `payment.events` | `paymentId` | Eventos de domínio (`PaymentApproved`, `PaymentDeclined`, `PaymentFailed`, `PaymentRefunded`, `ProviderFailoverTriggered`) |

---

## 5. Modelagem de Dados e Máquina de Estados

Separar `Payment` (intenção de cobrança) de `PaymentAttempt` (cada tentativa em um provedor) permite auditar todos os failovers e garante que um `refund` futuro seja roteado ao provedor vencedor (`winningProviderId`), mesmo que a prioridade padrão já tenha mudado.

```text
  Payment (1) ----------------< PaymentAttempt (N)
  - id                          - id
  - idempotencyKey (unique)     - paymentId
  - amount / currency           - providerId (sim-a, sim-b, sim-c)
  - status                      - status (SUCCESS, FAILED_INFRA,
  - winningProviderId                     FAILED_BUSINESS, TIMEOUT)
  - providerTxId                - errorCode / latencyMs
  - createdAt / updatedAt       - createdAt
```

### Máquina de Estados do `Payment`

```text
                 +-- erro de negocio (4xx) --> [DECLINED]
                 |
  [CREATED] --> [PROCESSING] -- sucesso -----> [APPROVED] --> [REFUNDED]
                 |       ^
                 |       | (erro de infra 5xx / CB aberto -> proximo provedor)
                 |       +--------------------------------------+
                 |                                              |
                 +-- todos provedores falharam ---------------> [FAILED]
                 |
                 +-- timeout ambiguo --------> [PENDING_RECONCILIATION]
                                                     |
                                  (ReconciliationWorker consulta provedor)
                                         +-----------+-----------+
                                         v                       v
                                    [APPROVED]               [FAILED]
```

---

## 6. Simuladores Externos (`provider-simulator`) e Observabilidade

### Simuladores (`sim-a`, `sim-b`, `sim-c`)
- Serviço leve em Java/Spring instanciado 3 vezes no Docker Compose.
- Endpoints de pagamento: `POST /charges`, `GET /charges/{idempotencyKey}`, `POST /refunds`.
- Endpoint de injeção de caos (`PATCH /chaos`) suportando modos:
  - `OK` — resposta normal com sucesso
  - `ERROR_500` — simula falha de infraestrutura do provedor
  - `BUSINESS_ERROR` — simula recusa de negócio (ex.: saldo insuficiente)
  - `SLOW` — adiciona latência configurável (`delayMs`)
  - `TIMEOUT_AFTER_CHARGE` — registra a cobrança internamente, mas atrasa a resposta acima do *timeout* do PayGuard, permitindo demonstrar a reconciliação assíncrona sem cobrança duplicada.

### Observabilidade
- **Micrometer + Prometheus + Grafana:** métricas de estado dos Circuit Breakers por provedor, taxa de erro, latência por adaptador e contador de failovers.
- **Kafka UI:** inspeção visual de tópicos, partições, lag de consumidores e mensagens na DLT.

---

## 7. Decisões Definidas para o Setup Inicial

- **Build tool:** Maven multi-módulo (`payguard` como POM pai, com módulos `payguard-app` e `provider-simulator`).
- **Stack base:** Java 25 LTS + Spring Boot 4.2.0 (`spring-boot-starter-webmvc`, `spring-boot-starter-restclient`, `spring-boot-starter-aspectj`, `spring-boot-starter-flyway`), Resilience4j 2.4.0 (`resilience4j-spring-boot4` + `resilience4j-micrometer`) e Testcontainers 2.x.
- **Validação modular:** Spring Modulith 2.2.0 (`ApplicationModules.verify()`) garantindo as fronteiras entre `payment`, `routing`, `gateway`, `messaging` e `ledger`.
- **Documentação de API:** Springdoc OpenAPI 3.2.1 (`springdoc-openapi-starter-webmvc-ui`).
