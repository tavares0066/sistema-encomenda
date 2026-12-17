# Sistema Distribuído de Processamento de Encomendas

Mini-projeto desenvolvido no âmbito de Sistemas Distribuídos, implementando uma arquitetura orientada a eventos com microsserviços independentes, mensageria assíncrona, contentorização e observabilidade completa.

## Arquitetura do Sistema

O sistema é composto por **4 microsserviços em Python** que comunicam de forma assíncrona através do **RabbitMQ** (`topic exchange: orders_exchange`), partilhando persistência em SQLite através de um volume Docker:

1. **Order API (`order-api`):** API REST desenvolvida em FastAPI (porta `8000`) responsável por receber pedidos de encomenda, consultar encomendas e respetivos estados, expor métricas Prometheus (`/metrics`) e publicar o evento `ORDER_CREATED`.
2. **Payment Service (`payment-service`):** Consumidor assíncrono que escuta `ORDER_CREATED`, valida o pagamento (aprova montantes <= 500€ e rejeita > 500€) e publica `PAYMENT_APPROVED` ou `PAYMENT_REJECTED`.
3. **Inventory Service (`inventory-service`):** Consumidor que escuta `PAYMENT_APPROVED`, verifica e reserva o stock disponível (`portatil`, `rato`, `teclado`) e publica `STOCK_RESERVED` ou `STOCK_UNAVAILABLE`.
4. **Status Service (`status-service`):** Consumidor que escuta todos os eventos da fila e atualiza o ciclo de vida da encomenda (`CREATED` -> `PAYMENT_APPROVED` -> `CONFIRMED` ou `CANCELLED`).

### Stack Tecnológica e Observabilidade
* **Orquestração:** Docker & Docker Compose
* **Broker de Mensagens:** RabbitMQ (interface de gestão na porta `15672`)
* **Métricas:** Prometheus (porta `19090`)
* **Logs Centralizados:** Promtail + Grafana Loki (porta `3100`)
* **Visualização:** Grafana (porta `3000`) — inclui backup do dashboard em `monitoring/`

---

## Como Executar o Projeto

### Pré-requisitos
* Docker e Docker Compose instalados.

### Arranque
Na raiz do projeto, executar:
```bash
docker compose up -d --build