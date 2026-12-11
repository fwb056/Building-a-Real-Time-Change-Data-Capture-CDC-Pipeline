# Real-Time Change Data Capture Pipeline

PostgreSQL의 변경 데이터를 Debezium과 Kafka를 통해 실시간으로 캡처하고, ClickHouse에 적재·분석하는 CDC(Change Data Capture) 파이프라인 프로젝트입니다.

`docker-compose`로 단일 로컬 환경에 PostgreSQL, Kafka(KRaft), Debezium Connect, Kafka UI, ClickHouse를 구성하고, 주문 데이터의 `INSERT` / `UPDATE` / `DELETE`를 분석 저장소까지 전달하는 과정과 장애 진단 방법을 실습합니다.

## 목차

- [프로젝트 목표](#프로젝트-목표)
- [아키텍처](#아키텍처)
- [기술 스택](#기술-스택)
- [CDC 데이터 흐름](#cdc-데이터-흐름)
- [빠른 시작](#빠른-시작)
- [ClickHouse 적재 설정](#clickhouse-적재-설정)
- [정합성 테스트](#정합성-테스트)
- [모니터링과 트러블슈팅](#모니터링과-트러블슈팅)
- [컨테이너 관리](#컨테이너-관리)
- [실습 기록](#실습-기록)
- [보안 및 운영 참고 사항](#보안-및-운영-참고-사항)
- [라이선스](#라이선스)

## 프로젝트 목표

- PostgreSQL의 논리적 복제와 WAL을 이용해 데이터 변경 이벤트를 실시간으로 수집
- Debezium을 통해 CDC 이벤트를 Kafka 토픽으로 발행
- ClickHouse에서 Kafka 데이터를 소비하여 최신 주문 상태를 유지
- 동일 트랜잭션의 생성·수정·삭제가 OLTP에서 OLAP로 일관되게 반영되는지 검증
- 컨슈머 오류와 Kafka 메시지 구조를 기준으로 파이프라인 장애를 진단

## 아키텍처

```text
PostgreSQL 15
  └─ WAL (logical replication)
       └─ Debezium Connect 2.6
            └─ Kafka 7.6 (KRaft)
                 └─ Kafka UI
                 └─ ClickHouse Kafka Engine
                      └─ Materialized View
                           └─ ReplacingMergeTree
                                └─ 최신 주문 상태
```

| 구성 요소 | 역할 | 접속 포트 |
|---|---|---|
| PostgreSQL 15 | 주문 원천 데이터베이스, `orders` 테이블 운영 | `5432` |
| Kafka 7.6 | KRaft 모드의 이벤트 브로커 | `9092` |
| Kafka UI | 토픽과 실시간 메시지 확인 | `8080` |
| Debezium Connect 2.6 | PostgreSQL WAL을 Kafka 변경 이벤트로 변환 | `8083` |
| ClickHouse 24.3 | Kafka 이벤트 소비 및 분석 저장 | `8123`, `9000` |

## 기술 스택

- **Container:** Docker, Docker Compose
- **OLTP:** PostgreSQL 15
- **CDC:** Debezium Connect 2.6 (`pgoutput`)
- **Streaming:** Apache Kafka 7.6, KRaft mode
- **OLAP:** ClickHouse 24.3
- **Monitoring:** Kafka UI
- **Data:** SQL, JSON

## CDC 데이터 흐름

1. PostgreSQL의 `orders` 테이블에 `INSERT` 또는 `UPDATE`가 발생합니다.
2. PostgreSQL이 변경 내용을 WAL에 기록하고, `wal_level=logical`로 논리적 복제 정보를 활성화합니다.
3. Debezium PostgreSQL 커넥터가 WAL을 읽어 변경 이벤트를 생성합니다.
4. Debezium이 이벤트를 `dbserver1.public.orders` Kafka 토픽에 발행합니다.
5. ClickHouse Kafka 엔진 테이블이 토픽에서 JSON을 읽습니다.
6. Materialized View가 `payload.before`, `payload.after`, `payload.op`, `payload.ts_ms`를 파싱합니다.
7. `ReplacingMergeTree(ts_ms)`가 주문 ID별 최신 이벤트를 유지하며, 논리 삭제된 행은 조회에서 제외합니다.

## 빠른 시작

### 사전 요구 사항

- Docker Desktop 또는 Docker Engine
- Docker Compose
- `curl`
- PostgreSQL 및 ClickHouse를 위한 선택 도구: `psql`, `clickhouse-client`, DBeaver 등

### 1. 컨테이너 실행

```bash
docker compose up -d
docker compose ps
```

Debezium REST API가 준비됐는지 확인합니다.

```bash
curl -s http://localhost:8083/connectors
```

정상적으로 준비되었다면 일반적으로 빈 배열(`[]`)을 반환합니다.

### 2. PostgreSQL 테이블 준비

```bash
docker exec -it cdc-postgres psql -U admin -d shop
```

```sql
CREATE TABLE orders (
    order_id SERIAL PRIMARY KEY,
    user_id INT NOT NULL,
    product_name VARCHAR(100) NOT NULL,
    amount INT NOT NULL,
    status VARCHAR(20) NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

ALTER TABLE orders REPLICA IDENTITY FULL;

INSERT INTO orders (user_id, product_name, amount, status)
VALUES
    (101, 'Mechanical Keyboard', 150000, 'PAID'),
    (102, 'Wireless Mouse', 80000, 'PAID');
```

`REPLICA IDENTITY FULL`은 `UPDATE`와 `DELETE` 시 변경 전(before) 전체 컬럼을 WAL에 포함하도록 설정하는 핵심 CDC 설정입니다.

### 3. Debezium 커넥터 등록

```bash
curl -i -X POST \
  -H 'Accept: application/json' \
  -H 'Content-Type: application/json' \
  http://localhost:8083/connectors/ \
  -d '{
    "name": "postgres-orders-connector",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "postgres",
      "database.port": "5432",
      "database.user": "admin",
      "database.password": "password",
      "database.dbname": "shop",
      "topic.prefix": "dbserver1",
      "table.include.list": "public.orders",
      "plugin.name": "pgoutput"
    }
  }'
```

커넥터 상태를 확인합니다.

```bash
curl -s http://localhost:8083/connectors/postgres-orders-connector/status
```

`connector`와 `task` 모두 `RUNNING` 상태여야 정상입니다.

## ClickHouse 적재 설정

### 최종 테이블

```sql
CREATE TABLE orders (
    order_id Int32,
    user_id Int32,
    product_name String,
    amount Int32,
    status String,
    updated_at String,
    is_deleted UInt8,
    ts_ms UInt64
) ENGINE = ReplacingMergeTree(ts_ms)
ORDER BY order_id;
```

`ReplacingMergeTree(ts_ms)`는 같은 `order_id`의 여러 버전 중 이벤트 시각이 가장 최근인 행을 보존합니다.

### Kafka 엔진 테이블

```sql
CREATE TABLE orders_kafka (
    payload String
) ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'dbserver1.public.orders',
    kafka_group_name = 'clickhouse_orders_consumer_v3',
    kafka_format = 'JSONAsString';
```

`JSONAsString`은 Debezium의 `schema/payload` 래퍼를 포함한 원본 메시지 전체를 문자열로 수신합니다. 이를 기반으로 Materialized View에서 필요한 필드를 추출합니다.

### 변경 이벤트를 최종 테이블로 전달하는 Materialized View

```sql
CREATE MATERIALIZED VIEW orders_mv TO orders AS
SELECT
    JSONExtractInt(
        if(JSONExtractString(payload, 'payload', 'op') = 'd',
           JSONExtractRaw(payload, 'payload', 'before'),
           JSONExtractRaw(payload, 'payload', 'after')),
        'order_id') AS order_id,
    JSONExtractInt(
        if(JSONExtractString(payload, 'payload', 'op') = 'd',
           JSONExtractRaw(payload, 'payload', 'before'),
           JSONExtractRaw(payload, 'payload', 'after')),
        'user_id') AS user_id,
    JSONExtractString(
        if(JSONExtractString(payload, 'payload', 'op') = 'd',
           JSONExtractRaw(payload, 'payload', 'before'),
           JSONExtractRaw(payload, 'payload', 'after')),
        'product_name') AS product_name,
    JSONExtractInt(
        if(JSONExtractString(payload, 'payload', 'op') = 'd',
           JSONExtractRaw(payload, 'payload', 'before'),
           JSONExtractRaw(payload, 'payload', 'after')),
        'amount') AS amount,
    JSONExtractString(
        if(JSONExtractString(payload, 'payload', 'op') = 'd',
           JSONExtractRaw(payload, 'payload', 'before'),
           JSONExtractRaw(payload, 'payload', 'after')),
        'status') AS status,
    JSONExtractString(
        if(JSONExtractString(payload, 'payload', 'op') = 'd',
           JSONExtractRaw(payload, 'payload', 'before'),
           JSONExtractRaw(payload, 'payload', 'after')),
        'updated_at') AS updated_at,
    if(JSONExtractString(payload, 'payload', 'op') = 'd', 1, 0) AS is_deleted,
    JSONExtractUInt(payload, 'payload', 'ts_ms') AS ts_ms
FROM orders_kafka
WHERE JSONExtractString(payload, 'payload', 'op') IN ('c', 'r', 'u', 'd');
```

> Debezium에서 `CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE=false`를 적용했다면 최상위 구조가 달라질 수 있습니다. 이 경우 `JSONExtractString(payload, 'op')`, `payload, 'after'`와 같이 JSON 추출 깊이를 현재 메시지 구조에 맞춰 조정해야 합니다.

## 정합성 테스트

PostgreSQL에서 다음 작업을 실행합니다.

```bash
docker exec -it cdc-postgres psql -U admin -d shop -c "
INSERT INTO orders (user_id, product_name, amount, status)
VALUES (103, 'Monitor', 350000, 'PAID');
UPDATE orders SET amount = 140000 WHERE order_id = 1;
DELETE FROM orders WHERE order_id = 2;
"
```

약 3초 후 ClickHouse에서 논리 삭제 행을 제외한 최신 결과를 조회합니다.

```bash
docker exec -it cdc-clickhouse clickhouse-client --user admin --password password -q \
"SELECT * FROM orders FINAL WHERE is_deleted = 0 ORDER BY order_id;"
```

예상 결과:

- 신규 주문의 `INSERT` 이벤트가 반영됨
- 기존 주문의 `UPDATE` 이벤트가 최신 금액으로 반영됨
- 삭제된 주문의 `DELETE` 이벤트가 `is_deleted = 1`로 기록되고 일반 조회에서 제외됨

## 모니터링과 트러블슈팅

### Kafka UI

브라우저에서 [http://localhost:8080](http://localhost:8080)에 접속한 뒤 다음을 확인합니다.

- 토픽: `dbserver1.public.orders`
- 메시지의 `op`: `c`, `r`, `u`, `d`
- 생성·수정은 `payload.after`
- 삭제는 `payload.before`
- 이벤트 시각은 `payload.ts_ms`

### Kafka 원본 메시지 확인

```bash
docker exec cdc-kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic dbserver1.public.orders \
  --from-beginning \
  --max-messages 1
```

메시지가 `schema/payload` 래퍼인지, 또는 `payload` 없이 직접 `op/before/after/ts_ms` 구조인지 확인합니다.

### ClickHouse 컨슈머 상태 확인

```bash
docker exec -it cdc-clickhouse clickhouse-client --user admin --password password -q \
"SELECT table, num_messages_read, exceptions.text
 FROM system.kafka_consumers
 WHERE database = 'default';"
```

- `num_messages_read`가 증가하면 Kafka 메시지를 수신 중인 상태입니다.
- `exceptions.text`가 비어 있어야 JSON 파싱과 적재가 정상입니다.
- 메시지가 수신되지 않으면 커넥터 상태와 Kafka 토픽 존재 여부를 먼저 확인합니다.

### 일반적인 오류 체크

| 증상 | 확인 사항 |
|---|---|
| Kafka에 메시지가 없음 | PostgreSQL `wal_level=logical`, 커넥터 상태, 토픽명과 테이블 포함 설정 |
| 데이터가 DELETE만 기록됨 | `REPLICA IDENTITY FULL` 설정 여부 |
| ClickHouse에 데이터가 없음 | Kafka 엔진 테이블의 토픽명, 컨슈머 상태, JSON 추출 경로 |
| 기존 메시지를 반영하지 못함 | `kafka_group_name` 변경 또는 메시지 구조 확인 후 적재 재구성 |
| 컨테이너 재시작 후 상태 혼선 | `docker compose stop/start` 사용으로 볼륨과 컨테이너 상태 유지 |

## 컨테이너 관리

```bash
# 상태 확인
docker compose ps

# 전체 로그 확인
docker compose logs -f

# 특정 컨테이너 로그 확인
docker compose logs -f debezium

# 중지 후 재시작 (데이터 유지)
docker compose stop
docker compose start

# 컨테이너와 네트워크 제거 (볼륨은 기본적으로 유지)
docker compose down

# 모든 컨테이너와 볼륨까지 초기화
docker compose down -v
```

## 실습 기록

- [`study files/part1.md`](study%20files/part1.md): 1일 차 PostgreSQL, Debezium, Kafka 환경 구성과 CDC 커넥터 실습
- [`study files/part2.md`](study%20files/part2.md): 2일 차 ClickHouse 적재, 실시간 DML 정합성 검증, 트러블슈팅 진단
- [`study files/create table`](study%20files/create%20table): PostgreSQL `orders` 테이블 생성 스크립트
- [`docker-compose.yml`](docker-compose.yml): 전체 로컬 실행 환경
- [`images/`](images/): 실습 화면 및 검증 스크린샷

## 보안 및 운영 참고 사항

- 현재 구성은 로컬 학습 환경을 위한 예제이며 기본 계정과 비밀번호를 사용합니다.
- 운영 환경에서는 Docker secrets 또는 환경 변수 관리 도구를 사용해 자격 증명을 분리해야 합니다.
- Debezium 커넥터의 offset 저장소와 PostgreSQL WAL 보존 정책을 함께 관리해야 장애 복구가 가능합니다.
- 프로덕션 환경에서는 Kafka 다중 브로커, 토픽 보존·복제 정책, Schema Registry, 모니터링·알림 체계를 추가하는 것이 적합합니다.

## 라이선스

이 프로젝트는 [MIT License](LICENSE)를 따릅니다.
