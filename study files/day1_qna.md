# 1일 차 실습: PostgreSQL → Debezium → Kafka 실시간 CDC 수집 파이프라인

## 1. 아키텍처 개요
로컬 Docker 환경에서 5개의 컨테이너를 독립적으로 띄워 실제 분산 데이터 파이프라인 환경을 시뮬레이션합니다.
* **`cdc-postgres`**: OLTP 원천 데이터베이스 (PostgreSQL 15)
* **`cdc-debezium`**: WAL 로그를 읽어 Kafka로 전송하는 CDC 수집기 (Debezium Connect 2.6)
* **`cdc-kafka`**: 변경 이벤트를 저장·전달하는 메시지 브로커 (KRaft 모드)
* **`cdc-kafka-ui`**: Kafka 토픽과 메시지를 웹에서 확인하는 모니터링 도구
* **`cdc-clickhouse`**: OLAP 분석용 데이터 웨어하우스 (2일 차 연동 대상)

---

## 2. Step 1: 프로젝트 폴더 및 `docker-compose.yml` 작성

```bash
mkdir cdc-pipeline && cd cdc-pipeline
```

> **트러블슈팅 반영 포인트:** Debezium 공식 도커 이미지는 Kafka Connect 설정 환경변수 인식 시 반드시 **`CONNECT_` 접두사**가 필요합니다. `CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE: "false"`를 명시해야 무거운 스키마 메타데이터가 제거된 순수 JSON 이벤트만 Kafka로 전송됩니다.

```yaml
services:
  postgres:
    image: postgres:15
    container_name: cdc-postgres
    ports:
      - "5432:5432"
    environment:
      POSTGRES_USER: admin
      POSTGRES_PASSWORD: password
      POSTGRES_DB: shop
    command:
      - "postgres"
      - "-c"
      - "wal_level=logical" # Debezium CDC를 위한 논리적 복제 활성화

  kafka:
    image: confluentinc/cp-kafka:7.6.0
    container_name: cdc-kafka
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka:29093'
      KAFKA_LISTENERS: 'PLAINTEXT://kafka:29092,CONTROLLER://kafka:29093,PLAINTEXT_HOST://0.0.0.0:9092'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT'
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: cdc-kafka-ui
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local-cluster
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:29092
    depends_on:
      - kafka

  debezium:
    image: quay.io/debezium/connect:2.6
    container_name: cdc-debezium
    ports:
      - "8083:8083"
    environment:
      BOOTSTRAP_SERVERS: kafka:29092
      GROUP_ID: 1
      CONFIG_STORAGE_TOPIC: my_connect_configs
      OFFSET_STORAGE_TOPIC: my_connect_offsets
      STATUS_STORAGE_TOPIC: my_connect_statuses
      KEY_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      VALUE_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_KEY_CONVERTER_SCHEMAS_ENABLE: "false"
      CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE: "false"
    depends_on:
      - kafka
      - postgres

  clickhouse:
    image: clickhouse/clickhouse-server:24.3
    container_name: cdc-clickhouse
    ports:
      - "8123:8123"
      - "9000:9000"
    environment:
      CLICKHOUSE_DB: default
      CLICKHOUSE_USER: admin
      CLICKHOUSE_PASSWORD: password
    ulimits:
      nofile:
        soft: 262144
        hard: 262144
```

---

## 3. Step 2: 컨테이너 실행 및 상태 검증

```bash
# 전체 컨테이너 백그라운드 실행
docker compose up -d

# 5개 컨테이너 상태 및 Debezium REST API 준비 확인 ([] 반환 시 정상)
docker compose ps
curl -s http://localhost:8083/connectors
```

---

## 4. Step 3: PostgreSQL 샘플 테이블 및 CDC 설정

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

-- UPDATE/DELETE 발생 시 변경 전(before) 전체 컬럼을 WAL에 기록하도록 강제
ALTER TABLE orders REPLICA IDENTITY FULL;

INSERT INTO orders (user_id, product_name, amount, status) VALUES
(101, 'Mechanical Keyboard', 150000, 'PAID'),
(102, 'Wireless Mouse', 80000, 'PAID');

\q
```

---

## 5. Step 4: Debezium 커넥터 등록

```bash
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ -d '{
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

* **정상 동작 검증:** `curl -s http://localhost:8083/connectors/postgres-orders-connector/status` 실행 시 커넥터와 태스크 모두 `"state":"RUNNING"` 확인

---

## 6. Step 5: Kafka UI 및 CLI로 실제 페이로드 구조 검증 (중간 체크포인트)

1. 웹 브라우저에서 `http://localhost:8080` 접속 → `Topics` → `dbserver1.public.orders` → `Messages` 탭 이동
2. 상단 드롭다운을 `Oldest`로 설정하고 메시지 1건을 펼쳐 **`op`와 `after` 블록**, 그리고 **최상위가 `{"schema": ..., "payload": ...}` 래퍼로 감싸져 있는지 여부**를 반드시 확인합니다.
3. 실시간 `UPDATE` 테스트:
   ```bash
   docker exec -it cdc-postgres psql -U admin -d shop -c \
     "UPDATE orders SET status = 'SHIPPED' WHERE order_id = 1;"
   ```
4. 실습 중단 및 재개 (`down` 대신 `stop`/`start` 사용 시 PC 재부팅 후에도 데이터 유지):
   ```bash
   docker compose stop
   docker compose start
   ```