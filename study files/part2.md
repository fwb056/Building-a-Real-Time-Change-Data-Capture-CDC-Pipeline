# 2일 차 실습: ClickHouse 실시간 적재, 정합성 검증 및 트러블슈팅

## 1. ClickHouse 3단 연동 아키텍처

1. **`orders_kafka` (`Engine = Kafka`)**: Kafka 토픽에서 스트림을 읽어오는 파이프 역할

2. **`orders_mv` (`Materialized View`)**: 유입된 JSON을 파싱하여 최종 테이블로 전달하는 실시간 트리거

3. **`orders` (`Engine = ReplacingMergeTree(ts_ms)`)**: 동일 `order_id`에 대해 최신 타임스탬프(`ts_ms`) 기준의 최종 상태만 유지하는 영구 분석 테이블

## 2. Step 1: ClickHouse 최종 영구 테이블 생성

```
docker exec -it cdc-clickhouse clickhouse-client --user admin --password password

```

```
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

## 3. Step 2: Kafka 엔진 테이블 및 Materialized View 생성 (트러블슈팅 반영본)

> **트러블슈팅 해결 핵심:** Debezium에서 `schema`와 `payload`가 한 겹 감싸진 상태로 전송될 경우, `JSONEachRow`로 최상위 키(`op`, `after`)를 직접 매핑하면 모든 메시지가 빈 값으로 파싱되어 필터링됩니다. 이를 방지하기 위해 **`JSONAsString`으로 원본 JSON 전체를 통째로 받은 뒤 `JSONExtract*` 함수로 `payload` 내부를 직접 파싱**합니다.

```
CREATE TABLE orders_kafka (
    payload String
) ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'dbserver1.public.orders',
    kafka_group_name = 'clickhouse_orders_consumer_v3',
    kafka_format = 'JSONAsString';

CREATE MATERIALIZED VIEW orders_mv TO orders AS
SELECT
    JSONExtractInt(if(JSONExtractString(payload, 'payload', 'op') = 'd', JSONExtractRaw(payload, 'payload', 'before'), JSONExtractRaw(payload, 'payload', 'after')), 'order_id') AS order_id,
    JSONExtractInt(if(JSONExtractString(payload, 'payload', 'op') = 'd', JSONExtractRaw(payload, 'payload', 'before'), JSONExtractRaw(payload, 'payload', 'after')), 'user_id') AS user_id,
    JSONExtractString(if(JSONExtractString(payload, 'payload', 'op') = 'd', JSONExtractRaw(payload, 'payload', 'before'), JSONExtractRaw(payload, 'payload', 'after')), 'product_name') AS product_name,
    JSONExtractInt(if(JSONExtractString(payload, 'payload', 'op') = 'd', JSONExtractRaw(payload, 'payload', 'before'), JSONExtractRaw(payload, 'payload', 'after')), 'amount') AS amount,
    JSONExtractString(if(JSONExtractString(payload, 'payload', 'op') = 'd', JSONExtractRaw(payload, 'payload', 'before'), JSONExtractRaw(payload, 'payload', 'after')), 'status') AS status,
    JSONExtractString(if(JSONExtractString(payload, 'payload', 'op') = 'd', JSONExtractRaw(payload, 'payload', 'before'), JSONExtractRaw(payload, 'payload', 'after')), 'updated_at') AS updated_at,
    if(JSONExtractString(payload, 'payload', 'op') = 'd', 1, 0) AS is_deleted,
    JSONExtractUInt(payload, 'payload', 'ts_ms') AS ts_ms
FROM orders_kafka
WHERE JSONExtractString(payload, 'payload', 'op') IN ('c', 'r', 'u', 'd');

```

*(참고: `CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE: "false"`가 적용되어 `payload` 껍데기가 없는 순수 JSON으로 들어오는 환경이라면 `JSONExtractString(payload, 'op')`처럼 두 번째 인자 `'payload'`만 제거하면 동일하게 동작합니다.)*

## 4. Step 3: 실시간 DML 정합성 검증 (`INSERT` / `UPDATE` / `DELETE`)

일반 터미널에서 PostgreSQL에 `INSERT`, `UPDATE`, `DELETE`를 동시에 실행합니다.

```
docker exec -it cdc-postgres psql -U admin -d shop -c "
INSERT INTO orders (user_id, product_name, amount, status) VALUES (103, 'Monitor', 350000, 'PAID');
UPDATE orders SET amount = 140000 WHERE order_id = 1;
DELETE FROM orders WHERE order_id = 2;
"

```

3초 후 ClickHouse에서 `FINAL` 키워드를 사용해 논리 삭제(`is_deleted = 1`)된 행을 제외하고 최종 정합성을 조회합니다.

```
docker exec -it cdc-clickhouse clickhouse-client --user admin --password password -q \
"SELECT * FROM orders FINAL WHERE is_deleted = 0 ORDER BY order_id;"

```

## 5. Step 4: 트러블슈팅 진단 레시피 (ClickHouse 24.3 기준)

파이프라인 구축 중 데이터가 조회되지 않을 때 확인하는 시스템 진단 명령어입니다.

1. **ClickHouse Kafka 컨슈머 수신 건수 및 파싱 예외 확인:**

   ```
   docker exec -it cdc-clickhouse clickhouse-client --user admin --password password -q \
   "SELECT table, num_messages_read, exceptions.text FROM system.kafka_consumers WHERE database = 'default';"
   
   ```

   * `num_messages_read`가 증가하고 `exceptions.text`가 `[]`이면 브로커 수신은 정상입니다.

2. **실제 Kafka 메시지 원본 구조 1건 확인:**

   ```
   docker exec cdc-kafka kafka-console-consumer \
     --bootstrap-server kafka:29092 \
     --topic dbserver1.public.orders \
     --from-beginning \
     --max-messages 1
   
   ```

   * 메시지가 `{"schema":...,"payload":{...}}` 형태인지, 최상위 바로 아래에 `{"before":...,"after":...}`가 있는지 확인하여 `orders_mv`의 JSON 추출 깊이를 맞춥니다.