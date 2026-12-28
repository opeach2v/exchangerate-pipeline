# 환율 수집 파이프라인

Airflow가 월요일부터 금요일까지 3시간 간격으로 실행된다. 영업일에 조회한 환율은 Kafka를 거쳐 Spark가 일별로 집계하고 Supabase에 저장한다. 토요일과 일요일은 하루 한 번 Supabase에서 전날 환율을 이월한다.

<br>

## 로컬 실행

Docker Desktop을 켜고 프로젝트 루트의 `.env`에 환율 API 키와 Supabase 접속 정보를 넣는다.

```dotenv
EXCHANGE_RATE_API_KEY=
ECOS_API_KEY=
KOREAEXIM_API_KEY=
SUPABASE_URL=https://<project-ref>.supabase.co
SUPABASE_API_KEY=
```

`SUPABASE_API_KEY`에는 Dashboard의 Secret key(`sb_secret_...`) 또는 기존 `service_role` 키를 넣는다. Supabase Data API를 활성화하고, 기본키 `id`와 `(date, currency)` 유일 제약조건이 있는 `public.exchange_rate` 테이블을 준비한다. SQL Editor에서 서버 역할에 테이블 권한을 부여한다.

```sql
GRANT SELECT, INSERT, UPDATE ON TABLE public.exchange_rate TO service_role;
```

`airflow-init`은 `airflow-data` 볼륨의 SQLite 초기화를 마치면 종료된다. 기존 로컬 PostgreSQL 구성에서 전환할 때는 먼저 환율 테이블의 데이터를 Supabase로 옮긴다. 전환 후 Airflow 실행 이력은 SQLite에 새로 쌓이고, 이전 DB 볼륨은 보관된다.

기존 PostgreSQL 컨테이너가 실행 중이라면 `docker ps --filter label=com.docker.compose.service=postgres`에서 이름을 확인하고, 아래처럼 환율 테이블을 CSV로 내보낼 수 있다. `exchangerate`에는 기존 환율 DB 이름을 넣는다.

```bash
docker exec -i <postgres-container> psql -X -q -v ON_ERROR_STOP=1 -U airflow -d exchangerate \
  -c 'COPY public.exchange_rate TO STDOUT WITH (FORMAT CSV, HEADER true);' > exchange_rate.csv
```

```bash
docker compose up -d --build --remove-orphans
docker compose ps
```

<br>

## Airflow 확인

[http://localhost:8080](http://localhost:8080)에서 `admin`으로 로그인한다. 비밀번호는 아래 명령으로 확인한다.<br>
API 서버 컨테이너를 새로 만들었다면 다시 확인하면 된다.

```bash
docker compose exec -T airflow-api-server cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

`exchangerate-stream` DAG의 **Graph**에서 `get_exchangerate → publish_exchangerate → call_spark` 순서로 연결된 태스크를 볼 수 있다. 한국시간 기준 월요일부터 금요일까지 `00:00`부터 3시간마다, 토요일과 일요일은 `00:00`에 하루 한 번 실행한다. 바로 확인하려면 **Trigger DAG**를 눌러 수동 실행한다. Spark 작업 로그는 `docker compose logs spark-runner`에서 확인할 수 있다.

`dags/`를 컨테이너에 연결해 두었으므로 DAG 파일을 저장하면 Airflow가 다시 읽는다. 변경 내용이 바로 안 보이면 잠깐 기다렸다가 화면을 새로고침한다.

<br>

## 수집과 전송

1. [`exchange/merge_exchangerate.py`](exchange/merge_exchangerate.py)에서 exchangerate.dev의 실시간 환율을 먼저 조회한다. 빠진 통화는 한국은행 ECOS, Frankfurter, 한국수출입은행 순으로 보완한다. Frankfurter에서는 수집 날짜와 기준일이 일치하는 값만 사용한다. COP가 여전히 없으면 USD/KRW와 콜롬비아 공식 기준환율로 환산한다.
2. [`dags/exchangerate_pipeline.py`](dags/exchangerate_pipeline.py)의 수집 태스크는 환율이 한 건도 없으면 실패 처리한다. 전송 태스크는 통화별 단위를 맞춰 Kafka에 보낸 뒤 브로커의 수신 확인을 기다린다. 태스크가 실패하면 Airflow가 최대 3회 재시도한다.

토요일, 일요일, 한국 공휴일에는 전날 Supabase에 저장된 통화별 환율을 당일에 이월한다. `unit`, `rate_avg`, `last_at`은 전날 값을 그대로 쓰고 이미 저장된 행은 보존한다. 이 날은 Supabase에 직접 저장하므로 Kafka 전송과 Spark 집계를 건너뛴다. 전날 값이 빠진 통화는 실행 로그에 남는다.

<br>

## Kafka 메시지

토픽은 `exchangerate_data`다. 한 번 수집한 환율을 단위별 **UTF-8 JSON 배열 메시지**로 나눠 보낸다. 배열의 각 객체가 통화 한 건이다.

- 파티션 `0`은 `unit=1`인 환율을 받는다.
- 파티션 `1`은 `unit=100`인 환율을 받는다.

해당 단위의 환율을 하나도 수집하지 못했으면 그 파티션에는 보내지 않는다. Spark에서 집계할 때는 Kafka 레코드의 `partition` 컬럼을 위 기준으로 `unit`으로 변환해서 각 환율 행에 붙이면 된다.

```json
[
  {
    "date": "2026-12-21",
    "currency": "JPY",
    "rate": 910.0,
    "provider": "koreaexim",
    "source": "daily",
    "effective_at": "20261221",
    "krw_effective_at": null,
    "is_stale": false,
    "collected_at": "2026-12-21T12:00:02+09:00"
  }
]
```

- `rate`는 해당 파티션의 단위당 원화 금액이다. 위 예시는 파티션 `1`에 들어가는 100엔당 910원이다. [`config/currency.py`](config/currency.py) 기준으로 `JPY`, `IDR`, `VND`는 100단위, 나머지는 1단위로 보낸다.
- `date`는 한국시간 기준 수집 날짜, `collected_at`은 실제 수집 시각이다. `effective_at`은 공급자가 제공한 환율 기준일 또는 기준 시각이다.
- 컨테이너에서는 `kafka:29092`, 로컬 PC에서는 `localhost:9092`로 접속한다.

`publish_exchangerate`가 성공한 뒤 아래 명령으로 파티션 번호와 메시지 1개를 볼 수 있다.

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 \
  --topic exchangerate_data \
  --property print.partition=true \
  --from-beginning \
  --max-messages 1
```

<br>

## Spark 집계 실행

프로젝트 루트의 `.env`에 설정한 Supabase의 `public.exchange_rate`에 집계 결과를 저장한다.

```bash
docker compose run --rm --build spark-stream
```

[`spark/spark_stream.py`](spark/spark_stream.py)는 Kafka 배열을 통화별 행으로 펼치고, 파티션에서 `unit`을 가져온다. `date`, `currency`, `unit`별로 누적 평균과 마지막 수집 시각을 계산한다.

Airflow는 Kafka 전송이 성공하면 `spark-runner`에 작업을 요청하고 완료 결과를 기다린다. 위 명령은 Spark만 따로 실행할 때 쓴다. 작업은 실행 시점에 읽을 수 있는 메시지를 처리한 뒤 종료하고, 다음 실행은 `spark-state`의 체크포인트로 Kafka 오프셋과 누적 집계를 이어받는다.

<br>

## Supabase 저장 결과

`public.exchange_rate`에는 날짜와 통화 조합 `(date, currency)`마다 한 행을 둔다. Spark는 Supabase Data API의 upsert로 저장한다.

- 해당 날짜와 통화의 행이 처음 들어오면 **INSERT**한다.
- 이미 있으면 **UPDATE**로 `rate_avg`, `unit`, `last_at`을 갱신한다. 예를 들어 오늘 USD는 기존 행을 갱신하고, 내일 처음 들어온 USD는 새 행에 저장한다.

`rate_avg`는 같은 날 수집한 환율의 누적 평균이며, 테이블의 `numeric(12,2)` 컬럼에 저장할 때 소수점 둘째 자리로 반올림된다. `date`는 한국시간 기준 수집 날짜, `last_at`은 마지막 수집 시각이다.

아래는 기존 집계 결과 예시다. `unit`이 100인 JPY는 100엔당 `825.48`원, `unit`이 1인 USD는 1달러당 `1,334.38`원으로 표시된다.

![exchange_rate 테이블에 저장된 통화별 평균 환율과 마지막 수집 시각](image/추가된데이터.png)

<br>

## 과거 환율 채우기

Airflow에서 `exchangerate-backfill`을 단일 실행한다. 기본 기간인 `2026-04-01`부터 `2026-12-20`까지는 ECOS 일별 환율을 쓰고 누락된 통화만 한국수출입은행에서 보완한다. 양 끝 날짜를 포함하며 `last_at`은 원천에서 조회한 실제 시각이다.

Supabase에 없는 `(date, currency)`만 추가한다. 주말과 한국 공휴일은 날짜순으로 전날 저장값을 이월하므로 연휴도 하루씩 이어서 채운다. 평일에 두 원천 모두 값이 없거나 휴일에 전날 값이 없는 통화는 로그에 남는다.
