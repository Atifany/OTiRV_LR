-- Приёмник результатов обработки (PostgreSQL).
--
-- processed_events.event_id — PRIMARY KEY. Именно он позволяет точно посчитать
-- число уникальных обработанных событий и гарантирует отсутствие дублей при
-- повторной доставке (INSERT ... ON CONFLICT DO NOTHING).
--
-- sensor_aggregates — агрегаты по бакетам ВРЕМЕНИ СОБЫТИЯ (event-time), а не по
-- времени обработки. Бакет — фиксированное окно (по умолчанию 5 с), выровненное
-- по сетке epoch. Это ключевое решение: бакет определяется только полем ts
-- события, поэтому поздние данные (backlog после простоя процессора) «доливаются»
-- в свой исторический бакет, а не теряются. Пересчёт бакета — чистая функция от
-- processed_events, поэтому upsert идемпотентен.

CREATE TABLE IF NOT EXISTS processed_events (
    event_id        uuid        PRIMARY KEY,
    sensor_id       text        NOT NULL,
    seq             bigint      NOT NULL,
    event_ts        timestamptz NOT NULL,
    value           double precision NOT NULL,
    kafka_partition integer     NOT NULL,
    kafka_offset    bigint      NOT NULL,
    processed_at    timestamptz NOT NULL DEFAULT now()
);

-- Выборки по датчику и времени (пересчёт бакетов агрегатов).
CREATE INDEX IF NOT EXISTS processed_events_sensor_ts_idx
    ON processed_events (sensor_id, event_ts);

CREATE TABLE IF NOT EXISTS sensor_aggregates (
    sensor_id    text        NOT NULL,
    bucket_start timestamptz NOT NULL,
    bucket_end   timestamptz NOT NULL,
    samples      bigint      NOT NULL,
    mean         double precision NOT NULL,
    min_value    double precision NOT NULL,
    max_value    double precision NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    -- Первичный ключ по (датчик, начало бакета): повторный пересчёт того же
    -- бакета обновляет строку, а не создаёт новую.
    PRIMARY KEY (sensor_id, bucket_start)
);

CREATE INDEX IF NOT EXISTS sensor_aggregates_bucket_idx
    ON sensor_aggregates (bucket_start);

-- Скользящее окно 30 с поверх бакетов: бизнес-требование «окно 30 секунд»
-- сохраняется, но материализуется оно из шести бакетов по 5 с. Среднее считается
-- взвешенным по числу событий, иначе бакеты с разным samples исказили бы итог.
CREATE OR REPLACE VIEW sensor_window_30s AS
SELECT sensor_id,
       sum(samples)                                  AS samples,
       sum(mean * samples) / nullif(sum(samples), 0) AS mean,
       min(min_value)                                AS min_value,
       max(max_value)                                AS max_value,
       min(bucket_start)                             AS window_start,
       max(bucket_end)                               AS window_end
FROM sensor_aggregates
WHERE bucket_end > now() - interval '30 seconds'
GROUP BY sensor_id;
