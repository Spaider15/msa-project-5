-- Тестовые данные маркетинга: пользователи, заказы, платежи.
-- Объём заказов ~1 000 000 строк, как в требованиях к одному запуску пайплайна.

CREATE TABLE users (
    user_id     BIGINT PRIMARY KEY,
    full_name   TEXT        NOT NULL,
    city        TEXT        NOT NULL,
    segment     TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE orders (
    order_id    BIGINT PRIMARY KEY,
    user_id     BIGINT      NOT NULL REFERENCES users (user_id),
    amount      NUMERIC(12, 2) NOT NULL,
    status      TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE payments (
    payment_id  BIGINT PRIMARY KEY,
    order_id    BIGINT      NOT NULL REFERENCES orders (order_id),
    method      TEXT        NOT NULL,
    status      TEXT        NOT NULL,   -- paid / failed / refunded
    paid_at     TIMESTAMPTZ
);

INSERT INTO users
SELECT g,
       'User ' || g,
       (ARRAY['Алматы', 'Астана', 'Шымкент', 'Караганда', 'Актобе'])[1 + g % 5],
       (ARRAY['new', 'regular', 'vip'])[1 + g % 3],
       now() - (g % 720) * interval '1 day'
FROM generate_series(1, 50000) AS g;

INSERT INTO orders
SELECT g,
       1 + (g::bigint * 7919) % 50000,
       round((500 + random() * 49500)::numeric, 2),
       (ARRAY['created', 'paid', 'shipped', 'delivered', 'cancelled'])[1 + g % 5],
       now() - (g % 30) * interval '1 day' - (g % 86400) * interval '1 second'
FROM generate_series(1, 1000000) AS g;

INSERT INTO payments
SELECT g,
       g,
       (ARRAY['card', 'kaspi', 'cash'])[1 + g % 3],
       CASE WHEN g % 25 = 0 THEN 'failed'
            WHEN g % 40 = 0 THEN 'refunded'
            ELSE 'paid' END,
       now() - (g % 30) * interval '1 day'
FROM generate_series(1, 1000000) AS g;

CREATE INDEX ON orders (user_id);
CREATE INDEX ON payments (order_id);
ANALYZE;
