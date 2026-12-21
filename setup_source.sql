CREATE SCHEMA IF NOT EXISTS public;

CREATE TABLE stores (
  store_id   INT PRIMARY KEY,
  store_name VARCHAR(50),
  city       VARCHAR(30),
  region     VARCHAR(20)
);

CREATE TABLE products (
  product_id   INT PRIMARY KEY,
  product_name VARCHAR(50),
  category     VARCHAR(30),
  unit_price   NUMERIC(10,2)
);

CREATE TABLE orders (
  order_id    INT,
  store_id    INT,
  customer_id INT,
  order_date  DATE,
  status      VARCHAR(15)
);

CREATE TABLE order_items (
  order_id   INT,
  product_id INT,
  quantity   INT
);

INSERT INTO stores
SELECT g, 'Store-' || g,
  (ARRAY['Chennai','Bengaluru','Hyderabad','Mumbai','Delhi'])[1 + g % 5],
  (ARRAY['South','South','South','West','North'])[1 + g % 5]
FROM generate_series(1,50) g;

INSERT INTO products
SELECT g, 'Product-' || g,
  (ARRAY['Grocery','Electronics','Clothing','Home','Beauty'])[1 + g % 5],
  round((50 + random()*1950)::numeric, 2)
FROM generate_series(1,200) g;

-- 30,000 orders across the last 30 days
INSERT INTO orders
SELECT g, 1 + (random()*49)::int, 1000 + (random()*4000)::int,
  CURRENT_DATE - (random()*29)::int,
  (ARRAY['COMPLETED','COMPLETED','COMPLETED','COMPLETED','CANCELLED'])[1 + (random()*4)::int]
FROM generate_series(1,30000) g;

INSERT INTO order_items
SELECT o.order_id, 1 + (random()*199)::int, 1 + (random()*4)::int
FROM orders o, generate_series(1,3) k
WHERE random() < 0.7;

-- Dirty data on purpose
INSERT INTO orders SELECT * FROM orders WHERE order_id IN (101,102,103,104,105);  -- duplicates
UPDATE orders SET customer_id = NULL WHERE order_id % 500 = 0;                     -- nulls
