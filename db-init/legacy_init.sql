CREATE TABLE orders (
  order_id SERIAL PRIMARY KEY,
  customer_id INT NOT NULL,
  amount NUMERIC(10,2) NOT NULL,
  status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

INSERT INTO orders (customer_id, amount, status)
SELECT generate_series(1,5000),
       (random()*100)::numeric(10,2),
       'PENDING';