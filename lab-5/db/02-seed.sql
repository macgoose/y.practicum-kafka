WITH sample_users AS (
    INSERT INTO public.users (name, email)
    VALUES
        ('John Doe', 'john@example.com'),
        ('Jane Smith', 'jane@example.com'),
        ('Alice Johnson', 'alice@example.com'),
        ('Bob Brown', 'bob@example.com')
    RETURNING id, email
)
INSERT INTO public.orders (user_id, product_name, quantity)
SELECT sample_users.id, sample_orders.product_name, sample_orders.quantity
FROM (
    VALUES
        ('john@example.com', 'Product A', 2),
        ('john@example.com', 'Product B', 1),
        ('jane@example.com', 'Product C', 5),
        ('alice@example.com', 'Product D', 3),
        ('bob@example.com', 'Product E', 4)
) AS sample_orders (email, product_name, quantity)
JOIN sample_users USING (email);
