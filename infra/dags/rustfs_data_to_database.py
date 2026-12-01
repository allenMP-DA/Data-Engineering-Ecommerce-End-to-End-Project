import json
import os
from datetime import datetime
import logging

import boto3
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator

from sqlalchemy import create_engine, text

logger = logging.getLogger(__name__)


# ============================================================
# CONFIGURATION
# ============================================================

MINIO_ACCESS_KEY = " "
MINIO_SECRET_KEY = " "

MINIO_ENDPOINT = "http://minio:9000"

LOCAL_DIR = "/tmp/ecommerce"

POSTGRES_CONN = "postgresql+psycopg2://airflow:airflow@postgres:5432/ecommerce_db"

topic_to_bucket = {
    "ecommerce-products": "ecommerce-products",
    "ecommerce-carts": "ecommerce-carts",
    "ecommerce-users": "ecommerce-users",
}


# ============================================================
# SHARED SQL EXECUTOR
# ============================================================


def execute_silver_query(query, success_message):

    engine = create_engine(POSTGRES_CONN)

    try:
        with engine.begin() as conn:
            conn.execute(text(query))

        logger.info(success_message)

    finally:
        engine.dispose()


# ============================================================
# 1. EXTRACT: RUSTFS BRONZE
# ============================================================


def extract_from_rustfs():

    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    local_files = []

    for topic, bucket in topic_to_bucket.items():
        local_dir = os.path.join(LOCAL_DIR, topic)
        os.makedirs(local_dir, exist_ok=True)

        prefix = f"bronze/{bucket}/"

        paginator = s3.get_paginator("list_objects_v2")

        pages = paginator.paginate(
            Bucket=bucket,
            Prefix=prefix,
        )

        for page in pages:
            for obj in page.get("Contents", []):
                key = obj["Key"]

                if not key.endswith(".json"):
                    continue

                local_file = os.path.join(
                    local_dir,
                    os.path.basename(key),
                )

                s3.download_file(
                    bucket,
                    key,
                    local_file,
                )

                local_files.append(local_file)

                logger.info(f"Bucket: {bucket}")
                logger.info(f"Object: {key}")
                logger.info(f"Local file: {local_file}")

    logger.info(f"Total extracted files: {len(local_files)}")

    return local_files


# ============================================================
# 2. TRANSFORM: BRONZE JSON INTO DATASETS
# ============================================================


def transform_ecommerce_data(ti):

    files = ti.xcom_pull(task_ids="extract_ecommerce") or []

    products = []
    product_reviews = []

    carts = []
    cart_items = []

    users = []
    user_addresses = []

    for file in files:
        with open(file, "r", encoding="utf-8") as f:
            data = json.load(f)

        topic = os.path.basename(os.path.dirname(file))

        logger.info(f"Processing topic: {topic}")
        logger.info(f"File: {file}")

        # ====================================================
        # PRODUCTS
        # ====================================================

        if topic == "ecommerce-products":
            product_records = (
                data.get("products", [])
                if isinstance(data, dict) and "products" in data
                else data
            )

            if isinstance(product_records, dict):
                product_records = [product_records]

            for product in product_records:
                product_id = product.get("id")

                if product_id is None:
                    continue

                products.append(
                    {
                        "product_id": product_id,
                        "title": product.get("title"),
                        "description": product.get("description"),
                        "category": product.get("category"),
                        "price": product.get("price"),
                        "discount_percentage": product.get("discountPercentage"),
                        "rating": product.get("rating"),
                        "stock": product.get("stock"),
                        "brand": product.get("brand"),
                        "sku": product.get("sku"),
                        "availability_status": product.get("availabilityStatus"),
                    }
                )

                # Extract product reviews

                for review in product.get("reviews", []):
                    product_reviews.append(
                        {
                            "product_id": product_id,
                            "review_rating": review.get("rating"),
                            "review_date": review.get("date"),
                            "reviewer_name": review.get("reviewerName"),
                            "reviewer_email": review.get("reviewerEmail"),
                            "comment": review.get("comment"),
                        }
                    )

        # ====================================================
        # CARTS
        # ====================================================

        elif topic == "ecommerce-carts":
            cart_records = (
                data.get("carts", [])
                if isinstance(data, dict) and "carts" in data
                else data
            )

            if isinstance(cart_records, dict):
                cart_records = [cart_records]

            for cart in cart_records:
                cart_id = cart.get("id")

                if cart_id is None:
                    continue

                carts.append(
                    {
                        "cart_id": cart_id,
                        "user_id": cart.get("userId"),
                        "cart_total": cart.get("total"),
                        "cart_discounted_total": cart.get("discountedTotal"),
                        "total_products": cart.get("totalProducts"),
                        "total_quantity": cart.get("totalQuantity"),
                    }
                )

                for product in cart.get("products", []):
                    cart_items.append(
                        {
                            "cart_id": cart_id,
                            "product_id": product.get("id"),
                            "title": product.get("title"),
                            "price": product.get("price"),
                            "quantity": product.get("quantity"),
                            "total": product.get("total"),
                            "discount_percentage": product.get("discountPercentage"),
                            "discounted_total": product.get("discountedTotal"),
                            "thumbnail": product.get("thumbnail"),
                        }
                    )

        # ====================================================
        # USERS
        # ====================================================

        elif topic == "ecommerce-users":
            user_records = (
                data.get("users", [])
                if isinstance(data, dict) and "users" in data
                else data
            )

            if isinstance(user_records, dict):
                user_records = [user_records]

            for user in user_records:
                user_id = user.get("id")

                if user_id is None:
                    continue

                address = user.get("address") or {}
                coordinates = address.get("coordinates") or {}

                users.append(
                    {
                        "user_id": user_id,
                        "first_name": user.get("firstName"),
                        "last_name": user.get("lastName"),
                        "maiden_name": user.get("maidenName"),
                        "age": user.get("age"),
                        "gender": user.get("gender"),
                        "email": user.get("email"),
                        "phone": user.get("phone"),
                        "username": user.get("username"),
                        "birth_date": user.get("birthDate"),
                    }
                )

                user_addresses.append(
                    {
                        "user_id": user_id,
                        "address": address.get("address"),
                        "city": address.get("city"),
                        "state": address.get("state"),
                        "state_code": address.get("stateCode"),
                        "postal_code": address.get("postalCode"),
                        "latitude": coordinates.get("lat"),
                        "longitude": coordinates.get("lng"),
                        "country": address.get("country"),
                    }
                )

    # ========================================================
    # TRANSFORMATION SUMMARY
    # ========================================================

    transformed_data = {
        "products": products,
        "product_reviews": product_reviews,
        "carts": carts,
        "cart_items": cart_items,
        "users": users,
        "user_addresses": user_addresses,
    }

    logger.info("TRANSFORMATION SUMMARY")

    for dataset_name, records in transformed_data.items():
        logger.info(f"{dataset_name}: {len(records)} records")

    if not any(transformed_data.values()):
        raise ValueError(
            "Transformation produced zero records. "
            "Check extracted files and topic names."
        )

    return transformed_data


# ============================================================
# 3. LOAD: POSTGRESQL RAW TABLES
# ============================================================


def load_ecommerce_data(ti):

    records = ti.xcom_pull(task_ids="transform_ecommerce")

    if not records:
        raise ValueError("No records received from transform_ecommerce")

    engine = create_engine(POSTGRES_CONN)

    tables = {
        "products": "products",
        "product_reviews": "product_reviews",
        "carts": "carts",
        "cart_items": "cart_items",
        "users": "users",
        "user_addresses": "user_addresses",
    }

    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE SCHEMA IF NOT EXISTS raw"))

        for key, table_name in tables.items():
            dataset = records.get(key, [])

            if not dataset:
                logger.warning(f"No records found for {key}")
                continue

            df = pd.DataFrame(dataset)

            logger.info(f"Loading raw.{table_name}")
            logger.info(f"Record count: {len(df)}")

            df.to_sql(
                name=table_name,
                schema="raw",
                con=engine,
                if_exists="replace",
                index=False,
            )

            logger.info(f"Loaded raw.{table_name}")

    finally:
        engine.dispose()


# ============================================================
# 4. CREATE SILVER SCHEMA AND TABLES
# ============================================================


def create_silver_tables():

    engine = create_engine(POSTGRES_CONN)

    statements = [
        "CREATE SCHEMA IF NOT EXISTS silver",
        """
        CREATE TABLE IF NOT EXISTS silver.products (
            product_id BIGINT PRIMARY KEY,
            title TEXT,
            description TEXT,
            category TEXT,
            price NUMERIC,
            discount_percentage NUMERIC,
            rating NUMERIC,
            stock INTEGER,
            brand TEXT,
            sku TEXT,
            availability_status TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS silver.products_reviews (
            review_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            product_id BIGINT,
            review_rating NUMERIC,
            review_date TIMESTAMP,
            reviewer_name TEXT,
            reviewer_email TEXT,
            comment TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS silver.carts (
            cart_id BIGINT PRIMARY KEY,
            user_id BIGINT,
            cart_total NUMERIC,
            cart_discounted_total NUMERIC,
            total_products INTEGER,
            total_quantity INTEGER
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS silver.carts_items (
            cart_item_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            cart_id BIGINT,
            product_id BIGINT,
            title TEXT,
            price NUMERIC,
            quantity INTEGER,
            total NUMERIC,
            discount_percentage NUMERIC,
            discounted_total NUMERIC,
            thumbnail TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS silver.users (
            user_id BIGINT PRIMARY KEY,
            first_name TEXT,
            last_name TEXT,
            maiden_name TEXT,
            age INTEGER,
            gender TEXT,
            email TEXT,
            phone TEXT,
            username TEXT,
            birth_date DATE
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS silver.users_address (
            user_id BIGINT PRIMARY KEY,
            address TEXT,
            city TEXT,
            state TEXT,
            state_code TEXT,
            postal_code TEXT,
            latitude NUMERIC,
            longitude NUMERIC,
            country TEXT
        )
        """,
    ]

    try:
        with engine.begin() as conn:
            for statement in statements:
                conn.execute(text(statement))

        logger.info("Silver schema and tables are ready")

    finally:
        engine.dispose()


# ============================================================
# 5. LOAD SILVER PRODUCTS
# ============================================================


def load_silver_products():

    query = """

        INSERT INTO silver.products (
            product_id,
            title,
            description,
            category,
            price,
            discount_percentage,
            rating,
            stock,
            brand,
            sku,
            availability_status
        )

        SELECT DISTINCT ON (product_id)
            product_id,
            title,
            description,
            category,
            price,
            discount_percentage,
            rating,
            stock,
            brand,
            sku,
            availability_status

        FROM raw.products

        WHERE product_id IS NOT NULL

        ORDER BY product_id

        ON CONFLICT (product_id)

        DO UPDATE SET
            title = EXCLUDED.title,
            description = EXCLUDED.description,
            category = EXCLUDED.category,
            price = EXCLUDED.price,
            discount_percentage = EXCLUDED.discount_percentage,
            rating = EXCLUDED.rating,
            stock = EXCLUDED.stock,
            brand = EXCLUDED.brand,
            sku = EXCLUDED.sku,
            availability_status = EXCLUDED.availability_status

    """

    execute_silver_query(
        query,
        "Silver products loaded successfully",
    )


# ============================================================
# 6. LOAD SILVER PRODUCT REVIEWS
# ============================================================


def load_silver_products_reviews():

    query = """

        TRUNCATE TABLE silver.products_reviews
        RESTART IDENTITY;

        INSERT INTO silver.products_reviews (
            product_id,
            review_rating,
            review_date,
            reviewer_name,
            reviewer_email,
            comment
        )

        SELECT
            product_id,
            review_rating,
            NULLIF(review_date, '')::TIMESTAMP,
            reviewer_name,
            reviewer_email,
            comment

        FROM raw.product_reviews

        WHERE product_id IS NOT NULL

    """

    execute_silver_query(
        query,
        "Silver product reviews loaded successfully",
    )


# ============================================================
# 7. LOAD SILVER CARTS
# ============================================================


def load_silver_carts():

    query = """

        INSERT INTO silver.carts (
            cart_id,
            user_id,
            cart_total,
            cart_discounted_total,
            total_products,
            total_quantity
        )

        SELECT DISTINCT ON (cart_id)
            cart_id,
            user_id,
            cart_total,
            cart_discounted_total,
            total_products,
            total_quantity

        FROM raw.carts

        WHERE cart_id IS NOT NULL

        ORDER BY cart_id

        ON CONFLICT (cart_id)

        DO UPDATE SET
            user_id = EXCLUDED.user_id,
            cart_total = EXCLUDED.cart_total,
            cart_discounted_total = EXCLUDED.cart_discounted_total,
            total_products = EXCLUDED.total_products,
            total_quantity = EXCLUDED.total_quantity

    """

    execute_silver_query(
        query,
        "Silver carts loaded successfully",
    )


# ============================================================
# 8. LOAD SILVER CART ITEMS
# ============================================================


def load_silver_carts_items():

    query = """
        TRUNCATE TABLE silver.carts_items;

        INSERT INTO silver.carts_items (
            cart_id,
            product_id,
            title,
            price,
            quantity,
            total,
            discount_percentage,
            discounted_total,
            thumbnail
        )
        SELECT DISTINCT ON (cart_id, product_id)
            cart_id,
            product_id,
            title,
            price,
            quantity,
            total,
            discount_percentage,
            discounted_total,
            thumbnail
        FROM raw.cart_items
        WHERE cart_id IS NOT NULL
          AND product_id IS NOT NULL
        ORDER BY cart_id, product_id
    """

    execute_silver_query(
        query,
        "Silver cart items loaded successfully",
    )


# ============================================================
# 9. LOAD SILVER USERS
# ============================================================


def load_silver_users():

    query = """

        INSERT INTO silver.users (
            user_id,
            first_name,
            last_name,
            maiden_name,
            age,
            gender,
            email,
            phone,
            username,
            birth_date
        )

        SELECT DISTINCT ON (user_id)
            user_id,
            first_name,
            last_name,
            maiden_name,
            age,
            gender,
            email,
            phone,
            username,
            NULLIF(birth_date, '')::DATE

        FROM raw.users

        WHERE user_id IS NOT NULL

        ORDER BY user_id

        ON CONFLICT (user_id)

        DO UPDATE SET
            first_name = EXCLUDED.first_name,
            last_name = EXCLUDED.last_name,
            maiden_name = EXCLUDED.maiden_name,
            age = EXCLUDED.age,
            gender = EXCLUDED.gender,
            email = EXCLUDED.email,
            phone = EXCLUDED.phone,
            username = EXCLUDED.username,
            birth_date = EXCLUDED.birth_date

    """

    execute_silver_query(
        query,
        "Silver users loaded successfully",
    )


# ============================================================
# 10. LOAD SILVER USER ADDRESSES
# ============================================================


def load_silver_users_address():

    query = """

        INSERT INTO silver.users_address (
            user_id,
            address,
            city,
            state,
            state_code,
            postal_code,
            latitude,
            longitude,
            country
        )

        SELECT DISTINCT ON (user_id)
            user_id,
            address,
            city,
            state,
            state_code,
            postal_code,
            latitude,
            longitude,
            country

        FROM raw.user_addresses

        WHERE user_id IS NOT NULL

        ORDER BY user_id

        ON CONFLICT (user_id)

        DO UPDATE SET
            address = EXCLUDED.address,
            city = EXCLUDED.city,
            state = EXCLUDED.state,
            state_code = EXCLUDED.state_code,
            postal_code = EXCLUDED.postal_code,
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            country = EXCLUDED.country

    """

    execute_silver_query(
        query,
        "Silver user addresses loaded successfully",
    )


# ============================================================
# 11. CREATE GOLD DIMENSION AND FACT TABLES
# ============================================================


def create_gold_tables():

    engine = create_engine(POSTGRES_CONN)

    statements = [
        "CREATE SCHEMA IF NOT EXISTS gold",
        # ----------------------------------------
        # DIMENSION: PRODUCT
        # ----------------------------------------
        """
        CREATE TABLE IF NOT EXISTS gold.dim_product (
            product_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            product_id BIGINT UNIQUE NOT NULL,
            title TEXT,
            category TEXT,
            brand TEXT,
            price NUMERIC,
            discount_percentage NUMERIC,
            rating NUMERIC,
            stock INTEGER,
            availability_status TEXT
        )
        """,
        # ----------------------------------------
        # DIMENSION: CUSTOMER
        # ----------------------------------------
        """
        CREATE TABLE IF NOT EXISTS gold.dim_customer (
            customer_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            user_id BIGINT UNIQUE NOT NULL,
            full_name TEXT,
            age INTEGER,
            gender TEXT,
            email TEXT,
            city TEXT,
            state TEXT,
            country TEXT
        )
        """,
        # ----------------------------------------
        # FACT: CART ITEMS
        # ----------------------------------------
        """
        CREATE TABLE IF NOT EXISTS gold.fact_cart_items (
            fact_cart_item_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            cart_id BIGINT NOT NULL,
            customer_key BIGINT,
            product_key BIGINT,
            quantity INTEGER,
            unit_price NUMERIC,
            item_total NUMERIC,
            discount_percentage NUMERIC,
            discounted_total NUMERIC
        )
        """,
        # ----------------------------------------
        # FACT: PRODUCT REVIEWS
        # ----------------------------------------
        """
        CREATE TABLE IF NOT EXISTS gold.fact_product_reviews (
            fact_review_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            review_id BIGINT,
            product_key BIGINT,
            review_rating NUMERIC,
            review_date TIMESTAMP,
            reviewer_name TEXT,
            reviewer_email TEXT,
            comment TEXT
        )
        """,
    ]

    try:
        with engine.begin() as conn:
            for statement in statements:
                conn.execute(text(statement))

        logger.info("Gold dimension and fact tables are ready")

    finally:
        engine.dispose()


# ============================================================
# 12. LOAD GOLD PRODUCT DIMENSION
# ============================================================


def load_gold_dim_products():

    query = """

        INSERT INTO gold.dim_product (
            product_id,
            title,
            category,
            brand,
            price,
            discount_percentage,
            rating,
            stock,
            availability_status
        )

        SELECT DISTINCT ON (product_id)
            product_id,
            title,
            category,
            brand,
            price,
            discount_percentage,
            rating,
            stock,
            availability_status

        FROM silver.products

        WHERE product_id IS NOT NULL

        ORDER BY product_id

        ON CONFLICT (product_id)

        DO UPDATE SET
            title = EXCLUDED.title,
            category = EXCLUDED.category,
            brand = EXCLUDED.brand,
            price = EXCLUDED.price,
            discount_percentage = EXCLUDED.discount_percentage,
            rating = EXCLUDED.rating,
            stock = EXCLUDED.stock,
            availability_status = EXCLUDED.availability_status

    """

    execute_silver_query(
        query,
        "Gold product dimension loaded successfully",
    )


# ============================================================
# 13. LOAD GOLD CUSTOMER DIMENSION
# ============================================================


def load_gold_dim_customers():

    query = """

        INSERT INTO gold.dim_customer (
            user_id,
            full_name,
            age,
            gender,
            email,
            city,
            state,
            country
        )

        SELECT
            u.user_id,

            TRIM(
                CONCAT_WS(
                    ' ',
                    u.first_name,
                    u.last_name
                )
            ) AS full_name,

            u.age,
            u.gender,
            u.email,
            a.city,
            a.state,
            a.country

        FROM silver.users AS u

        LEFT JOIN silver.users_address AS a
            ON u.user_id = a.user_id

        WHERE u.user_id IS NOT NULL

        ON CONFLICT (user_id)

        DO UPDATE SET
            full_name = EXCLUDED.full_name,
            age = EXCLUDED.age,
            gender = EXCLUDED.gender,
            email = EXCLUDED.email,
            city = EXCLUDED.city,
            state = EXCLUDED.state,
            country = EXCLUDED.country

    """

    execute_silver_query(
        query,
        "Gold customer dimension loaded successfully",
    )


# ============================================================
# 14. LOAD GOLD CART-ITEM FACT TABLE
# ============================================================


def load_gold_fact_cart_items():

    engine = create_engine(POSTGRES_CONN)

    query = """

        INSERT INTO gold.fact_cart_items (
            cart_id,
            customer_key,
            product_key,
            quantity,
            unit_price,
            item_total,
            discount_percentage,
            discounted_total
        )

        SELECT
            ci.cart_id,
            dc.customer_key,
            dp.product_key,
            ci.quantity,
            ci.price AS unit_price,
            ci.total AS item_total,
            ci.discount_percentage,
            ci.discounted_total

        FROM silver.carts_items AS ci

        LEFT JOIN silver.carts AS c
            ON ci.cart_id = c.cart_id

        LEFT JOIN gold.dim_customer AS dc
            ON c.user_id = dc.user_id

        LEFT JOIN gold.dim_product AS dp
            ON ci.product_id = dp.product_id

        WHERE ci.cart_id IS NOT NULL

    """

    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    """
                    TRUNCATE TABLE
                    gold.fact_cart_items
                    RESTART IDENTITY
                    """
                )
            )

            conn.execute(text(query))

        logger.info("Gold cart-item fact table loaded successfully")

    finally:
        engine.dispose()


# ============================================================
# 15. LOAD GOLD PRODUCT REVIEWS FACT TABLE
# ============================================================


def load_gold_fact_product_reviews():

    engine = create_engine(POSTGRES_CONN)

    query = """

        INSERT INTO gold.fact_product_reviews (
            review_id,
            product_key,
            review_rating,
            review_date,
            reviewer_name,
            reviewer_email,
            comment
        )

        SELECT
            r.review_id,
            dp.product_key,
            r.review_rating,
            r.review_date,
            r.reviewer_name,
            r.reviewer_email,
            r.comment

        FROM silver.products_reviews AS r

        LEFT JOIN gold.dim_product AS dp
            ON r.product_id = dp.product_id

        WHERE r.product_id IS NOT NULL

    """

    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    """
                    TRUNCATE TABLE
                    gold.fact_product_reviews
                    RESTART IDENTITY
                    """
                )
            )

            conn.execute(text(query))

        logger.info("Gold product reviews fact table loaded successfully")

    finally:
        engine.dispose()


# ============================================================
# 16. DEFINE AIRFLOW DAG
# ============================================================

with DAG(
    dag_id="ecommerce_data_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="*/1 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=[
        "ecommerce",
        "etl",
        "rustfs",
        "postgresql",
    ],
) as dag:
    # ----------------------------------------
    # EXTRACT
    # ----------------------------------------

    extract_ecommerce = PythonOperator(
        task_id="extract_ecommerce",
        python_callable=extract_from_rustfs,
    )

    # ----------------------------------------
    # TRANSFORM
    # ----------------------------------------

    transform_ecommerce_task = PythonOperator(
        task_id="transform_ecommerce",
        python_callable=transform_ecommerce_data,
    )

    # ----------------------------------------
    # LOAD RAW
    # ----------------------------------------

    load_ecommerce_task = PythonOperator(
        task_id="load_ecommerce",
        python_callable=load_ecommerce_data,
    )

    # ----------------------------------------
    # CREATE SILVER
    # ----------------------------------------

    create_silver_tables_task = PythonOperator(
        task_id="create_silver_tables",
        python_callable=create_silver_tables,
    )

    # ----------------------------------------
    # LOAD SILVER
    # ----------------------------------------

    load_silver_products_task = PythonOperator(
        task_id="load_silver_products",
        python_callable=load_silver_products,
    )

    load_silver_products_reviews_task = PythonOperator(
        task_id="load_silver_products_reviews",
        python_callable=load_silver_products_reviews,
    )

    load_silver_carts_task = PythonOperator(
        task_id="load_silver_carts",
        python_callable=load_silver_carts,
    )

    load_silver_carts_items_task = PythonOperator(
        task_id="load_silver_carts_items",
        python_callable=load_silver_carts_items,
    )

    load_silver_users_task = PythonOperator(
        task_id="load_silver_users",
        python_callable=load_silver_users,
    )

    load_silver_users_address_task = PythonOperator(
        task_id="load_silver_users_address",
        python_callable=load_silver_users_address,
    )

    # ----------------------------------------
    # CREATE GOLD
    # ----------------------------------------

    create_gold_tables_task = PythonOperator(
        task_id="create_gold_tables",
        python_callable=create_gold_tables,
    )

    # ----------------------------------------
    # LOAD GOLD DIMENSIONS
    # ----------------------------------------

    load_gold_dim_products_task = PythonOperator(
        task_id="load_gold_dim_products",
        python_callable=load_gold_dim_products,
    )

    load_gold_dim_customers_task = PythonOperator(
        task_id="load_gold_dim_customers",
        python_callable=load_gold_dim_customers,
    )

    # ----------------------------------------
    # LOAD GOLD FACTS
    # ----------------------------------------

    load_gold_fact_cart_items_task = PythonOperator(
        task_id="load_gold_fact_cart_items",
        python_callable=load_gold_fact_cart_items,
    )

    load_gold_fact_product_reviews_task = PythonOperator(
        task_id="load_gold_fact_product_reviews",
        python_callable=load_gold_fact_product_reviews,
    )

    # ========================================================
    # DAG DEPENDENCIES
    # ========================================================

    # BRONZE -> RAW

    (extract_ecommerce >> transform_ecommerce_task >> load_ecommerce_task)

    # RAW -> SILVER

    load_ecommerce_task >> create_silver_tables_task

    create_silver_tables_task >> [
        load_silver_products_task,
        load_silver_products_reviews_task,
        load_silver_carts_task,
        load_silver_carts_items_task,
        load_silver_users_task,
        load_silver_users_address_task,
    ]

    # SILVER -> GOLD

    [
        load_silver_products_task,
        load_silver_products_reviews_task,
        load_silver_carts_task,
        load_silver_carts_items_task,
        load_silver_users_task,
        load_silver_users_address_task,
    ] >> create_gold_tables_task

    # GOLD DIMENSIONS

    create_gold_tables_task >> [
        load_gold_dim_products_task,
        load_gold_dim_customers_task,
    ]

    # GOLD CART ITEMS FACT

    [
        load_gold_dim_products_task,
        load_gold_dim_customers_task,
        load_silver_carts_task,
        load_silver_carts_items_task,
    ] >> load_gold_fact_cart_items_task

    # GOLD PRODUCT REVIEWS FACT

    [
        load_gold_dim_products_task,
        load_silver_products_reviews_task,
    ] >> load_gold_fact_product_reviews_task
