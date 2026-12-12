"""Conexiones compartidas: funciona en local (docker compose) y en la nube.

- PostgreSQL: usa DATABASE_URL si existe (Neon), si no PG_HOST/PG_DB/PG_USER/PG_PASS.
- RabbitMQ:   usa RABBIT_URL (o CLOUDAMQP_URL) si existe, si no RABBIT_HOST/USER/PASS.
"""
import os
import pika
import psycopg2


def pg_connect():
    url = os.getenv("DATABASE_URL")
    if url:
        return psycopg2.connect(url)
    return psycopg2.connect(host=os.getenv("PG_HOST", "postgres"), dbname=os.getenv("PG_DB"),
                            user=os.getenv("PG_USER"), password=os.getenv("PG_PASS"))


def rabbit_connect():
    url = os.getenv("RABBIT_URL") or os.getenv("CLOUDAMQP_URL")
    if url:
        params = pika.URLParameters(url)
        params.heartbeat = 60
        params.blocked_connection_timeout = 300
        return pika.BlockingConnection(params)
    cred = pika.PlainCredentials(os.getenv("RABBIT_USER"), os.getenv("RABBIT_PASS"))
    return pika.BlockingConnection(pika.ConnectionParameters(
        os.getenv("RABBIT_HOST", "rabbitmq"), credentials=cred, heartbeat=60))
