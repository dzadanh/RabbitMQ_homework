import argparse
import json
import os
import tempfile
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import pika


HOST = "localhost"
PORT = 5672
USERNAME = "guest"
PASSWORD = "guest"
EXCHANGE = "course_registration_exchange"
EXCHANGE_TYPE = "fanout"
SHARED_QUEUE = "shared_registration_queue"
UNIT_PRICE = 500_000
PROJECT_DIR = Path(__file__).resolve().parent


def log(message):
    timestamp = datetime.now().astimezone().isoformat(timespec="seconds")
    print(f"[{timestamp}] {message}", flush=True)


def json_text(value):
    return json.dumps(value, ensure_ascii=False, indent=2)


def format_vnd(amount):
    return f"{amount:,}".replace(",", ".") + " VND"


def load_json(path, default):
    try:
        with path.open(encoding="utf-8") as file:
            return json.load(file)
    except FileNotFoundError:
        return default


def save_json(path, value):
    # Ghi vào file tạm rồi thay thế để tránh file JSON dở dang nếu bị gián đoạn.
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as file:
            temporary_path = Path(file.name)
            file.write(json_text(value) + "\n")
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary_path, path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


@contextmanager
def rabbit_connection():
    credentials = pika.PlainCredentials(USERNAME, PASSWORD)
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=HOST,
            port=PORT,
            credentials=credentials,
            heartbeat=60,
            blocked_connection_timeout=30,
        )
    )
    try:
        yield connection
    finally:
        if connection.is_open:
            connection.close()


def declare_exchange(channel):
    channel.exchange_declare(
        exchange=EXCHANGE, exchange_type=EXCHANGE_TYPE, durable=True
    )


def validate_message(message):
    if not isinstance(message, dict):
        raise ValueError("Thông báo phải là một JSON object.")
    for field in ("message_id", "student_id", "course_id"):
        value = message.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field} phải là chuỗi khác rỗng.")
    credits = message.get("credits")
    if type(credits) is not int or credits <= 0:
        raise ValueError("credits phải là số nguyên dương.")


def subscriber_parser(description):
    parser = argparse.ArgumentParser(description=description)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--shared-queue", action="store_true", help="Dùng queue chung")
    mode.add_argument("--ephemeral", action="store_true", help="Dùng queue tạm thời")
    return parser


def run_subscriber(service, queue_name, args, handler, details=""):
    """Đăng ký queue, nhận thông báo và ACK sau khi handler thành công."""
    try:
        with rabbit_connection() as connection:
            channel = connection.channel()
            declare_exchange(channel)

            if args.ephemeral:
                mode = "ephemeral"
                result = channel.queue_declare(
                    queue="", durable=False, exclusive=True, auto_delete=True
                )
            else:
                mode = "shared-queue" if args.shared_queue else "durable"
                result = channel.queue_declare(
                    queue=SHARED_QUEUE if args.shared_queue else queue_name,
                    durable=True,
                    exclusive=False,
                    auto_delete=False,
                )
                channel.basic_qos(prefetch_count=1)

            queue = result.method.queue
            channel.queue_bind(queue=queue, exchange=EXCHANGE)
            auto_ack = args.ephemeral

            def on_message(ch, method, properties, body):
                try:
                    message = json.loads(body.decode("utf-8"))
                    validate_message(message)
                except ValueError as error:
                    log(f"[{service}] Thông báo không hợp lệ - {error}")
                    if not auto_ack:
                        ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
                    return

                handler(message)
                if not auto_ack:
                    ch.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(queue=queue, on_message_callback=on_message, auto_ack=auto_ack)
            log(
                f"[{service}] Đang lắng nghe | queue={queue} | mode={mode}"
                f" | ack={'auto' if auto_ack else 'manual'}{details}"
            )
            channel.start_consuming()
    except KeyboardInterrupt:
        log(f"[{service}] Đã dừng service.")
    except (pika.exceptions.AMQPError, OSError, ValueError) as error:
        log(f"[{service}] Lỗi - {error}")
        return 1
    return 0
