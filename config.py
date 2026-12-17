import json
import os
import sys
import pika

# Đảm bảo in tiếng Việt không bị lỗi trên Windows terminal
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")

# Exchange kiểu fanout để phát thông báo tới tất cả queue đã bind
EXCHANGE_NAME = "course_registration"

# Queue riêng cho từng chương trình (Pub/Sub)
EMAIL_QUEUE = "email_queue"
TUITION_QUEUE = "tuition_queue"
SCHEDULE_QUEUE = "schedule_queue"
STATS_QUEUE = "stats_queue"

# Queue dùng chung (chỉ dùng để demo Câu 2: Competing Consumers)
SHARED_QUEUE = "shared_queue"

# Đơn giá mỗi tín chỉ (VNĐ)
PRICE_PER_CREDIT = 500_000

# File lưu lịch sử thông báo đã gửi (để gửi lại ở Câu 5)
SENT_HISTORY_FILE = os.path.join(os.path.dirname(__file__), "sent_messages.json")
TUITION_STATE_FILE = os.path.join(os.path.dirname(__file__), "tuition_state.json")


def connect():
    """Tạo kết nối tới RabbitMQ server."""
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    params = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=600,
    )
    return pika.BlockingConnection(params)


def format_vnd(amount: int) -> str:
    """Định dạng số tiền VNĐ dễ đọc."""
    return f"{amount:,.0f} VNĐ".replace(",", ".")

