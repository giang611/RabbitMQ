"""Chương trình 2: Email (Consumer).

Cách chạy:
  python email_service.py            # Đọc từ queue riêng 'email_queue' (mặc định)
  python email_service.py --shared   # Đọc từ queue dùng chung 'shared_queue' (demo Câu 2)
"""

import argparse
import json
import pika

from config import EMAIL_QUEUE, EXCHANGE_NAME, SHARED_QUEUE, connect


def main() -> None:
    parser = argparse.ArgumentParser(description="Chương trình Email (Consumer)")
    parser.add_argument("--shared", action="store_true", help="Đọc từ queue dùng chung (demo Câu 2)")
    args = parser.parse_args()

    connection = connect()
    channel = connection.channel()
    channel.basic_qos(prefetch_count=1)

    if args.shared:
        queue_name = SHARED_QUEUE
        channel.queue_declare(queue=queue_name, durable=True)
        mode_desc = f"Queue dùng chung: {queue_name}"
    else:
        queue_name = EMAIL_QUEUE
        channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="fanout", durable=True)
        channel.queue_declare(queue=queue_name, durable=True)
        channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name)
        mode_desc = f"Queue riêng (durable): {queue_name} <- exchange '{EXCHANGE_NAME}'"

    print("==========================================")
    print("  DỊCH VỤ EMAIL (CONSUMER)                ")
    print(f"  {mode_desc}")
    print("  Đang chờ thông báo... (Ctrl+C để thoát) ")
    print("==========================================")

    def on_message(ch, method, properties, body):
        msg = json.loads(body.decode("utf-8"))
        print(
            f"[EMAIL] Đã gửi email cho SV {msg['student_id']} "
            f"(đăng ký môn {msg['course_id']}, {msg['credits']} tín chỉ) "
            f"- Mã TB: {msg['message_id']}"
        )
        # Xác nhận thủ công (manual ack) sau khi xử lý xong
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=False)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\nĐã dừng dịch vụ Email.")
    finally:
        connection.close()


if __name__ == "__main__":
    main()

