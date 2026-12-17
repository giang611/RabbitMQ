"""Chương trình 4: Thời khóa biểu (Consumer).

Cách chạy:
  python schedule_service.py            # Đọc từ queue riêng 'schedule_queue' (mặc định)
  python schedule_service.py --shared   # Đọc từ queue dùng chung 'shared_queue' (demo Câu 2)
"""

import argparse
import json
from collections import defaultdict
import pika

from config import EXCHANGE_NAME, SCHEDULE_QUEUE, SHARED_QUEUE, connect


def main() -> None:
    parser = argparse.ArgumentParser(description="Chương trình Thời khóa biểu (Consumer)")
    parser.add_argument("--shared", action="store_true", help="Đọc từ queue dùng chung (demo Câu 2)")
    args = parser.parse_args()

    schedules: dict[str, list[str]] = defaultdict(list)

    connection = connect()
    channel = connection.channel()
    channel.basic_qos(prefetch_count=1)

    if args.shared:
        queue_name = SHARED_QUEUE
        channel.queue_declare(queue=queue_name, durable=True)
        mode_desc = f"Queue dùng chung: {queue_name}"
    else:
        queue_name = SCHEDULE_QUEUE
        channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="fanout", durable=True)
        channel.queue_declare(queue=queue_name, durable=True)
        channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name)
        mode_desc = f"Queue riêng (durable): {queue_name} <- exchange '{EXCHANGE_NAME}'"

    print("==========================================")
    print("  DỊCH VỤ THỜI KHÓA BIỂU (CONSUMER)       ")
    print(f"  {mode_desc}")
    print("  Đang chờ thông báo... (Ctrl+C để thoát) ")
    print("==========================================")

    def on_message(ch, method, properties, body):
        msg = json.loads(body.decode("utf-8"))
        student_id = msg["student_id"]
        course_id = msg["course_id"]
        credits = msg["credits"]

        schedules[student_id].append(f"{course_id} ({credits} TC)")
        courses_str = ", ".join(schedules[student_id])
        print(
            f"[TKB] SV {student_id} đã thêm môn {course_id}. "
            f"Danh sách môn ({len(schedules[student_id])}): [{courses_str}] "
            f"- Mã TB: {msg['message_id']}"
        )
        # Xác nhận thủ công (manual ack)
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=False)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\nĐã dừng dịch vụ Thời khóa biểu.")
    finally:
        connection.close()


if __name__ == "__main__":
    main()

