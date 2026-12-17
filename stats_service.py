"""Chương trình mở rộng (demo Câu 4): Thống kê sĩ số từng môn (Consumer).

Chương trình này chỉ cần tạo queue riêng 'stats_queue' và bind vào
exchange 'course_registration' sẵn có -> KHÔNG cần sửa file register.py!

Cách chạy:
  python stats_service.py
"""

import json
from collections import defaultdict
import pika

from config import EXCHANGE_NAME, STATS_QUEUE, connect


def main() -> None:
    course_students: dict[str, set[str]] = defaultdict(set)

    connection = connect()
    channel = connection.channel()
    channel.basic_qos(prefetch_count=1)

    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="fanout", durable=True)
    channel.queue_declare(queue=STATS_QUEUE, durable=True)
    channel.queue_bind(exchange=EXCHANGE_NAME, queue=STATS_QUEUE)

    print("==========================================")
    print("  DỊCH VỤ THỐNG KÊ SĨ SỐ (CONSUMER MỚI)   ")
    print(f"  Queue riêng (durable): {STATS_QUEUE} <- exchange '{EXCHANGE_NAME}'")
    print("  (Thêm mới mà KHÔNG sửa register.py!)    ")
    print("  Đang chờ thông báo... (Ctrl+C để thoát) ")
    print("==========================================")

    def on_message(ch, method, properties, body):
        msg = json.loads(body.decode("utf-8"))
        student_id = msg["student_id"]
        course_id = msg["course_id"]

        course_students[course_id].add(student_id)
        summary = ", ".join(f"{c}: {len(svs)} SV" for c, svs in sorted(course_students.items()))
        print(f"[THỐNG KÊ] Cập nhật môn {course_id} (+{student_id}) | Sĩ số: {summary} - Mã TB: {msg['message_id']}")

        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=STATS_QUEUE, on_message_callback=on_message, auto_ack=False)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\nĐã dừng dịch vụ Thống kê sĩ số.")
    finally:
        connection.close()


if __name__ == "__main__":
    main()

