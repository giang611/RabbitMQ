"""Chương trình 3: Học phí (Consumer).

Cách chạy:
  python tuition_service.py              # Queue durable riêng, chưa chống trùng
  python tuition_service.py --dedup      # Bật chống trùng lặp theo message_id (sửa lỗi Câu 5)
  python tuition_service.py --ephemeral  # Dùng queue tạm không durable (demo mất tin ở Câu 3)
  python tuition_service.py --shared     # Đọc từ queue dùng chung (demo Câu 2)
  python tuition_service.py --reset      # Xóa dữ liệu học phí đã lưu trước khi chạy
"""

import argparse
import json
import os
import pika

from config import (
    EXCHANGE_NAME,
    PRICE_PER_CREDIT,
    SHARED_QUEUE,
    TUITION_QUEUE,
    TUITION_STATE_FILE,
    connect,
    format_vnd,
)


def load_state() -> dict:
    if not os.path.exists(TUITION_STATE_FILE):
        return {"totals": {}, "processed_ids": []}
    with open(TUITION_STATE_FILE, "r", encoding="utf-8") as f:
        try:
            data = json.load(f)
            return {
                "totals": data.get("totals", {}),
                "processed_ids": data.get("processed_ids", []),
            }
        except json.JSONDecodeError:
            return {"totals": {}, "processed_ids": []}


def save_state(state: dict) -> None:
    with open(TUITION_STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)


def main() -> None:
    parser = argparse.ArgumentParser(description="Chương trình Học phí (Consumer)")
    parser.add_argument("--dedup", action="store_true", help="Bật chống trùng lặp theo message_id (Câu 5)")
    parser.add_argument("--ephemeral", action="store_true", help="Dùng queue tạm không durable (demo mất tin Câu 3)")
    parser.add_argument("--shared", action="store_true", help="Đọc từ queue dùng chung (demo Câu 2)")
    parser.add_argument("--reset", action="store_true", help="Xóa dữ liệu học phí cũ trước khi chạy")
    args = parser.parse_args()

    if args.reset and os.path.exists(TUITION_STATE_FILE):
        os.remove(TUITION_STATE_FILE)
        print("[RESET] Đã xóa file dữ liệu học phí cũ.")

    state = load_state()
    processed_ids = set(state["processed_ids"])

    connection = connect()
    channel = connection.channel()
    channel.basic_qos(prefetch_count=1)

    if args.shared:
        queue_name = SHARED_QUEUE
        channel.queue_declare(queue=queue_name, durable=True)
        mode_desc = f"Queue dùng chung: {queue_name}"
    elif args.ephemeral:
        channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="fanout", durable=True)
        result = channel.queue_declare(queue="", exclusive=True, durable=False)
        queue_name = result.method.queue
        channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name)
        mode_desc = f"Queue TẠM (không durable, tự xóa khi tắt): {queue_name}"
    else:
        queue_name = TUITION_QUEUE
        channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="fanout", durable=True)
        channel.queue_declare(queue=queue_name, durable=True)
        channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name)
        mode_desc = f"Queue riêng (durable): {queue_name} <- exchange '{EXCHANGE_NAME}'"

    dedup_status = "BẬT (Idempotent)" if args.dedup else "TẮT"

    print("==========================================")
    print("  DỊCH VỤ HỌC PHÍ (CONSUMER)              ")
    print(f"  Đơn giá: {format_vnd(PRICE_PER_CREDIT)} / tín chỉ")
    print(f"  {mode_desc}")
    print(f"  Chống trùng message_id: {dedup_status}")
    print("  Đang chờ thông báo... (Ctrl+C để thoát) ")
    print("==========================================")

    def on_message(ch, method, properties, body):
        msg = json.loads(body.decode("utf-8"))
        msg_id = msg["message_id"]
        student_id = msg["student_id"]
        course_id = msg["course_id"]
        credits = int(msg["credits"])

        if args.dedup and msg_id in processed_ids:
            current_total = state["totals"].get(student_id, 0)
            print(
                f"[BỎ QUA] Mã TB {msg_id} đã được xử lý trước đó! "
                f"Không cộng lại cho SV {student_id}. "
                f"Tổng hiện tại: {format_vnd(current_total)}"
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return

        fee = credits * PRICE_PER_CREDIT
        state["totals"][student_id] = state["totals"].get(student_id, 0) + fee
        if args.dedup:
            processed_ids.add(msg_id)
            state["processed_ids"] = list(processed_ids)
        save_state(state)

        print(
            f"[HỌC PHÍ] SV {student_id} + môn {course_id} ({credits} TC x {format_vnd(PRICE_PER_CREDIT)} = {format_vnd(fee)}) "
            f"=> Tổng tiền: {format_vnd(state['totals'][student_id])} "
            f"- Mã TB: {msg_id}"
        )
        # Xác nhận thủ công (manual ack)
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=False)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\nĐã dừng dịch vụ Học phí.")
    finally:
        connection.close()


if __name__ == "__main__":
    main()

