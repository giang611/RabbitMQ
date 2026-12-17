"""Chương trình 1: Đăng ký môn học (Producer).

Cách chạy:
  python register.py                       # Chế độ mặc định (gửi qua fanout exchange)
  python register.py --shared              # Chế độ test Câu 2 (gửi vào 1 queue dùng chung)
  python register.py --send SV001 IT101 3  # Gửi nhanh 1 môn từ dòng lệnh
  python register.py --resend MSG-XXXX     # Gửi lại 1 thông báo cũ theo mã
  python register.py --send-sample-5       # Gửi nhanh 5 môn mẫu (tiện test Câu 3)
"""

import argparse
import json
import os
import uuid
import pika

from config import (
    EXCHANGE_NAME,
    SENT_HISTORY_FILE,
    SHARED_QUEUE,
    connect,
)


def load_history() -> list[dict]:
    if not os.path.exists(SENT_HISTORY_FILE):
        return []
    with open(SENT_HISTORY_FILE, "r", encoding="utf-8") as f:
        try:
            return json.load(f)
        except json.JSONDecodeError:
            return []


def save_history(history: list[dict]) -> None:
    with open(SENT_HISTORY_FILE, "w", encoding="utf-8") as f:
        json.dump(history, f, ensure_ascii=False, indent=2)


def publish_message(msg: dict, shared_mode: bool = False) -> None:
    """Gửi thông báo lên RabbitMQ với chế độ persistent (delivery_mode=2)."""
    connection = connect()
    try:
        channel = connection.channel()
        body = json.dumps(msg, ensure_ascii=False).encode("utf-8")
        properties = pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,  # Lưu message ra đĩa
            content_type="application/json",
            message_id=msg["message_id"],
        )

        if shared_mode:
            channel.queue_declare(queue=SHARED_QUEUE, durable=True)
            channel.basic_publish(
                exchange="",
                routing_key=SHARED_QUEUE,
                body=body,
                properties=properties,
            )
            target = f"queue dùng chung '{SHARED_QUEUE}'"
        else:
            channel.exchange_declare(
                exchange=EXCHANGE_NAME,
                exchange_type="fanout",
                durable=True,
            )
            channel.basic_publish(
                exchange=EXCHANGE_NAME,
                routing_key="",
                body=body,
                properties=properties,
            )
            target = f"exchange '{EXCHANGE_NAME}' (fanout)"

        print(f"[ĐÃ GỬI -> {target}] {msg}")
    finally:
        connection.close()


def create_and_send(student_id: str, course_id: str, credits: int, shared_mode: bool) -> dict:
    msg = {
        "message_id": f"MSG-{uuid.uuid4().hex[:6].upper()}",
        "student_id": student_id.strip().upper(),
        "course_id": course_id.strip().upper(),
        "credits": int(credits),
    }
    publish_message(msg, shared_mode=shared_mode)
    history = load_history()
    history.append(msg)
    save_history(history)
    return msg


def send_sample_5(shared_mode: bool, student_id: str = "SV001") -> None:
    samples = [
        ("IT101", 3),
        ("IT102", 4),
        ("IT103", 3),
        ("IT104", 2),
        ("IT105", 3),
    ]
    for course_id, credits in samples:
        create_and_send(student_id, course_id, credits, shared_mode)


def print_history(history: list[dict]) -> None:
    if not history:
        print("Chưa có thông báo nào trong lịch sử.")
        return
    print("\n--- LỊCH SỬ THÔNG BÁO ĐÃ GỬI ---")
    for idx, m in enumerate(history, start=1):
        print(
            f"  {idx}. [{m['message_id']}] SV: {m['student_id']} | "
            f"Môn: {m['course_id']} | {m['credits']} tín chỉ"
        )
    print("--------------------------------")


def interactive_menu(shared_mode: bool) -> None:
    mode_label = f"SHARED QUEUE ({SHARED_QUEUE})" if shared_mode else f"FANOUT EXCHANGE ({EXCHANGE_NAME})"
    print("==========================================")
    print("  CHƯƠNG TRÌNH ĐĂNG KÝ MÔN HỌC (PRODUCER) ")
    print(f"  Chế độ: {mode_label}")
    print("==========================================")

    while True:
        print("\nChọn chức năng:")
        print("  1. Đăng ký 1 môn mới")
        print("  2. Gửi lại thông báo cũ")
        print("  3. Gửi nhanh 5 môn mẫu (SV001)")
        print("  4. Xem lịch sử đã gửi")
        print("  5. Xóa lịch sử đã gửi")
        print("  0. Thoát")

        choice = input("Nhập lựa chọn: ").strip()

        if choice == "1":
            student_id = input("  Mã sinh viên (VD: SV001): ").strip()
            course_id = input("  Mã môn học (VD: IT101): ").strip()
            credits_str = input("  Số tín chỉ (VD: 3): ").strip()
            if not student_id or not course_id or not credits_str.isdigit() or int(credits_str) <= 0:
                print("  [LỖI] Thông tin không hợp lệ!")
                continue
            create_and_send(student_id, course_id, int(credits_str), shared_mode)

        elif choice == "2":
            history = load_history()
            print_history(history)
            if not history:
                continue
            sel = input("  Nhập STT hoặc mã thông báo muốn gửi lại: ").strip()
            target_msg = None
            if sel.isdigit() and 1 <= int(sel) <= len(history):
                target_msg = history[int(sel) - 1]
            else:
                for m in history:
                    if m["message_id"].upper() == sel.upper():
                        target_msg = m
                        break
            if not target_msg:
                print("  [LỖI] Không tìm thấy thông báo!")
                continue
            print("  -> Đang gửi lại thông báo cũ (GIỮ NGUYÊN message_id)...")
            publish_message(target_msg, shared_mode=shared_mode)

        elif choice == "3":
            sv = input("  Nhập mã SV (Enter để dùng SV001): ").strip() or "SV001"
            send_sample_5(shared_mode, sv)

        elif choice == "4":
            print_history(load_history())

        elif choice == "5":
            save_history([])
            print("  Đã xóa lịch sử thông báo.")

        elif choice == "0":
            print("Tạm biệt!")
            break
        else:
            print("  Lựa chọn không hợp lệ.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Chương trình Đăng ký môn học (Producer)")
    parser.add_argument("--shared", action="store_true", help="Gửi trực tiếp vào 1 queue dùng chung (demo Câu 2)")
    parser.add_argument("--send", nargs=3, metavar=("MA_SV", "MA_MON", "SO_TC"), help="Gửi nhanh 1 thông báo")
    parser.add_argument("--resend", metavar="MESSAGE_ID", help="Gửi lại thông báo cũ theo message_id")
    parser.add_argument("--send-sample-5", action="store_true", help="Gửi nhanh 5 môn mẫu cho SV001")
    args = parser.parse_args()

    try:
        if args.send:
            create_and_send(args.send[0], args.send[1], int(args.send[2]), args.shared)
        elif args.resend:
            history = load_history()
            match = next((m for m in history if m["message_id"].upper() == args.resend.upper()), None)
            if not match:
                print(f"[LỖI] Không tìm thấy message_id '{args.resend}' trong lịch sử.")
                return
            publish_message(match, shared_mode=args.shared)
        elif args.send_sample_5:
            send_sample_5(args.shared)
        else:
            interactive_menu(args.shared)
    except pika.exceptions.AMQPConnectionError:
        print("[LỖI] Không kết nối được tới RabbitMQ! Hãy kiểm tra RabbitMQ đã chạy chưa (docker compose up -d).")
    except KeyboardInterrupt:
        print("\nĐã dừng chương trình.")


if __name__ == "__main__":
    main()

