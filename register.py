import argparse
from uuid import uuid4

import pika

from common import (
    EXCHANGE,
    PROJECT_DIR,
    declare_exchange,
    json_text,
    load_json,
    log,
    rabbit_connection,
    save_json,
    validate_message,
)


HISTORY_FILE = PROJECT_DIR / "registration_history.json"
SAMPLE_COURSES = (
    ("CS101", 3),
    ("CS102", 3),
    ("CS103", 2),
    ("CS104", 3),
    ("CS105", 3),
)


def new_messages(history, student_id, courses):
    used_ids = {message["message_id"] for message in history}
    messages = []
    for course_id, credits in courses:
        message_id = uuid4().hex[:8]
        while message_id in used_ids:
            message_id = uuid4().hex[:8]
        used_ids.add(message_id)
        message = {
            "message_id": message_id,
            "student_id": student_id.strip(),
            "course_id": course_id.strip(),
            "credits": credits,
        }
        validate_message(message)
        messages.append(message)
    return messages


def publish(messages, history, non_persistent=False):
    delivery_mode = 1 if non_persistent else 2
    known_ids = {message["message_id"] for message in history}
    with rabbit_connection() as connection:
        channel = connection.channel()
        declare_exchange(channel)
        channel.confirm_delivery()
        for message in messages:
            message_id = message["message_id"]
            body = json_text(message)
            channel.basic_publish(
                exchange=EXCHANGE,
                routing_key="",
                body=body.encode("utf-8"),
                properties=pika.BasicProperties(
                    content_type="application/json",
                    content_encoding="utf-8",
                    message_id=message_id,
                    delivery_mode=delivery_mode,
                ),
            )
            log(f"[Publisher] Đã publish | msg_id={message_id} | delivery_mode={delivery_mode}\n{body}")

            if message_id not in known_ids:
                history.append(message)
                save_json(HISTORY_FILE, history)
                known_ids.add(message_id)


def show_history(history):
    if not history:
        log("[Publisher] Chưa có thông báo nào trong lịch sử.")
    for index, message in enumerate(history, start=1):
        print(f"{index}. {json_text(message)}", flush=True)


def interactive_menu(history, non_persistent):
    while True:
        print("\n=== HỆ THỐNG ĐĂNG KÝ MÔN HỌC ===")
        print(f"Chế độ gửi: {'non-persistent' if non_persistent else 'persistent'}")
        print("1. Đăng ký một môn")
        print("2. Đăng ký nhanh 5 môn mẫu")
        print("3. Gửi lại thông báo cũ (resend)")
        print("0. Thoát")
        choice = input("Lựa chọn: ").strip()

        try:
            if choice == "1":
                student_id = input("Mã sinh viên: ")
                course_id = input("Mã môn học: ")
                credits = int(input("Số tín chỉ: "))
                messages = new_messages(history, student_id, [(course_id, credits)])
            elif choice == "2":
                student_id = input("Mã sinh viên: ")
                messages = new_messages(history, student_id, SAMPLE_COURSES)
            elif choice == "3":
                show_history(history)
                if not history:
                    continue
                index = int(input("Chọn số thứ tự thông báo muốn gửi lại: "))
                if not 1 <= index <= len(history):
                    raise ValueError("Số thứ tự không hợp lệ.")
                messages = [history[index - 1]]
            elif choice == "0":
                return
            else:
                log("Lựa chọn không hợp lệ.")
                continue

            publish(messages, history, non_persistent)
        except ValueError as error:
            log(f"[Publisher] Dữ liệu không hợp lệ - {error}")


def main():
    parser = argparse.ArgumentParser(description="Publisher đăng ký môn học")
    parser.add_argument(
        "--non-persistent", action="store_true", help="Gửi với delivery_mode=1"
    )
    commands = parser.add_subparsers(dest="command")

    single = commands.add_parser("single", help="Đăng ký một môn học")
    single.add_argument("student_id")
    single.add_argument("course_id")
    single.add_argument("credits", type=int)

    batch = commands.add_parser("batch", help="Đăng ký 5 môn mẫu")
    batch.add_argument("student_id")

    resend = commands.add_parser("resend", help="Gửi lại thông báo theo message_id")
    resend.add_argument("message_id")

    commands.add_parser("history", help="Xem lịch sử thông báo đã gửi")
    for command in (single, batch, resend):
        command.add_argument(
            "--non-persistent", action="store_true", default=argparse.SUPPRESS,
            help="Gửi với delivery_mode=1",
        )

    args = parser.parse_args()
    try:
        history = load_json(HISTORY_FILE, [])
        if args.command is None:
            interactive_menu(history, args.non_persistent)
            return 0
        if args.command == "history":
            show_history(history)
            return 0
        if args.command == "single":
            messages = new_messages(history, args.student_id, [(args.course_id, args.credits)])
        elif args.command == "batch":
            messages = new_messages(history, args.student_id, SAMPLE_COURSES)
        else:
            messages = [message for message in history if message["message_id"] == args.message_id]
            if not messages:
                raise ValueError(f"Không tìm thấy msg_id={args.message_id} trong lịch sử.")

        publish(messages, history, args.non_persistent)
    except (KeyboardInterrupt, EOFError):
        log("[Publisher] Đã dừng chương trình.")
    except (pika.exceptions.AMQPError, OSError, ValueError) as error:
        log(f"[Publisher] Lỗi - {error}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
