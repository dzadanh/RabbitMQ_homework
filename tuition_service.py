from common import (
    PROJECT_DIR,
    UNIT_PRICE,
    format_vnd,
    load_json,
    log,
    run_subscriber,
    save_json,
    subscriber_parser,
)


STATE_FILE = PROJECT_DIR / "processed_tuition_msgs.json"


class TuitionService:
    def __init__(self, dedup):
        self.dedup = dedup
        state = load_json(STATE_FILE, {"processed_ids": [], "totals": {}})
        self.processed_ids = set(state["processed_ids"])
        self.totals = state["totals"]

    def handle(self, message):
        message_id = message["message_id"]
        student_id = message["student_id"]
        if self.dedup and message_id in self.processed_ids:
            log(f"[Học phí] Bỏ qua thông báo trùng lặp msg_id={message_id} - Tổng học phí giữ nguyên")
            return

        amount = message["credits"] * UNIT_PRICE
        total = self.totals.get(student_id, 0) + amount
        totals = {**self.totals, student_id: total}
        processed_ids = self.processed_ids | {message_id}

        # Lưu cả tổng tiền và ID trong cùng một lần ghi, trước khi RabbitMQ nhận ACK.
        save_json(STATE_FILE, {"processed_ids": sorted(processed_ids), "totals": totals})
        self.totals = totals
        self.processed_ids = processed_ids
        log(
            f"[Học phí] SV {student_id} | Môn {message['course_id']} "
            f"({message['credits']} tín chỉ) | +{format_vnd(amount)} | "
            f"Tổng học phí: {format_vnd(total)} | msg_id={message_id}"
        )


def main():
    parser = subscriber_parser("Service tính học phí")
    parser.add_argument("--dedup", action="store_true", help="Bỏ qua message_id đã xử lý")
    parser.add_argument("--reset-state", action="store_true", help="Xóa file trạng thái trước khi chạy")
    args = parser.parse_args()
    try:
        if args.reset_state:
            STATE_FILE.unlink(missing_ok=True)
            log("[Học phí] Đã đặt lại trạng thái học phí.")
        service = TuitionService(args.dedup)
    except KeyboardInterrupt:
        log("[Học phí] Đã dừng service.")
        return 0
    except (OSError, ValueError, KeyError, TypeError) as error:
        log(f"[Học phí] Lỗi đọc trạng thái - {error}")
        return 1

    dedup_status = "ON" if args.dedup else "OFF"
    return run_subscriber(
        "Học phí", "queue_tuition", args, service.handle, details=f" | dedup={dedup_status}"
    )


if __name__ == "__main__":
    raise SystemExit(main())
