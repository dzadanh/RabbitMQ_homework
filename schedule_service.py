from common import log, run_subscriber, subscriber_parser


def main():
    args = subscriber_parser("Service thời khóa biểu").parse_args()
    schedules = {}

    def update_schedule(message):
        student_id = message["student_id"]
        courses = schedules.setdefault(student_id, [])
        courses.append(message["course_id"])
        log(
            f"[Thời khóa biểu] SV {student_id} | Đã thêm môn {message['course_id']} | "
            f"Danh sách môn: {', '.join(courses)} | msg_id={message['message_id']}"
        )

    return run_subscriber("Thời khóa biểu", "queue_schedule", args, update_schedule)


if __name__ == "__main__":
    raise SystemExit(main())
