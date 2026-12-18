from common import log, run_subscriber, subscriber_parser


def main():
    args = subscriber_parser("Service thống kê sĩ số").parse_args()
    enrollment = {}

    def update_stats(message):
        course_id = message["course_id"]
        enrollment.setdefault(course_id, set()).add(message["student_id"])
        log(f"[Thống kê] Cập nhật sĩ số | msg_id={message['message_id']}")
        print(f"{'Mã môn học':<20} | {'Sĩ số':>6}")
        print("-" * 29)
        for course, students in sorted(enrollment.items()):
            print(f"{course:<20} | {len(students):>6}")
        print(flush=True)

    return run_subscriber("Thống kê", "queue_stats", args, update_stats)


if __name__ == "__main__":
    raise SystemExit(main())
