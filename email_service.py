from common import log, run_subscriber, subscriber_parser


def send_email(message):
    log(
        f"[Email] Đã gửi email cho SV {message['student_id']} xác nhận đăng ký môn "
        f"{message['course_id']} ({message['credits']} tín chỉ) | msg_id={message['message_id']}"
    )


def main():
    args = subscriber_parser("Service email xác nhận đăng ký").parse_args()
    return run_subscriber("Email", "queue_email", args, send_email)


if __name__ == "__main__":
    raise SystemExit(main())
