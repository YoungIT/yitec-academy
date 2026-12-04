"""Clean stop for scripts started by the slide deck, which has no Ctrl+C to press.

When stdin is a pipe (not a terminal), the line "stop" or closing stdin acts like Ctrl+C:
the script raises KeyboardInterrupt and runs its normal close() path, so a consumer leaves
its group at once. In a terminal nothing changes.
"""
import _thread, sys, threading


def stop_on_stdin():
    if sys.stdin is None or sys.stdin.isatty():
        return

    def wait():
        for line in sys.stdin:
            if line.strip() == "stop":
                break
        _thread.interrupt_main()  # raises KeyboardInterrupt in the main thread

    threading.Thread(target=wait, daemon=True).start()
