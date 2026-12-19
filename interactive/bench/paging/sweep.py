"""Run each point in a fresh process. Give the path to the release paging_scale binary."""

import argparse
import csv
import os
import sys
import tempfile

MIB = 1 << 20


def run(binary, keys, budget, width, pattern, epochs, frame, order):
    with tempfile.TemporaryFile(mode="w+") as stdout:
        pid = os.posix_spawn(
            binary,
            [binary, *map(str, (keys, budget, width, pattern, epochs, frame, order))],
            os.environ,
            file_actions=[(os.POSIX_SPAWN_DUP2, stdout.fileno(), 1)],
        )
        _, status, usage = os.wait4(pid, 0)
        if status:
            raise RuntimeError(
                f"benchmark exited with {os.waitstatus_to_exitcode(status)}"
            )
        stdout.seek(0)
        result = {
            tag: list(map(float, values)) for tag, *values in map(str.split, stdout)
        }
    resident, disk, peak, written, read, reads, index = result["BYTES"]
    build, first, median, p95, worst = result["TIME"]
    rss = usage.ru_maxrss / (MIB if sys.platform == "darwin" else 1024)
    return {
        "rows": keys,
        "order": order,
        "budget_mib": budget,
        "frame_kib": frame,
        "index_mib": round(index / MIB, 3),
        "width": width,
        "pattern": pattern,
        "epochs": epochs,
        "build_ms": build,
        "first_us": first,
        "median_us": median,
        "p95_us": p95,
        "max_us": worst,
        "rss_peak_mib": round(rss, 2),
        "rss_end_mib": round(result["RSS"][0] / 1024, 2),
        "retained_mib": round(resident / MIB, 3),
        "disk_mib": round(disk / MIB, 3),
        "disk_peak_mib": round(peak / MIB, 3),
        "written_mib": round(written / MIB, 3),
        "read_kib_per_epoch": round(read / 1024 / epochs, 2),
        "reloads_per_epoch": round(reads / epochs, 2),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument(
        "--rows", nargs="+", type=int, default=[1 << p for p in (18, 20, 22, 24)]
    )
    parser.add_argument("--budget", nargs="+", default=["off", "64", "8"])
    parser.add_argument("--width", nargs="+", type=int, default=[64])
    parser.add_argument("--pattern", nargs="+", default=["clustered", "scattered"])
    parser.add_argument("--epochs", type=int, default=31)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--frame", type=int, default=16)
    parser.add_argument("--order", choices=["ordered", "striped"], default="ordered")
    args = parser.parse_args()
    writer = None
    for repeat in range(args.repeat):
        for n in args.rows:
            for b in args.budget:
                for w in args.width:
                    for p in args.pattern:
                        row = run(
                            args.binary, n, b, w, p, args.epochs, args.frame, args.order
                        )
                        if writer is None:
                            writer = csv.DictWriter(
                                sys.stdout, fieldnames=list(row), lineterminator="\n"
                            )
                            writer.writeheader()
                        writer.writerow(row)
                        sys.stdout.flush()
