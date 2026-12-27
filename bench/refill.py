"""Keep the submission window open and audit the observed backlog."""
from bisect import bisect_right
import time


PREFILL, LOW, CHUNK = 600, 400, 200


def replenish(pods, submit, watch, deadline):
    # Each chunk comprises 10 full 20-Pod applications. Never busy-loop if a
    # scheduler stalls, or keep sending load after a failed Watch.
    for offset in range(PREFILL, len(pods), CHUNK):
        while offset - len(watch.bound) > LOW:
            if watch.done.wait(.005) or time.monotonic() >= deadline:
                raise RuntimeError(watch.error or "refill timed out")
        submit(pods[offset:offset+CHUNK])


def window(created, bound):
    """Measure between the 10th and 90th percentiles of observed completions."""
    posts = sorted(created)
    ends = sorted(bound)
    n = len(ends)
    lo, hi = n // 10, n * 9 // 10
    if n != 2000 or len(posts) != n or bisect_right(posts, 0) != PREFILL or ends[0] < 0:
        raise ValueError("wrong refill dimensions or premature binding")
    # Queue size decreases only at binding events. Count submitted responses
    # less observed bindings immediately after each completion in this window.
    low = min(bisect_right(posts, ends[i-1])-i for i in range(lo, hi+1))
    interval = ends[hi-1]-ends[lo-1]
    if low <= 0 or interval <= 0:
        raise ValueError("empty observed backlog in measurement window")
    return dict(min_pending=low, window_s=interval, window_rate=(hi-lo)/interval)
