"""Pure calculation functions shared by MPI and local modes."""


def chunk_sum(start: int, end: int) -> int:
    """Return sum(i*i) for start <= i < end without allocating an array."""
    def squares(n: int) -> int:
        return n * (n + 1) * (2 * n + 1) // 6

    return squares(end - 1) - squares(start - 1)


def make_tasks(size: int, chunks: int) -> list[dict]:
    if size < 1 or chunks < 1:
        raise ValueError("size и chunks должны быть положительными")
    step = (size + chunks - 1) // chunks
    return [
        {"id": i, "start": start, "end": min(start + step, size)}
        for i, start in enumerate(range(0, size, step))
    ]

