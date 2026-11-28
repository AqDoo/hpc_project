"""Общие вычислительные функции последовательной и MPI-версий."""


def expected_sum(size: int) -> int:
    """Точное значение sum(i*i), 0 <= i < size, для проверки результата."""
    if size < 0:
        raise ValueError("size не может быть отрицательным")
    n = size - 1
    return n * (n + 1) * (2 * n + 1) // 6 if n >= 0 else 0


def chunk_sum(start: int, end: int) -> int:
    """Вычислить сумму квадратов реальным циклом без выделения массива.

    Формула намеренно не используется: учебный эксперимент должен выполнять
    измеримую работу, которую можно честно разделить между MPI-процессами.
    """
    if start < 0 or end < start:
        raise ValueError("Некорректные границы диапазона")
    total = 0
    for value in range(start, end):
        total += value * value
    return total


def make_tasks(size: int, chunks: int) -> list[dict]:
    """Разделить полуинтервал [0, size) на не более чем chunks блоков."""
    if size < 1 or chunks < 1:
        raise ValueError("size и chunks должны быть положительными")
    step = (size + chunks - 1) // chunks
    return [
        {"id": i, "start": start, "end": min(start + step, size)}
        for i, start in enumerate(range(0, size, step))
    ]
