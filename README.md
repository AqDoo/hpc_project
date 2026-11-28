# Исследование производительности и отказоустойчивости MPI-программы

Учебный проект по дисциплине «Высокопроизводительные вычисления». Программа вычисляет сумму квадратов, динамически распределяет блоки между MPI-процессами и повторно назначает блок после управляемого логического отказа worker-процесса.

## Состав

- `core.py` — реальный цикл вычисления, формула проверки и декомпозиция;
- `sequential.py` — последовательный эталон;
- `mpi_fault_tolerance.py` — MPI master-worker, отказ и checkpoint;
- `simulator.py` — проверка восстановления без MPI;
- `run_experiments.py` — CSV, ускорение, эффективность и графики;
- `app.py` — Streamlit-интерфейс;
- `test_project.py` — тесты.

Закрытая формула используется только для независимой проверки. Измеряемое вычисление выполняется циклом, поэтому последовательная и параллельная версии делают одинаковую работу.

## Установка Windows

Установите MS-MPI Runtime, MS-MPI SDK и Python 3.10+.

```powershell
py -3.12 -m venv venv
venv\Scripts\activate
python -m pip install -r requirements.txt
chcp 65001
$env:PYTHONUTF8="1"
```

## Проверка

```powershell
python -m unittest -v test_project.py
python sequential.py --size 1000000
mpiexec -n 5 python mpi_fault_tolerance.py --size 1000000 --chunks 20 --fail-rank 2 --fail-task -1
```

Успешное восстановление показывает `failed_workers: [2]` и `verified: true`.

Запуск без отказа:

```powershell
mpiexec -n 5 python mpi_fault_tolerance.py --size 1000000 --chunks 20 --fail-rank -1
```

## Эксперименты СРМП 8-9

```powershell
python run_experiments.py
```

По умолчанию выполняется по 5 повторений для N = 250000, 1000000, 4000000 и p = 2, 3, 5. Быстрая проверка:

```powershell
python run_experiments.py --sizes 100000 500000 --processes 2 3 5 --repeats 2
```

В `results` создаются `benchmark.csv`, `fault_overhead.csv` и графики времени, ускорения, эффективности, размера задачи и стоимости восстановления.

Ускорение: `S(p)=T(1)/T(p)`. Эффективность: `E(p)=S(p)/p*100%`.

## Две оптимизации

1. Несколько блоков на worker обеспечивают динамическую балансировку.
2. `--checkpoint-interval` уменьшает частоту дисковой записи checkpoint.

## Интерфейс

```powershell
streamlit run app.py
```

## Ограничение

Проект моделирует логический отказ: worker остаётся в communicator и сообщает `FAILED`. Для продолжения после физического завершения rank требуется ULFM или полноценный checkpoint/restart.
