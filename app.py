import json
from pathlib import Path

import pandas as pd
import streamlit as st

st.set_page_config(page_title="MPI Fault Tolerance", page_icon="🛡️", layout="wide")
st.title("🛡️ Проверка отказоустойчивости MPI-программ")
st.caption("Обнаружение логического отказа, повторная постановка задачи и проверка результата")

result_path = Path("results/latest.json")
if not result_path.exists():
    st.info("Сначала запустите MPI-эксперимент или локальный simulator.py.")
    st.code("mpiexec -n 5 python mpi_fault_tolerance.py --size 1000000 --chunks 20")
    st.stop()

data = json.loads(result_path.read_text(encoding="utf-8"))
c1, c2, c3, c4 = st.columns(4)
c1.metric("Процессов", data["processes"])
c2.metric("Завершено задач", data["completed_tasks"])
c3.metric("Время, сек.", data["elapsed_seconds"])
c4.metric("Проверка", "УСПЕШНО" if data["verified"] else "ОШИБКА")

if data.get("failed_workers") or data.get("failures_detected"):
    st.success("Отказ обнаружен, задача перераспределена, итоговый результат не потерян.")
else:
    st.warning("Эксперимент выполнен без инъекции отказа.")

events = pd.DataFrame(data.get("events", []))
st.subheader("Журнал событий")
if not events.empty:
    st.dataframe(events, use_container_width=True, hide_index=True)
    counts = events["event"].value_counts().rename_axis("Событие").reset_index(name="Количество")
    st.bar_chart(counts, x="Событие", y="Количество")

with st.expander("Контроль результата"):
    st.write("Получено:", data["result"])
    st.write("Ожидалось:", data["expected"])

